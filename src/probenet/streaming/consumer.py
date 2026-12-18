"""Persist a bounded Kafka batch before committing any of its offsets."""

import json
import logging
import math
from collections.abc import Callable
from time import monotonic

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from sqlalchemy.exc import DataError

from probenet.storage.ping_repository import (
    InactiveBackfillAttempt,
    PayloadConflictError,
    save_ping,
)
from probenet.streaming.clickhouse import ClickHouse
from probenet.streaming.delivery import (
    prune_delivery_records,
    quarantine,
    receipts_for,
    write_receipts,
)
from probenet.streaming.envelope import PingEnvelope
from probenet.streaming.kafka import (
    BATCH_SIZE,
    bootstrap_servers,
    committed_offsets,
    group_id,
    topic_name,
)
from probenet.streaming.projection import canonical_row
from probenet.transforms.ping import normalize_ping

logger = logging.getLogger(__name__)


def normalize_message(envelope, key):
    if envelope.key != key:
        raise ValueError("Message key differs from the canonical event identity.")
    ping = normalize_ping(envelope.payload, envelope.received_at)
    if max(ping.measurement_id, ping.probe_id, ping.packets_sent) > 2**31 - 1:
        raise ValueError("Ping exceeds the canonical PostgreSQL integer range.")
    if not 1900 <= ping.received_at.year <= 2299 or ping.event_time.year > 2299:
        raise ValueError("Ping exceeds the ClickHouse timestamp range.")
    if any(
        value is not None and not math.isfinite(value)
        for value in (
            ping.average_rtt_ms,
            ping.minimum_rtt_ms,
            ping.maximum_rtt_ms,
        )
    ):
        raise ValueError("Ping contains a non-finite RTT.")
    return ping


def process_batch(engine, clickhouse, messages):
    prepared = []
    outcomes = {}
    for message in messages:
        error = message.error()
        if error is not None:
            if error.code() == KafkaError._AUTO_OFFSET_RESET:
                raise RuntimeError(
                    f"Offset for {message.topic()}[{message.partition()}] became "
                    "unavailable. Reconcile the gap before resetting offsets."
                )
            raise KafkaException(error)
        envelope = None
        try:
            envelope = PingEnvelope.model_validate_json(message.value() or b"")
            ping = normalize_message(envelope, message.key())
        except (ValueError, OverflowError, OSError) as exc:
            quarantine(
                engine, message, f"Invalid Kafka ping envelope ({type(exc).__name__})."
            )
            if envelope is not None and envelope.backfill_attempt_id is not None:
                outcomes[envelope.delivery_id] = "rejected"
        else:
            prepared.append((message, envelope, ping))

    prior = receipts_for(
        engine,
        [event.delivery_id for _, event, _ in prepared if event.backfill_attempt_id],
    )
    rows = {}
    for message, event, ping in prepared:
        if event.delivery_id in prior or event.delivery_id in outcomes:
            continue
        try:
            outcome = save_ping(
                engine,
                event.payload,
                ping,
                backfill_attempt_id=event.backfill_attempt_id,
                kafka_delivery_id=event.delivery_id if event.backfill_attempt_id else None,
            )
        except PayloadConflictError:
            outcome = "conflict"
        except InactiveBackfillAttempt:
            quarantine(
                engine, message, "Historical manifest attempt is no longer running."
            )
            outcome = "rejected"
        except DataError:
            quarantine(engine, message, "Ping data is incompatible with PostgreSQL.")
            outcome = "rejected"
        row = canonical_row(engine, ping)
        if row is not None:
            rows[event.key] = row
        elif outcome != "rejected":
            raise RuntimeError("Canonical PostgreSQL row was missing after storage.")
        if event.backfill_attempt_id:
            outcomes[event.delivery_id] = outcome

    clickhouse.insert(list(rows.values()))
    write_receipts(engine, outcomes)


def assign_retained_offsets(consumer, partitions):
    starts = []
    for offset in committed_offsets(consumer, partitions):
        low, high = consumer.get_watermark_offsets(offset, timeout=10, cached=False)
        if offset.offset >= 0 and not low <= offset.offset <= high:
            raise RuntimeError(
                f"Group offset {offset.offset} for {offset.topic}[{offset.partition}] "
                f"is outside retained offsets [{low}, {high}]. "
                "Reconcile the gap before resetting offsets."
            )
        if offset.offset < 0 and low > 0:
            logger.warning(
                "No committed offset for %s[%s]. Starting at retained offset %s; earlier history expired.",
                offset.topic, offset.partition, low,
            )
        starts.append(TopicPartition(offset.topic, offset.partition, max(low, offset.offset)))
    consumer.assign(starts)


def run_consumer(
    engine,
    *,
    max_messages: int | None = None,
    on_durable: Callable | None = None,
) -> int:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers(),
            "group.id": group_id(),
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "error",
            "partition.assignment.strategy": "range",
            "max.poll.interval.ms": 180000,
        }
    )
    count = 0
    last_prune = -3600.0
    try:
        with ClickHouse() as clickhouse:
            clickhouse.ensure_table()
            consumer.subscribe([topic_name()], on_assign=assign_retained_offsets)
            while max_messages is None or count < max_messages:
                if monotonic() - last_prune >= 3600:
                    prune_delivery_records(engine)
                    last_prune = monotonic()
                size = (
                    BATCH_SIZE
                    if max_messages is None
                    else min(BATCH_SIZE, max_messages - count)
                )
                messages = consumer.consume(size, timeout=0.1)
                if not messages:
                    continue
                process_batch(engine, clickhouse, messages)
                if on_durable is not None:
                    on_durable(messages)
                offsets = {}
                for message in messages:
                    scope = (message.topic(), message.partition())
                    offsets[scope] = max(offsets.get(scope, 0), message.offset() + 1)
                committed = consumer.commit(
                    offsets=[
                        TopicPartition(topic, part, offset)
                        for (topic, part), offset in offsets.items()
                    ],
                    asynchronous=False,
                )
                for offset in committed:
                    if offset.error is not None:
                        raise KafkaException(offset.error)
                count += len(messages)
                logger.info(
                    json.dumps(
                        {
                            "event": "kafka_batch_committed",
                            "messages": len(messages),
                            "total": count,
                            "offsets": [
                                {"topic": t, "partition": p, "offset": o}
                                for (t, p), o in offsets.items()
                            ],
                        }
                    )
                )
    finally:
        consumer.close()
    return count
