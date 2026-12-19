"""Bounded broker operations. Success means a Kafka delivery callback acknowledged."""

import os
from collections.abc import Sequence
from time import sleep

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from probenet.streaming.envelope import PingEnvelope

BATCH_SIZE = 128
RETENTION_MS = 48 * 60 * 60 * 1000
RETENTION_BYTES = 256 * 1024 * 1024
SEGMENT_BYTES = 16 * 1024 * 1024


def bootstrap_servers() -> str:
    return os.getenv("PROBENET_KAFKA_BOOTSTRAP", "127.0.0.1:9092")


def topic_name() -> str:
    return os.getenv("PROBENET_KAFKA_TOPIC", "atlas.results.raw")


def group_id() -> str:
    return os.getenv("PROBENET_KAFKA_GROUP", "probenet-canonical-v1")


def committed_offsets(consumer, partitions):
    starting = {
        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
        KafkaError.NOT_COORDINATOR,
    }
    for attempt in range(3):
        try:
            offsets = consumer.committed(partitions, timeout=3)
            for offset in offsets:
                if offset.error is not None:
                    raise KafkaException(offset.error)
            return offsets
        except KafkaException as exc:
            if attempt == 2 or exc.args[0].code() not in starting:
                raise
            sleep(0.25)


def kafka_enabled() -> bool:
    transport = os.getenv("PROBENET_INGEST_TRANSPORT", "postgres")
    if transport not in {"postgres", "kafka"}:
        raise ValueError("PROBENET_INGEST_TRANSPORT must be postgres or kafka.")
    return transport == "kafka"


def ensure_topic() -> None:
    topic = topic_name()
    admin = AdminClient({"bootstrap.servers": bootstrap_servers()})
    config = {
        "cleanup.policy": "delete",
        "retention.ms": str(RETENTION_MS),
        "retention.bytes": str(RETENTION_BYTES),
        "segment.bytes": str(SEGMENT_BYTES),
    }
    try:
        admin.create_topics(
            [NewTopic(topic, num_partitions=1, replication_factor=1, config=config)],
            request_timeout=15,
        )[topic].result(timeout=16)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise

    resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
    actual = admin.describe_configs([resource], request_timeout=10)[resource].result(
        timeout=11
    )
    if any(actual[name].value != expected for name, expected in config.items()):
        raise RuntimeError(
            "Kafka topic retention differs from the ProbeNet configuration."
        )


class Publisher:
    def __init__(self):
        self.topic = topic_name()
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers(),
                "enable.idempotence": True,
                "acks": "all",
                "message.send.max.retries": 3,
                "message.timeout.ms": 10000,
                "request.timeout.ms": 3000,
                "linger.ms": 0,
                "queue.buffering.max.messages": 512,
                "queue.buffering.max.kbytes": 8192,
            }
        )

    def send(self, events: Sequence[PingEnvelope]) -> None:
        if not 1 <= len(events) <= BATCH_SIZE:
            raise ValueError(
                f"Publish between 1 and {BATCH_SIZE} observations per batch."
            )
        outcomes = []

        def delivered(error, _message):
            outcomes.append(error)

        try:
            for event in events:
                self.producer.produce(
                    self.topic,
                    value=event.model_dump_json().encode("utf-8"),
                    key=event.key,
                    on_delivery=delivered,
                )
        finally:
            pending = self.producer.flush(12)
        if pending or len(outcomes) != len(events):
            raise RuntimeError(
                f"Kafka acknowledgement timed out with {pending} pending messages."
            )
        for error in outcomes:
            if error is not None:
                raise KafkaException(error)


def consumer_lag(timeout: float = 10):
    topic = topic_name()
    consumer = Consumer(
        {"bootstrap.servers": bootstrap_servers(), "group.id": group_id()}
    )
    try:
        metadata = consumer.list_topics(topic, timeout=timeout).topics[topic]
        if metadata.error is not None:
            raise KafkaException(metadata.error)
        offsets = committed_offsets(
            consumer,
            [TopicPartition(topic, number) for number in sorted(metadata.partitions)],
        )
        lag = []
        for item in offsets:
            low, high = consumer.get_watermark_offsets(item, timeout=timeout, cached=False)
            lag.append(
                {
                    "partition": item.partition,
                    "earliest": low,
                    "latest": high,
                    "committed": item.offset if item.offset >= 0 else None,
                    "lag": max(0, high - max(low, item.offset)),
                    "expired_offset": 0 <= item.offset < low,
                    "offset_ahead_of_log": item.offset > high,
                }
            )
    finally:
        consumer.close()
    return lag
