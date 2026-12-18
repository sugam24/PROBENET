"""PostgreSQL delivery records for durable receipts and rejected messages."""

import hashlib
from time import monotonic, sleep

from sqlalchemy import text

from probenet.streaming.kafka import Publisher


def quarantine(engine, message, reason: str) -> None:
    payload = message.value() or b""
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO kafka_quarantine
                    (topic, partition_id, message_offset, payload_hash, payload, reason)
                VALUES (:topic, :partition_id, :message_offset, :payload_hash, :payload, :reason)
                ON CONFLICT DO NOTHING
            """),
            {
                "topic": message.topic(),
                "partition_id": message.partition(),
                "message_offset": message.offset(),
                "payload_hash": hashlib.sha256(payload).hexdigest(),
                "payload": payload,
                "reason": reason[:300],
            },
        )


def receipts_for(engine, delivery_ids):
    if not delivery_ids:
        return {}
    with engine.connect() as connection:
        return dict(
            connection.execute(
                text("""
                SELECT delivery_id, outcome FROM kafka_backfill_receipts
                WHERE delivery_id = ANY(CAST(:ids AS uuid[]))
            """),
                {"ids": list(delivery_ids)},
            )
            .tuples()
            .all()
        )


def write_receipts(engine, receipts) -> None:
    if not receipts:
        return
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO kafka_backfill_receipts (delivery_id, outcome)
                VALUES (:delivery_id, :outcome) ON CONFLICT DO NOTHING
            """),
            [
                {"delivery_id": delivery, "outcome": outcome}
                for delivery, outcome in receipts.items()
            ],
        )


def prune_delivery_records(engine) -> None:
    with engine.begin() as connection:
        for table in ("kafka_backfill_receipts", "kafka_quarantine"):
            connection.execute(
                text(f"""
                DELETE FROM {table} WHERE ctid IN (
                    SELECT ctid FROM {table}
                    WHERE recorded_at < now() - interval '7 days' LIMIT 5000
                )
            """)
            )


class BackfillPublisher:
    def __init__(self, engine):
        self.engine = engine
        self.publisher = Publisher()

    def send_and_wait(self, events):
        deliveries = [event.delivery_id for event in events]
        self.publisher.send(events)
        deadline = monotonic() + 60
        while monotonic() < deadline:
            receipts = receipts_for(self.engine, deliveries)
            if len(receipts) == len(deliveries):
                return [receipts[delivery] for delivery in deliveries]
            sleep(0.1)
        raise RuntimeError(
            "Historical Kafka messages did not receive durable sink receipts in 60 seconds."
        )
