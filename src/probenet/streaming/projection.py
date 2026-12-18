"""The canonical PostgreSQL projection shared by Kafka and Parquet."""

from sqlalchemy import text

COLUMNS = (
    "measurement_id",
    "probe_id",
    "event_time",
    "received_at",
    "address_family",
    "packets_sent",
    "packets_received",
    "average_rtt_ms",
    "minimum_rtt_ms",
    "maximum_rtt_ms",
    "backfill_attempt_id",
    "payload_hash",
)
SELECT_FACTS = """
    SELECT f.measurement_id, f.probe_id, f.event_time, f.received_at, f.address_family,
        f.packets_sent, f.packets_received, f.average_rtt_ms, f.minimum_rtt_ms,
        f.maximum_rtt_ms, r.backfill_attempt_id, r.payload_hash
    FROM public.fact_ping AS f JOIN public.raw_results AS r ON r.id = f.raw_result_id
"""


def canonical_row(engine, ping):
    with engine.connect() as conn:
        row = (
            conn.execute(
                text(
                    SELECT_FACTS
                    + """
                WHERE f.measurement_id = :measurement
                  AND f.probe_id = :probe AND f.event_time = :event_time
            """
                ),
                {
                    "measurement": ping.measurement_id,
                    "probe": ping.probe_id,
                    "event_time": ping.event_time,
                },
            )
            .mappings()
            .one_or_none()
        )
        return dict(row) if row is not None else None
