"""Persist and inspect suspected live collection gaps."""

from datetime import datetime, timedelta, timezone

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import Engine

DISCONNECT_OVERLAP = timedelta(seconds=30)
WARNING_LOOKBACK = timedelta(minutes=5)

GAP_FIELDS = """
    id, measurement_id, start_utc, stop_utc, reason, checked_at, report,
    CASE WHEN stop_utc IS NULL THEN 'open'
         ELSE COALESCE(report->>'status', 'unresolved') END AS status
"""


def open_gaps(engine: Engine, measurement_ids: list[int], reason: str) -> None:
    start = datetime.now(timezone.utc).replace(microsecond=0) - DISCONNECT_OVERLAP
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO collection_gaps (measurement_id, start_utc, reason)
                SELECT measurement_id, :start, :reason
                FROM unnest(CAST(:measurement_ids AS bigint[])) AS ids(measurement_id)
                ON CONFLICT (measurement_id) WHERE stop_utc IS NULL DO NOTHING
            """),
            {"measurement_ids": measurement_ids, "start": start, "reason": reason},
        )


def close_gaps(engine: Engine, measurement_ids: list[int]) -> None:
    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE collection_gaps
                SET stop_utc = GREATEST(
                    start_utc + INTERVAL '1 second', date_trunc('second', now())
                )
                WHERE stop_utc IS NULL AND measurement_id = ANY(:measurement_ids)
            """),
            {"measurement_ids": measurement_ids},
        )


def record_warning(
    engine: Engine,
    measurement_ids: list[int],
    received_at: datetime,
) -> None:
    stop = received_at.replace(microsecond=0)
    with engine.begin() as connection:
        connection.execute(
            text("""
                INSERT INTO collection_gaps (measurement_id, start_utc, stop_utc, reason)
                SELECT measurement_id, :start, :stop, 'stream_warning'
                FROM unnest(CAST(:measurement_ids AS bigint[])) AS ids(measurement_id)
            """),
            {
                "measurement_ids": measurement_ids,
                "start": stop - WARNING_LOOKBACK,
                "stop": stop,
            },
        )


def get_gap(engine: Engine, gap_id: int) -> dict:
    with engine.connect() as connection:
        row = (
            connection.execute(
                text(f"SELECT {GAP_FIELDS} FROM collection_gaps WHERE id = :gap_id"),
                {"gap_id": gap_id},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ValueError(f"Unknown collection gap {gap_id}.")
        return dict(row)


def save_report(engine: Engine, gap_id: int, report: dict) -> dict:
    with engine.begin() as connection:
        recovered = connection.execute(
            text("""
                SELECT count(*) FROM raw_results AS r
                JOIN backfill_interval_manifest AS a ON a.id = r.backfill_attempt_id
                JOIN collection_gaps AS g ON g.id = a.gap_id
                WHERE g.id = :gap_id AND r.event_time >= g.start_utc
                    AND r.event_time < g.stop_utc
            """),
            {"gap_id": gap_id},
        ).scalar_one()
        report = {**report, "recovered_observations": recovered}
        connection.execute(
            text("""
                UPDATE collection_gaps SET checked_at = now(), report = :report
                WHERE id = :gap_id
            """).bindparams(bindparam("report", type_=JSONB)),
            {"gap_id": gap_id, "report": report},
        )
    return get_gap(engine, gap_id)
