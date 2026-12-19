"""Point-in-time pipeline health checks with independent source availability."""

import logging
from datetime import datetime, timedelta, timezone
from itertools import zip_longest
from pathlib import Path

import httpx
from confluent_kafka import KafkaException
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from probenet.storage.database import PROJECT_ROOT
from probenet.streaming.archive import BATCH_SIZE, archive_directory, verified_archive
from probenet.streaming.clickhouse import ClickHouse
from probenet.streaming.kafka import consumer_lag
from probenet.streaming.projection import SELECT_FACTS

logger = logging.getLogger(__name__)
INGEST = """
    WITH recent AS (
        SELECT CASE WHEN backfill_attempt_id IS NULL THEN 'live' ELSE 'backfill' END AS source,
            received_at, extract(epoch FROM persisted_at - received_at) AS delay_seconds
        FROM raw_results
        WHERE persisted_at >= now() - interval '1 hour' AND persisted_at <= now()
    )
    SELECT source, count(*) AS observations, count(*) / 3600.0 AS observations_per_second,
        max(received_at) AS latest_received_at_within_window,
        count(*) FILTER (WHERE delay_seconds >= 0) AS delay_samples,
        count(*) FILTER (WHERE delay_seconds < 0) AS clock_skew_samples,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY delay_seconds)
            FILTER (WHERE delay_seconds >= 0) AS persistence_delay_p50_seconds,
        percentile_cont(0.95) WITHIN GROUP (ORDER BY delay_seconds)
            FILTER (WHERE delay_seconds >= 0) AS persistence_delay_p95_seconds
    FROM recent GROUP BY source
"""


def archive_matches_reference(engine, parquet, params):
    with engine.connect() as connection:
        connection.execute(text("SET LOCAL statement_timeout = '5s'"))
        canonical = connection.execution_options(yield_per=BATCH_SIZE).execute(
            text(SELECT_FACTS + """
                WHERE f.measurement_id = :measurement_id AND f.event_time >= :start AND f.event_time < :stop
                ORDER BY f.event_time, f.probe_id
            """),
            params,
        ).mappings()
        archived = (row for batch in parquet.iter_batches(batch_size=BATCH_SIZE) for row in batch.to_pylist())
        return all(row is not None and dict(row) == saved for row, saved in zip_longest(canonical, archived))


def snapshot(
    engine,
    measurement_id: int,
    archive_start: datetime,
    root: Path = PROJECT_ROOT / "data/archives",
):
    archive_stop = archive_start + timedelta(hours=1)
    scope = {"measurement_id": measurement_id, "start": archive_start, "stop": archive_stop}
    expected = None
    try:
        with engine.connect() as connection:
            connection.execute(text("SET LOCAL statement_timeout = '5s'"))
            rows = connection.execute(text(INGEST)).mappings()
            sources = {row["source"]: dict(row) for row in rows}
            expected = connection.execute(text("""
                SELECT count(*) FROM fact_ping
                WHERE measurement_id = :measurement_id AND event_time >= :start AND event_time < :stop
            """), scope).scalar_one()
            attempts = connection.execute(text("""
                SELECT id, measurement_id, status, started_at, finished_at,
                    evidence->'fetched_count' AS fetched, evidence->'inserted_count' AS inserted,
                    evidence->'duplicate_count' AS duplicates, evidence->'rejected_count' AS rejected
                FROM backfill_interval_manifest
                WHERE measurement_id = :measurement_id ORDER BY id DESC LIMIT 10
            """), {"measurement_id": measurement_id}).mappings().all()
        now = datetime.now(timezone.utc)
        for item in sources.values():
            item["receipt_age_seconds"] = (now - item["latest_received_at_within_window"]).total_seconds()
        postgres = {"status": "ok", "ingestion": sources,
                    "recent_backfill_attempts": [dict(attempt) for attempt in attempts]}
    except SQLAlchemyError:
        logger.exception("Pipeline health PostgreSQL query failed")
        postgres = {"status": "unavailable", "ingestion": None, "recent_backfill_attempts": None}

    try:
        partitions = consumer_lag(timeout=2)
        status = "ok"
        if any(part["expired_offset"] or part["offset_ahead_of_log"] for part in partitions):
            status = "offset_out_of_range"
        elif any(part["committed"] is None and part["earliest"] > 0 for part in partitions):
            status = "history_expired"
        kafka = {"status": status, "lag": sum(part["lag"] for part in partitions), "partitions": partitions}
    except (KafkaException, KeyError):
        kafka = {"status": "unavailable", "lag": None}

    try:
        with ClickHouse(timeout=2) as store:
            initialized = store.query("EXISTS TABLE ping_events").strip() == "1"
        clickhouse = {"status": "ok" if initialized else "projection_missing"}
    except (httpx.HTTPError, RuntimeError, KeyError, ValueError):
        clickhouse = {"status": "unavailable"}

    directory = archive_directory(root, measurement_id, archive_start, archive_stop)
    archive = {
        "status": "missing",
        "canonical_observations": expected,
        "archived_observations": None,
        "start": archive_start,
        "stop": archive_stop,
    }
    if directory.exists():
        try:
            manifest, parquet, start, stop = verified_archive(directory)
            if manifest["measurement_id"] != measurement_id or (start, stop) != (archive_start, archive_stop):
                raise ValueError("Archive manifest describes a different scope")
            archive["archived_observations"] = manifest["row_count"]
            if expected is None:
                archive["status"] = "integrity_verified_only"
            elif manifest["row_count"] != expected:
                archive["status"] = "count_mismatch"
            else:
                archive["status"] = (
                    "matches_canonical" if archive_matches_reference(engine, parquet, scope) else "data_mismatch"
                )
        except SQLAlchemyError:
            logger.exception("Pipeline health archive comparison failed")
            archive["status"] = "integrity_verified_only"
        except (OSError, KeyError, ValueError, TypeError):
            archive["status"] = "invalid"
    return {"postgres": postgres, "kafka": kafka, "clickhouse": clickhouse, "archive": archive}
