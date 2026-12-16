"""Exercise dbt, late backfills, and quality gates in isolated PostgreSQL schemas."""

import os
import subprocess
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, text

from probenet.contracts.atlas import AtlasPingResult
from probenet.storage.database import get_engine
from probenet.storage.interval_manifest import (
    create_attempt,
    finish_attempt,
    start_attempt,
)
from probenet.storage.ping_repository import save_ping
from probenet.transforms.ping import normalize_ping

ROOT = Path(__file__).resolve().parents[2]
DAY = datetime(2024, 1, 5, tzinfo=timezone.utc)


@pytest.fixture
def warehouse(tmp_path):
    engine = get_engine()
    suffix = uuid4().hex
    source_schema = f"m4_source_{suffix}"
    target_schema = f"m4_target_{suffix}"
    source_engine = create_engine(
        engine.url, connect_args={"options": f"-csearch_path={source_schema}"}
    )
    env = {
        **os.environ,
        "PROBENET_DBT_SOURCE_SCHEMA": source_schema,
        "PROBENET_DBT_SCHEMA": target_schema,
        "DBT_LOG_PATH": str(tmp_path / "logs"),
        "DBT_TARGET_PATH": str(tmp_path / "target"),
        "DBT_USE_COLORS": "false",
    }
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(f"CREATE SCHEMA {source_schema}")
            connection.exec_driver_sql(f"SET LOCAL search_path TO {source_schema}")
            migrations = ScriptDirectory.from_config(Config(str(ROOT / "alembic.ini")))
            with Operations.context(MigrationContext.configure(connection)):
                for revision in reversed(
                    list(migrations.iterate_revisions("head", "base"))
                ):
                    revision.module.upgrade()
        yield source_engine, target_schema, env
    finally:
        source_engine.dispose()
        with engine.begin() as connection:
            connection.exec_driver_sql(f"DROP SCHEMA IF EXISTS {target_schema} CASCADE")
            connection.exec_driver_sql(f"DROP SCHEMA IF EXISTS {source_schema} CASCADE")
        engine.dispose()


def run_dbt(env, *args, expected=0):
    executable = ROOT / "warehouse" / ".venv" / "bin" / "dbt"
    assert executable.is_file(), (
        "Install the warehouse environment with uv sync --project warehouse."
    )
    result = subprocess.run(
        [
            str(executable),
            *args,
            "--project-dir",
            str(ROOT / "warehouse"),
            "--profiles-dir",
            str(ROOT / "warehouse"),
        ],
        cwd=ROOT,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=120,
    )
    assert result.returncode == expected, result.stdout
    return result.stdout


def store_ping(
    engine, probe, minute, sent, received, rtt, *, measurement=1001, attempt=None
):
    ping = AtlasPingResult.model_validate(
        {
            "msm_id": measurement,
            "prb_id": probe,
            "timestamp": int((DAY + timedelta(minutes=minute)).timestamp()),
            "type": "ping",
            "sent": sent,
            "rcvd": received,
            "avg": rtt,
            "result": [{"rtt": rtt} if rtt is not None else {} for _ in range(received)]
            + [{"x": "*"} for _ in range(sent - received)],
        }
    )
    normalized = normalize_ping(ping, datetime.now(timezone.utc))
    return save_ping(engine, ping, normalized, backfill_attempt_id=attempt)


def query(engine, sql):
    with engine.connect() as connection:
        return connection.execute(text(sql)).all()


def assert_hourly_reference(engine, target):
    reference = (ROOT / "sql/analytics/hourly_ping_metrics.sql").read_text()
    assert query(engine, reference) == query(
        engine,
        f"""
        SELECT measurement_id, hour_utc, observation_count, observations_with_rtt,
            unique_probes, total_packets_sent, total_packets_received, total_packets_lost,
            average_rtt_ms, packet_loss_ratio
        FROM {target}.agg_ping_hourly ORDER BY hour_utc DESC, measurement_id
        """,
    )


def test_warehouse_build_and_late_backfill(warehouse):
    engine, target, env = warehouse
    with engine.begin() as connection:
        connection.execute(
            text("INSERT INTO dim_probe (probe_id, country_code) VALUES (10, 'NP')")
        )
        connection.execute(
            text("""
            INSERT INTO dim_measurement (measurement_id, measurement_type)
            VALUES (1001, 'ping')
        """)
        )
        connection.execute(
            text("""
            INSERT INTO collection_gaps
                (measurement_id, start_utc, stop_utc, reason, checked_at, report)
            VALUES (1001, :start, :stop, 'test', now(),
                jsonb_build_object('status', 'source_checked', 'recovered_observations', 1,
                    'checked_chunks', 1, 'total_chunks', 1, 'source_completeness', 'unknown'))
        """),
            {"start": DAY, "stop": DAY + timedelta(hours=1)},
        )

    assert store_ping(engine, 10, 5, 3, 2, 10) == "inserted"
    assert store_ping(engine, 20, 10, 1, 0, None) == "inserted"
    assert store_ping(engine, 10, 65, 2, 2, 20) == "inserted"
    assert store_ping(engine, 20, 70, 1, 1, None) == "inserted"
    assert store_ping(engine, 30, 120, 0, 0, None, measurement=1004) == "inserted"

    run_dbt(env, "build")
    assert_hourly_reference(engine, target)
    run_dbt(env, "source", "freshness")
    assert query(
        engine,
        f"""
        SELECT probe_id, metadata_known FROM {target}.dim_probe_current ORDER BY probe_id
    """,
    ) == [(10, True), (20, False), (30, False)]
    assert query(
        engine,
        f"""
        SELECT DISTINCT rtt_status FROM {target}.fct_ping ORDER BY rtt_status
    """,
    ) == [("measured",), ("missing_rtt",), ("no_packets_sent",), ("no_reply",)]
    assert query(
        engine,
        f"""
        SELECT reconciliation_status, recovered_observations, source_completeness
        FROM {target}.rpt_collection_gaps
    """,
    ) == [("source_checked", 1, "unknown")]
    hourly = f"""
        SELECT observation_count, total_packets_sent, total_packets_lost,
            average_rtt_ms, packet_loss_ratio
        FROM {target}.agg_ping_hourly
        WHERE measurement_id = 1001 ORDER BY hour_utc
    """
    unaffected_hour = query(engine, hourly)[1]

    stop = DAY + timedelta(hours=1)
    attempt = create_attempt(engine, 1001, DAY, stop)
    start_attempt(engine, attempt)
    assert store_ping(engine, 20, 40, 5, 5, 30, attempt=attempt) == "inserted"
    finish_attempt(engine, attempt, "succeeded")
    run_dbt(env, "build")
    assert_hourly_reference(engine, target)
    after_backfill = query(engine, hourly)
    assert after_backfill == [
        (3, 9, 2, Decimal("20"), Decimal("0.2222")),
        unaffected_hour,
    ]

    daily = f"""
        SELECT observation_count, unique_probes, total_packets_sent, total_packets_lost,
            average_rtt_ms, packet_loss_ratio
        FROM {target}.agg_ping_daily WHERE measurement_id = 1001
    """
    assert query(engine, daily) == [(5, 2, 12, 2, Decimal("20"), Decimal("0.1667"))]
    assert query(
        engine,
        f"""
        SELECT probe_id, observation_count, total_packets_sent, total_packets_lost
        FROM {target}.agg_ping_probe_hourly
        WHERE measurement_id = 1001 AND hour_utc = '2024-01-05 00:00:00'
        ORDER BY probe_id
    """,
    ) == [(10, 1, 3, 1), (20, 2, 6, 1)]
    assert query(
        engine,
        f"""
        SELECT packet_loss_ratio FROM {target}.agg_ping_daily WHERE measurement_id = 1004
    """,
    ) == [(None,)]

    replay = create_attempt(engine, 1001, DAY, stop)
    start_attempt(engine, replay)
    assert store_ping(engine, 20, 40, 5, 5, 30, attempt=replay) == "duplicate"
    finish_attempt(engine, replay, "succeeded")
    run_dbt(env, "build")
    assert query(engine, hourly) == after_backfill
    assert_hourly_reference(engine, target)

    with engine.begin() as connection:
        connection.execute(
            text(f"""
            UPDATE {target}.agg_ping_hourly SET observation_count = observation_count + 1
            WHERE measurement_id = 1001 AND hour_utc = '2024-01-05 00:00:00'
        """)
        )
        connection.execute(
            text("""
            UPDATE raw_results SET persisted_at = now() - interval '2 hours'
            WHERE backfill_attempt_id IS NULL
        """)
        )
    assert "FAIL 2" in run_dbt(
        env, "test", "--select", "assert_hourly_matches_reference", expected=1
    )
    assert "ERROR STALE" in run_dbt(env, "source", "freshness", expected=1)

    with engine.begin() as connection:
        connection.execute(
            text("""
            UPDATE raw_results SET payload = jsonb_set(payload, '{sent}', '999'::jsonb)
            WHERE measurement_id = 1001 AND probe_id = 10 AND event_time = :event_time
        """),
            {"event_time": DAY + timedelta(minutes=5)},
        )
    assert "FAIL 1" in run_dbt(
        env, "test", "--select", "assert_packet_counts_match_raw", expected=1
    )
    with engine.begin() as connection:
        connection.execute(
            text("""
            UPDATE raw_results SET payload = jsonb_set(payload, '{sent}', '1'::jsonb)
            WHERE measurement_id = 1001 AND probe_id = 10 AND event_time = :event_time
        """),
            {"event_time": DAY + timedelta(minutes=5)},
        )
    assert "FAIL 1" in run_dbt(
        env,
        "test",
        "--select",
        "accepted_values_stg_raw_results_payload_status__valid_ping",
        expected=1,
    )
    with engine.begin() as connection:
        connection.execute(
            text("""
            UPDATE raw_results SET payload = jsonb_set(payload, '{sent}', '3'::jsonb)
            WHERE measurement_id = 1001 AND probe_id = 10 AND event_time = :event_time
        """),
            {"event_time": DAY + timedelta(minutes=5)},
        )
    run_dbt(env, "build")
    assert_hourly_reference(engine, target)
