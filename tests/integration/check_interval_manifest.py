"""Run explicitly against a migrated PostgreSQL test database."""

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import text

from probenet.storage.database import get_engine
from probenet.storage.interval_manifest import (
    ManifestStateError,
    create_attempt,
    finish_attempt,
    start_attempt,
)


def test_interval_attempt_history():
    engine = get_engine()
    measurement_id = uuid4().int % (2**62) + 1
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    stop = start + timedelta(minutes=5)

    try:
        first = create_attempt(engine, measurement_id, start, stop, probe_ids=[20, 10])
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT status FROM backfill_interval_manifest WHERE id = :id"),
                {"id": first},
            ).scalar_one() == "pending"

        with pytest.raises(ManifestStateError, match="active attempt"):
            create_attempt(engine, measurement_id, start, stop, probe_ids=[10, 20, 10])
        with pytest.raises(ManifestStateError, match="no longer running"):
            finish_attempt(engine, first, "succeeded")

        start_attempt(engine, first)
        with pytest.raises(ManifestStateError, match="no longer pending"):
            start_attempt(engine, first)
        with pytest.raises(ManifestStateError, match="active attempt"):
            create_attempt(engine, measurement_id, start, stop, probe_ids=[10, 20])
        finish_attempt(engine, first, "incomplete", error="Worker stopped during import")

        second = create_attempt(engine, measurement_id, start, stop, probe_ids=[10, 20])
        start_attempt(engine, second)
        finish_attempt(engine, second, "failed", error="HTTP retries exhausted")
        third = create_attempt(engine, measurement_id, start, stop, probe_ids=[10, 20])
        start_attempt(engine, third)
        finish_attempt(engine, third, "succeeded")
        with pytest.raises(ManifestStateError, match="no longer running"):
            finish_attempt(engine, first, "succeeded")

        with engine.connect() as connection:
            rows = connection.execute(
                text("""
                    SELECT id, status, start_utc, stop_utc, probe_ids, error,
                           created_at, started_at, finished_at
                    FROM backfill_interval_manifest
                    WHERE measurement_id = :measurement_id
                    ORDER BY id
                """),
                {"measurement_id": measurement_id},
            ).all()

        assert [(row.id, row.status, row.error) for row in rows] == [
            (first, "incomplete", "Worker stopped during import"),
            (second, "failed", "HTTP retries exhausted"),
            (third, "succeeded", None),
        ]
        for row in rows:
            assert (row.start_utc, row.stop_utc, row.probe_ids) == (start, stop, [10, 20])
            assert row.created_at <= row.started_at <= row.finished_at
    finally:
        with engine.begin() as connection:
            connection.execute(
                text("""
                    DELETE FROM backfill_interval_manifest
                    WHERE measurement_id = :measurement_id
                """),
                {"measurement_id": measurement_id},
            )
        engine.dispose()
