"""Durable state transitions for historical import attempts."""

from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Literal

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import Engine
from sqlalchemy.sql import bindparam

TerminalStatus = Literal["succeeded", "failed", "incomplete"]


class ManifestStateError(RuntimeError):
    """An import attempt conflicts with the manifest's current state."""


def create_attempt(
    engine: Engine,
    measurement_id: int,
    start: datetime,
    stop: datetime,
    *,
    probe_ids: Sequence[int] = (),
    gap_id: int | None = None,
) -> int:
    """Commit a pending attempt and return its ID."""
    if measurement_id <= 0 or any(probe_id <= 0 for probe_id in probe_ids):
        raise ValueError("Measurement and probe IDs must be positive.")
    if start.utcoffset() is None or stop.utcoffset() is None:
        raise ValueError("Start and stop must be timezone-aware.")
    start = start.astimezone(timezone.utc)
    stop = stop.astimezone(timezone.utc)
    if start >= stop:
        raise ValueError("Start must be before stop.")

    with engine.begin() as connection:
        attempt_id = connection.execute(
            text("""
                INSERT INTO backfill_interval_manifest (
                    measurement_id, start_utc, stop_utc, probe_ids, gap_id
                )
                VALUES (:measurement_id, :start, :stop, :probe_ids, :gap_id)
                ON CONFLICT (measurement_id, start_utc, stop_utc, probe_ids)
                    WHERE status IN ('pending', 'running')
                DO NOTHING
                RETURNING id
            """),
            {
                "measurement_id": measurement_id,
                "start": start,
                "stop": stop,
                "probe_ids": sorted(set(probe_ids)),
                "gap_id": gap_id,
            },
        ).scalar_one_or_none()
        if attempt_id is None:
            raise ManifestStateError("This interval already has an active attempt.")
        return attempt_id


def start_attempt(engine: Engine, attempt_id: int) -> None:
    """Claim a pending attempt before starting the import."""
    with engine.begin() as connection:
        claimed = connection.execute(
            text("""
                UPDATE backfill_interval_manifest
                SET status = 'running', started_at = now()
                WHERE id = :attempt_id AND status = 'pending'
                RETURNING id
            """),
            {"attempt_id": attempt_id},
        ).scalar_one_or_none()
        if claimed is None:
            raise ManifestStateError(
                f"Attempt {attempt_id} is missing or no longer pending."
            )


def finish_attempt(
    engine: Engine,
    attempt_id: int,
    status: TerminalStatus,
    *,
    error: str | None = None,
    evidence: dict | None = None,
) -> None:
    """Record a running attempt's outcome after processing stops."""
    if status not in {"succeeded", "failed", "incomplete"}:
        raise ValueError("Expected succeeded, failed, or incomplete.")
    if status == "succeeded":
        if error is not None:
            raise ValueError("A succeeded attempt cannot have an error.")
    elif error is None or not error.strip():
        raise ValueError("A failed or incomplete attempt requires a reason.")

    with engine.begin() as connection:
        finished = connection.execute(
            text("""
                UPDATE backfill_interval_manifest
                SET status = :status, finished_at = now(), error = :error,
                    evidence = :evidence
                WHERE id = :attempt_id AND status = 'running'
                RETURNING id
            """).bindparams(bindparam("evidence", type_=JSONB(none_as_null=True))),
            {
                "attempt_id": attempt_id,
                "status": status,
                "error": error,
                "evidence": evidence,
            },
        ).scalar_one_or_none()
        if finished is None:
            raise ManifestStateError(
                f"Attempt {attempt_id} is missing or no longer running."
            )


def mark_abandoned_attempts(engine: Engine, measurement_id: int) -> None:
    """End abandoned attempts after acquiring the measurement's import lock."""
    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE backfill_interval_manifest
                SET status = 'incomplete', started_at = COALESCE(started_at, now()),
                    finished_at = now(), error = 'Worker exited before recording an outcome'
                WHERE measurement_id = :measurement_id AND status IN ('pending', 'running')
            """),
            {"measurement_id": measurement_id},
        )


def latest_chunks(engine, measurement_id, start, stop, probe_ids, gap_id):
    """Read the latest outcome for each exact chunk in this import scope."""
    with engine.connect() as connection:
        rows = connection.execute(
            text("""
                SELECT DISTINCT ON (start_utc, stop_utc)
                    id, start_utc, stop_utc, status, evidence
                FROM backfill_interval_manifest
                WHERE measurement_id = :measurement_id AND start_utc >= :start
                    AND stop_utc <= :stop AND probe_ids = CAST(:probe_ids AS bigint[])
                    AND gap_id IS NOT DISTINCT FROM CAST(:gap_id AS bigint)
                ORDER BY start_utc, stop_utc, id DESC
            """),
            {
                "measurement_id": measurement_id,
                "start": start,
                "stop": stop,
                "probe_ids": list(probe_ids),
                "gap_id": gap_id,
            },
        ).mappings()
        return {(row["start_utc"], row["stop_utc"]): dict(row) for row in rows}


def list_attempts(engine: Engine, measurement_id: int, limit: int) -> list[dict]:
    """Return recent attempts for an operator's status check."""
    with engine.connect() as connection:
        rows = connection.execute(
            text("""
                SELECT id, measurement_id, start_utc, stop_utc, probe_ids, status,
                    gap_id, created_at, started_at, finished_at, evidence, error
                FROM backfill_interval_manifest
                WHERE measurement_id = :measurement_id ORDER BY id DESC LIMIT :limit
            """),
            {"measurement_id": measurement_id, "limit": limit},
        ).mappings()
        return [dict(row) for row in rows]
