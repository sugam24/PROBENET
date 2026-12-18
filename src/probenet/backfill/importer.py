"""Import and reconcile bounded RIPE Atlas history through the canonical ping sink."""

from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone

from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from probenet.backfill.rest_client import (
    HistoricalRecordError,
    build_results_url,
    stream_results,
)
from probenet.storage.collection_gaps import get_gap, save_report
from probenet.storage.interval_manifest import (
    ManifestStateError,
    create_attempt,
    finish_attempt,
    latest_chunks,
    mark_abandoned_attempts,
    start_attempt,
)
from probenet.storage.ping_repository import PayloadConflictError, save_ping
from probenet.streaming.delivery import BackfillPublisher
from probenet.streaming.envelope import make_envelope
from probenet.streaming.kafka import BATCH_SIZE, kafka_enabled

CHUNK_DURATION = timedelta(minutes=5)
CHUNK_OVERLAP = timedelta(seconds=15)
MAX_MANUAL_WINDOW = timedelta(days=1)
DEFAULT_CHUNKS = 12
MAX_CHUNKS = 48


class ImportFailed(RuntimeError):
    """A chunk could not finish and its checkpoint was recorded."""


def chunk_windows(
    start: datetime, stop: datetime
) -> Iterator[tuple[datetime, datetime]]:
    while start < stop:
        end = min(start + CHUNK_DURATION, stop)
        yield start, end
        start = end


def validate_scope(measurement_id, start, stop, probe_ids, max_chunks):
    if not 0 < measurement_id <= 2**31 - 1:
        raise ValueError("Measurement ID must be a positive PostgreSQL integer.")
    if any(not 0 < probe_id <= 2**31 - 1 for probe_id in probe_ids):
        raise ValueError("Probe IDs must be positive PostgreSQL integers.")
    if len(probe_ids) > 100:
        raise ValueError("At most 100 probe IDs can be requested at once.")
    if start.utcoffset() is None or stop.utcoffset() is None:
        raise ValueError("Start and stop must include a timezone.")
    start, stop = start.astimezone(timezone.utc), stop.astimezone(timezone.utc)
    if start.microsecond or stop.microsecond:
        raise ValueError("Start and stop must be whole-second timestamps.")
    if not start < stop <= datetime.now(timezone.utc):
        raise ValueError("Start must precede stop and the window must be historical.")
    if not 1 <= max_chunks <= MAX_CHUNKS:
        raise ValueError(f"Chunk limit must be between 1 and {MAX_CHUNKS}.")


@contextmanager
def import_lock(engine: Engine, measurement_id: int):
    # The database releases the session lock when the worker's connection dies.
    with engine.connect() as connection:
        params = {"key": -measurement_id}
        locked = connection.execute(
            text("SELECT pg_try_advisory_lock(:key)"),
            params,
        ).scalar_one()
        if not locked:
            raise ManifestStateError(
                f"Measurement {measurement_id} already has a backfill worker."
            )
        try:
            connection.commit()
            mark_abandoned_attempts(engine, measurement_id)
            yield
        finally:
            if not connection.invalidated:
                try:
                    connection.execute(text("SELECT pg_advisory_unlock(:key)"), params)
                    connection.commit()
                except SQLAlchemyError:
                    connection.invalidate()
                    raise


def import_chunk(engine, measurement_id, window, request_start, probe_ids, gap_id):
    start, stop = window
    url = build_results_url(measurement_id, request_start, stop, list(probe_ids), "txt")
    attempt_id = create_attempt(
        engine,
        measurement_id,
        start,
        stop,
        probe_ids=probe_ids,
        gap_id=gap_id,
    )
    start_attempt(engine, attempt_id)
    evidence = {
        "api": {"request_url": url},
        "fetched_count": 0,
        "inserted_count": 0,
        "duplicate_count": 0,
        "conflict_count": 0,
        "rejected_count": 0,
        "ignored_stop_boundary_count": 0,
        "window_observations": 0,
        "probe_count": 0,
    }
    probes = set()
    try:
        publisher = BackfillPublisher(engine) if kafka_enabled() else None
        pending = []
        with closing(stream_results(url, metadata=evidence["api"])) as records:
            for source, ping in records:
                evidence["fetched_count"] += 1
                if (
                    ping.measurement_id != measurement_id
                    or (probe_ids and ping.probe_id not in probe_ids)
                    or not request_start <= ping.event_time <= stop
                ):
                    raise HistoricalRecordError(
                        "Source returned an observation outside the request."
                    )
                if ping.event_time == stop:
                    evidence["ignored_stop_boundary_count"] += 1
                    continue

                if ping.event_time >= start:
                    evidence["window_observations"] += 1
                    probes.add(ping.probe_id)

                if publisher is not None:
                    pending.append(make_envelope(source, ping, attempt_id=attempt_id))
                    if len(pending) == BATCH_SIZE:
                        flush_backfill(publisher, pending, evidence)
                    continue

                try:
                    outcome = save_ping(
                        engine, source, ping, backfill_attempt_id=attempt_id
                    )
                except PayloadConflictError:
                    evidence["conflict_count"] += 1
                else:
                    evidence[f"{outcome}_count"] += 1
        if pending:
            flush_backfill(publisher, pending, evidence)

    except (Exception, KeyboardInterrupt) as exc:
        evidence["fetched_count"] = max(
            evidence["fetched_count"], evidence["api"].get("lines_read", 0)
        )
        if isinstance(exc, HistoricalRecordError):
            evidence["rejected_count"] += 1
        if isinstance(exc, KeyboardInterrupt):
            reason = "Interrupted by operator."
        elif isinstance(exc, SQLAlchemyError):
            reason = f"PostgreSQL write failed ({type(exc).__name__})."
        else:
            reason = str(exc)[:500] or type(exc).__name__
        evidence["probe_count"] = len(probes)
        evidence["accepted_count"] = (
            evidence["inserted_count"] + evidence["duplicate_count"]
        )
        status = (
            "incomplete"
            if isinstance(exc, KeyboardInterrupt)
            or probes
            or (
                evidence["inserted_count"]
                + evidence["duplicate_count"]
                + evidence["conflict_count"]
            )
            else "failed"
        )
        finish_attempt(engine, attempt_id, status, error=reason, evidence=evidence)
        if isinstance(exc, KeyboardInterrupt):
            raise
        raise ImportFailed(f"Attempt {attempt_id} {status}. {reason}") from exc

    evidence["probe_count"] = len(probes)
    evidence["accepted_count"] = (
        evidence["inserted_count"] + evidence["duplicate_count"]
    )
    finish_attempt(engine, attempt_id, "succeeded", evidence=evidence)
    return {"id": attempt_id, "status": "succeeded", "evidence": evidence}


def flush_backfill(publisher, pending, evidence):
    outcomes = publisher.send_and_wait(pending)
    for outcome in outcomes:
        evidence[f"{outcome}_count"] += 1
    if "rejected" in outcomes:
        raise ValueError("The historical Kafka consumer quarantined an observation.")
    pending.clear()


def run_chunks(
    engine,
    measurement_id,
    start,
    stop,
    probe_ids,
    max_chunks,
    rerun,
    gap_id,
    *,
    recheck=False,
):
    latest = latest_chunks(engine, measurement_id, start, stop, probe_ids, gap_id)
    results = []
    reused = 0
    for window in chunk_windows(start, stop):
        prior = latest.get(window)
        if not rerun and prior and prior["status"] == "succeeded" and prior["evidence"]:
            evidence = prior["evidence"]
            if not recheck or (
                evidence["window_observations"] and not evidence["conflict_count"]
            ):
                reused += 1
                continue
        if len(results) == max_chunks:
            break
        request_start = max(start, window[0] - CHUNK_OVERLAP)
        result = import_chunk(
            engine, measurement_id, window, request_start, probe_ids, gap_id
        )
        results.append({"start_utc": window[0], "stop_utc": window[1], **result})
    total = (
        stop - start + CHUNK_DURATION - timedelta(microseconds=1)
    ) // CHUNK_DURATION
    return {
        "measurement_id": measurement_id,
        "start_utc": start,
        "stop_utc": stop,
        "total_chunks": total,
        "reused_chunks": reused,
        "attempts": results,
        "checkpoint_reached": reused + len(results) == total,
        "source_completeness": "unknown",
    }


def backfill(
    engine: Engine,
    measurement_id: int,
    start: datetime,
    stop: datetime,
    *,
    probe_ids=(),
    max_chunks: int = DEFAULT_CHUNKS,
    rerun: bool = False,
) -> dict:
    probe_ids = tuple(sorted(set(probe_ids)))
    validate_scope(measurement_id, start, stop, probe_ids, max_chunks)
    start, stop = start.astimezone(timezone.utc), stop.astimezone(timezone.utc)
    if stop - start > MAX_MANUAL_WINDOW:
        raise ValueError("A manual import window can span at most 24 hours.")
    # Replays have no separate resume namespace. Require them to fit in one invocation.
    if rerun and stop - start > max_chunks * CHUNK_DURATION:
        raise ValueError("The replay window must fit within the requested chunk limit.")
    with import_lock(engine, measurement_id):
        return run_chunks(
            engine, measurement_id, start, stop, probe_ids, max_chunks, rerun, None
        )


def reconciliation_report(engine, gap, error):
    start, stop = gap["start_utc"], gap["stop_utc"]
    latest = latest_chunks(engine, gap["measurement_id"], start, stop, (), gap["id"])
    total = checked = empty = conflicts = rejected = already_present = 0
    for window in chunk_windows(start, stop):
        total += 1
        attempt = latest.get(window)
        if attempt:
            evidence = attempt["evidence"] or {}
            conflicts += evidence.get("conflict_count", 0)
            rejected += evidence.get("rejected_count", 0)
            already_present += evidence.get("duplicate_count", 0)
            if attempt["status"] == "succeeded" and evidence:
                checked += 1
                empty += int(evidence["window_observations"] == 0)

    notes = []
    if checked < total:
        notes.append(
            "Some chunks still need a successful historical request and write."
        )
    if empty:
        notes.append("The source returned no observations inside some chunks.")
    if conflicts:
        notes.append(
            "Some source payloads conflicted with preserved canonical observations."
        )
    if rejected:
        notes.append("Some source records were rejected.")
    return save_report(
        engine,
        gap["id"],
        {
            "status": "unresolved" if notes or error else "source_checked",
            "checked_chunks": checked,
            "total_chunks": total,
            "empty_chunks": empty,
            "duplicate_observations": already_present,
            "conflicts": conflicts,
            "rejected": rejected,
            "notes": notes,
            "last_error": error,
            "source_completeness": "unknown",
        },
    )


def reconcile_gap(
    engine: Engine,
    gap_id: int,
    *,
    max_chunks: int = DEFAULT_CHUNKS,
    recheck: bool = False,
) -> dict:
    gap = get_gap(engine, gap_id)
    stop = gap["stop_utc"]
    if stop is None:
        raise ValueError(
            "The gap is still open. Reconnect the collector before reconciliation."
        )
    measurement_id = gap["measurement_id"]
    start = gap["start_utc"]
    validate_scope(measurement_id, start, stop, (), max_chunks)
    with import_lock(engine, measurement_id):
        try:
            run_chunks(
                engine,
                measurement_id,
                start,
                stop,
                (),
                max_chunks,
                False,
                gap_id,
                recheck=recheck,
            )
        except (ImportFailed, KeyboardInterrupt) as exc:
            reconciliation_report(engine, gap, str(exc) or "Interrupted by operator.")
            raise
        return reconciliation_report(engine, gap, None)
