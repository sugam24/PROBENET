"""Bounded, immutable Parquet archives and verified ClickHouse restores."""

import hashlib
import json
import os
import shutil
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import text

from probenet.streaming.clickhouse import ClickHouse, validate_table
from probenet.streaming.projection import SELECT_FACTS

MAX_WINDOW = timedelta(hours=1)
MAX_ROWS = 250_000
BATCH_SIZE = 4096
MAX_ARCHIVE_BYTES = 128 * 1024**2
DEFAULT_BUDGET_BYTES = 4 * 1024**3
SCHEMA = pa.schema(
    [
        ("measurement_id", pa.int64()),
        ("probe_id", pa.int64()),
        ("event_time", pa.timestamp("us", tz="UTC")),
        ("received_at", pa.timestamp("us", tz="UTC")),
        ("address_family", pa.int16()),
        ("packets_sent", pa.int64()),
        ("packets_received", pa.int64()),
        ("average_rtt_ms", pa.float64()),
        ("minimum_rtt_ms", pa.float64()),
        ("maximum_rtt_ms", pa.float64()),
        ("backfill_attempt_id", pa.int64()),
        ("payload_hash", pa.string()),
    ]
)


def validate_window(measurement_id, start, stop):
    if not 1 <= measurement_id <= 2**31 - 1:
        raise ValueError("Measurement ID must be a positive PostgreSQL integer.")
    if start.utcoffset() is None or stop.utcoffset() is None:
        raise ValueError("Archive bounds must include a timezone.")
    start, stop = start.astimezone(timezone.utc), stop.astimezone(timezone.utc)
    if not start < stop <= datetime.now(timezone.utc) or stop - start > MAX_WINDOW:
        raise ValueError("Use a closed historical window of no more than one hour.")
    if start.date() != (stop - timedelta(microseconds=1)).date():
        raise ValueError("Archive windows must fit within one UTC date partition.")
    return start, stop


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def budget_bytes():
    result = int(os.getenv("PROBENET_ARCHIVE_BUDGET_BYTES", str(DEFAULT_BUDGET_BYTES)))
    if result <= 0:
        raise ValueError("The archive budget must be positive.")
    return result


def archive_usage(root: Path) -> int:
    return sum(
        path.stat().st_size for path in root.rglob("*.parquet") if path.is_file()
    )


def archive_directory(root: Path, measurement_id: int, start, stop) -> Path:
    parent = root / f"measurement_id={measurement_id}" / f"event_date={start.date()}"
    interval = f"{start.strftime('%H%M%S%f')}-{stop.strftime('%Y%m%dT%H%M%S%f')}"
    return parent / interval


def export_window(engine, root: Path, measurement_id: int, start, stop) -> Path:
    start, stop = validate_window(measurement_id, start, stop)
    root.mkdir(parents=True, exist_ok=True)
    destination = archive_directory(root, measurement_id, start, stop)
    parent = destination.parent
    parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        verified_archive(destination)
        return destination

    # Serialize writers for this archive root so the quota is checked consistently.
    with (root / ".archive.lock").open("a") as lock:
        import fcntl

        fcntl.flock(lock, fcntl.LOCK_EX)
        if destination.exists():
            verified_archive(destination)
            return destination
        used = archive_usage(root)
        available = min(
            budget_bytes() - used, shutil.disk_usage(root).free - 128 * 1024**2
        )
        if available <= 0:
            raise RuntimeError("Archive budget or filesystem reserve is exhausted.")
        with tempfile.TemporaryDirectory(dir=parent, prefix=".export-") as temp:
            staging = Path(temp) / "archive"
            staging.mkdir()
            path = staging / "observations.parquet"
            row_count = 0
            with (
                engine.connect() as connection,
                pq.ParquetWriter(path, SCHEMA, compression="zstd") as writer,
            ):
                rows = (
                    connection.execution_options(yield_per=BATCH_SIZE)
                    .execute(
                        text(
                            SELECT_FACTS
                            + """
                        WHERE f.measurement_id = :measurement AND f.event_time >= :start
                            AND f.event_time < :stop
                        ORDER BY f.event_time, f.probe_id LIMIT :limit
                    """
                        ),
                        {
                            "measurement": measurement_id,
                            "start": start,
                            "stop": stop,
                            "limit": MAX_ROWS + 1,
                        },
                    )
                    .mappings()
                )
                for batch in rows.partitions(BATCH_SIZE):
                    row_count += len(batch)
                    if row_count > MAX_ROWS:
                        raise ValueError(
                            "Archive row limit reached; use a smaller window."
                        )
                    writer.write_table(
                        pa.Table.from_pylist(
                            [dict(row) for row in batch], schema=SCHEMA
                        )
                    )
                    if path.stat().st_size > min(available, MAX_ARCHIVE_BYTES):
                        raise ValueError(
                            "Archive byte limit reached; use a smaller window."
                        )
            size = path.stat().st_size
            if size > min(available, MAX_ARCHIVE_BYTES):
                raise ValueError("Archive byte limit reached; use a smaller window.")
            manifest = {
                "version": 1,
                "measurement_id": measurement_id,
                "start_utc": start.isoformat(),
                "stop_utc": stop.isoformat(),
                "row_count": row_count,
                "byte_count": size,
                "sha256": digest(path),
                "source": "postgresql-canonical",
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            (staging / "manifest.json").write_text(
                json.dumps(manifest, indent=2) + "\n"
            )
            staging.rename(destination)
    return destination


def verified_archive(directory: Path):
    manifest = json.loads((directory / "manifest.json").read_text())
    if manifest.get("version") != 1 or manifest.get("source") != "postgresql-canonical":
        raise ValueError("Unsupported archive manifest.")
    measurement = manifest["measurement_id"]
    start, stop = validate_window(
        measurement,
        datetime.fromisoformat(manifest["start_utc"]),
        datetime.fromisoformat(manifest["stop_utc"]),
    )
    file = directory / "observations.parquet"
    size = file.stat().st_size
    if (
        size > MAX_ARCHIVE_BYTES
        or size != manifest["byte_count"]
        or digest(file) != manifest["sha256"]
    ):
        raise ValueError("Parquet file size or checksum differs from its manifest.")
    parquet = pq.ParquetFile(file)
    if (
        parquet.schema_arrow != SCHEMA
        or parquet.metadata.num_rows != manifest["row_count"]
    ):
        raise ValueError("Parquet schema or row count differs from its manifest.")
    if not 0 <= manifest["row_count"] <= MAX_ROWS:
        raise ValueError("Parquet row count exceeds the archive limit.")
    return manifest, parquet, start, stop


def restore_archive(directory: Path, table: str):
    table = validate_table(table)
    manifest, parquet, start, stop = verified_archive(directory)
    previous_key = None
    # Check all keys and scope before opening the ClickHouse destination.
    for batch in parquet.iter_batches(
        batch_size=BATCH_SIZE, columns=["measurement_id", "event_time", "probe_id"]
    ):
        for row in batch.to_pylist():
            timestamp = row["event_time"]
            key = (timestamp, row["probe_id"])
            if (
                row["measurement_id"] != manifest["measurement_id"]
                or not start <= timestamp < stop
            ):
                raise ValueError(
                    "Parquet contains a record outside its declared interval."
                )
            if previous_key is not None and key <= previous_key:
                raise ValueError(
                    "Parquet contains a duplicate or unordered event identity."
                )
            previous_key = key
    with ClickHouse() as clickhouse:
        clickhouse.ensure_table(table)
        for batch in parquet.iter_batches(batch_size=BATCH_SIZE):
            clickhouse.insert(batch.to_pylist(), table)
    return manifest
