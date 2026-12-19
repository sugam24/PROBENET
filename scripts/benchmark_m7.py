"""Measure a bounded live sample, verified query latency, and repeated Parquet restores."""

import argparse
import json
from datetime import datetime
from functools import partial
from pathlib import Path
from statistics import quantiles
from time import perf_counter

from sqlalchemy import text

from probenet.collectors.subscriber import load_measurements
from probenet.storage.database import get_engine
from probenet.streaming.analytics import postgres_hourly, verified_hourly
from probenet.streaming.archive import restore_archive, verified_archive
from probenet.streaming.clickhouse import ClickHouse


def latency_ms(seconds):
    percentiles = quantiles(seconds, n=100, method="inclusive")
    return {"p50_ms": round(percentiles[49] * 1000, 2), "p95_ms": round(percentiles[94] * 1000, 2)}


def time_calls(action, count):
    samples = []
    for _ in range(count):
        begin = perf_counter()
        action()
        samples.append(perf_counter() - begin)
    return samples


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--rebuild-table", required=True, help="Dedicated ClickHouse benchmark table")
    parser.add_argument("--live-start", required=True, type=datetime.fromisoformat)
    parser.add_argument("--live-stop", required=True, type=datetime.fromisoformat)
    args = parser.parse_args()
    if (
        args.live_start.utcoffset() is None or args.live_stop.utcoffset() is None
        or not 0 < (args.live_stop - args.live_start).total_seconds() <= 3600
    ):
        parser.error("Supply a positive timezone-aware live sample of at most one hour.")
    if not args.rebuild_table.startswith("m7_bench_"):
        parser.error("Use a dedicated table named m7_bench_*.")
    engine = get_engine()
    live_measurements = load_measurements()
    try:
        with engine.connect() as connection:
            live = dict(connection.execute(text("""
                WITH rows AS (
                    SELECT extract(epoch FROM persisted_at - received_at) AS delay
                    FROM raw_results
                    WHERE persisted_at >= :start AND persisted_at < :stop AND backfill_attempt_id IS NULL
                        AND measurement_id = ANY(CAST(:measurements AS integer[]))
                )
                SELECT count(*) AS observations, count(*) FILTER (WHERE delay >= 0) AS delay_samples,
                    percentile_cont(0.5) WITHIN GROUP (ORDER BY delay) FILTER (WHERE delay >= 0) AS p50_seconds,
                    percentile_cont(0.95) WITHIN GROUP (ORDER BY delay) FILTER (WHERE delay >= 0) AS p95_seconds
                FROM rows
            """), {"start": args.live_start, "stop": args.live_stop,
                   "measurements": live_measurements}).mappings().one())
        duration = (args.live_stop - args.live_start).total_seconds()
        live.update(measurement_ids=live_measurements, window_seconds=duration,
                    observations_per_second=live["observations"] / duration)
        manifest, _, start, stop = verified_archive(args.archive)
        measurement = manifest["measurement_id"]
        restore = partial(restore_archive, args.archive, args.rebuild_table)
        restore()
        with ClickHouse() as ch:
            verified_hourly(engine, ch, measurement, start, stop, table=args.rebuild_table)
            replay = time_calls(restore, 8)
            reference = partial(postgres_hourly, engine, measurement, start, stop)
            projected = partial(ch.hourly, measurement, start, stop, table=args.rebuild_table)
            reference()
            projected()
            pg = time_calls(reference, 20)
            clickhouse = time_calls(projected, 20)
            verified_hourly(engine, ch, measurement, start, stop, table=args.rebuild_table)
            size = int(ch.query(
                "SELECT sum(bytes_on_disk) FROM system.parts WHERE active "
                "AND table = {name:String}", {"param_name": args.rebuild_table}
            ).strip())
        print(json.dumps({
            "live": live,
            "reference": {"measurement_id": measurement, "start": start, "stop": stop,
                          "observations": manifest["row_count"], "parquet_bytes": manifest["byte_count"],
                          "clickhouse_active_part_bytes": size},
            "archive_replay": latency_ms(replay) | {
                "runs": len(replay), "observations_per_second": manifest["row_count"] * len(replay) / sum(replay),
            },
            "postgres_query": latency_ms(pg) | {"runs": len(pg)},
            "clickhouse_query": latency_ms(clickhouse) | {"runs": len(clickhouse)},
        }, default=str, indent=2))
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
