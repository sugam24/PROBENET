"""Initialize, operate, archive, and verify the M6 pipeline."""

import argparse
import json
import logging
import shutil
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, TopicPartition
from sqlalchemy import text

from probenet.backfill.rest_client import parse_utc
from probenet.storage.database import get_engine
from probenet.streaming.analytics import verified_hourly
from probenet.streaming.archive import (
    archive_usage,
    budget_bytes,
    export_window,
    restore_archive,
)
from probenet.streaming.clickhouse import TABLE, ClickHouse
from probenet.streaming.consumer import run_consumer
from probenet.streaming.kafka import (
    bootstrap_servers,
    committed_offsets,
    ensure_topic,
    group_id,
    topic_name,
)


def status(engine, root):
    topic = topic_name()
    consumer = Consumer(
        {"bootstrap.servers": bootstrap_servers(), "group.id": group_id()}
    )
    try:
        metadata = consumer.list_topics(topic, timeout=10).topics[topic]
        if metadata.error is not None:
            raise KafkaException(metadata.error)
        offsets = committed_offsets(
            consumer,
            [TopicPartition(topic, number) for number in sorted(metadata.partitions)],
        )
        lag = []
        for item in offsets:
            low, high = consumer.get_watermark_offsets(item, timeout=10, cached=False)
            lag.append(
                {
                    "partition": item.partition,
                    "earliest": low,
                    "latest": high,
                    "committed": item.offset if item.offset >= 0 else None,
                    "lag": max(0, high - max(low, item.offset)),
                    "expired_offset": 0 <= item.offset < low,
                    "offset_ahead_of_log": item.offset > high,
                }
            )
    finally:
        consumer.close()
    with ClickHouse() as ch:
        clickhouse_bytes = int(
            ch.query(
                "SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = 'probenet'"
            ).strip()
        )
        ch_disk = json.loads(
            ch.query(
                "SELECT sum(free_space) AS free_bytes FROM system.disks FORMAT JSONEachRow"
            )
        )
    with engine.connect() as connection:
        pg_bytes = connection.execute(
            text("SELECT pg_database_size(current_database())")
        ).scalar_one()
        quarantined = connection.execute(
            text("SELECT count(*) FROM kafka_quarantine")
        ).scalar_one()
    archive_bytes = archive_usage(root)
    fs_free = shutil.disk_usage(root if root.exists() else Path.cwd()).free
    alerts = []
    if archive_bytes >= budget_bytes() * 0.8:
        alerts.append("Archive is above 80% of budget.")
    if fs_free < 2 * 1024**3:
        alerts.append("Local archive filesystem has less than 2 GiB free.")
    if int(ch_disk["free_bytes"]) < 2 * 1024**3:
        alerts.append("ClickHouse reports less than 2 GiB of free storage.")
    if pg_bytes >= 4 * 1024**3:
        alerts.append("The PostgreSQL canonical database has reached 4 GiB.")
    if any(part["expired_offset"] for part in lag):
        alerts.append("A consumer offset has expired.")
    if any(part["offset_ahead_of_log"] for part in lag):
        alerts.append("A consumer offset is ahead of the Kafka log.")
    if any(part["committed"] is None and part["earliest"] > 0 for part in lag):
        alerts.append("The group has no offset and some Kafka history has expired.")
    if sum(part["lag"] for part in lag) >= 10_000:
        alerts.append("Kafka consumer lag has reached 10,000 records.")
    return {
        "topic": topic,
        "group": group_id(),
        "partitions": lag,
        "postgres_bytes": pg_bytes,
        "clickhouse_active_bytes": clickhouse_bytes,
        "clickhouse_disk_free_bytes": int(ch_disk["free_bytes"]),
        "archive_bytes": archive_bytes,
        "archive_budget_bytes": budget_bytes(),
        "local_fs_free_bytes": fs_free,
        "quarantined_messages": quarantined,
        "alerts": alerts,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init", help="Create the topic and ClickHouse projection.")
    consumer = sub.add_parser(
        "consume", help="Persist and project messages until interrupted."
    )
    consumer.add_argument("--max-messages", type=int)
    for name in ("archive", "verify"):
        command = sub.add_parser(name)
        command.add_argument("--measurement", type=int, required=True)
        command.add_argument("--start", required=True)
        command.add_argument("--stop", required=True)
        if name == "archive":
            command.add_argument("--root", type=Path, default=Path("data/archives"))
        else:
            command.add_argument("--table", default=TABLE)
    restore = sub.add_parser(
        "restore", help="Restore a verified archive into an explicitly named table."
    )
    restore.add_argument("directory", type=Path)
    restore.add_argument("--table", required=True)
    monitor = sub.add_parser("status")
    monitor.add_argument("--root", type=Path, default=Path("data/archives"))
    monitor.add_argument("--fail-on-alert", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    engine = get_engine()
    try:
        match args.command:
            case "init":
                ensure_topic()
                with ClickHouse() as clickhouse:
                    clickhouse.ensure_table()
                result = {"topic": topic_name(), "table": TABLE}
            case "consume":
                if args.max_messages is not None and args.max_messages < 1:
                    parser.error("--max-messages must be positive")
                result = {
                    "committed_messages": run_consumer(
                        engine, max_messages=args.max_messages
                    )
                }
            case "archive":
                result = {
                    "directory": export_window(
                        engine,
                        args.root,
                        args.measurement,
                        parse_utc(args.start),
                        parse_utc(args.stop),
                    )
                }
            case "restore":
                result = restore_archive(args.directory, args.table)
            case "verify":
                with ClickHouse() as clickhouse:
                    result = verified_hourly(
                        engine,
                        clickhouse,
                        args.measurement,
                        parse_utc(args.start),
                        parse_utc(args.stop),
                        table=args.table,
                    )
            case "status":
                result = status(engine, args.root)
        print(json.dumps(result, indent=2, default=str))
        if args.command == "status" and args.fail_on_alert and result["alerts"]:
            parser.exit(2)
    except KeyboardInterrupt:
        parser.exit(130, "Streaming operation interrupted.\n")
    except (ValueError, RuntimeError, KafkaException) as exc:
        parser.exit(1, f"{exc}\n")
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
