"""ClickHouse projection and immediately deduplicated analytical queries."""

import json
import math
import os
import re
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal

import httpx
from dotenv import load_dotenv

from probenet.storage.database import PROJECT_ROOT
from probenet.streaming.projection import COLUMNS

TABLE = "ping_events"
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,62}")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MICROSECOND = timedelta(microseconds=1)


def validate_table(table: str) -> str:
    if not IDENTIFIER.fullmatch(table):
        raise ValueError(
            "ClickHouse table name must use lowercase letters, numbers, and underscores."
        )
    return table


def round_decimal(value, scale: str):
    return (
        None
        if value is None
        else Decimal(str(value)).quantize(Decimal(scale), rounding=ROUND_HALF_UP)
    )


class ClickHouse:
    def __init__(self, *, timeout: float = 30):
        load_dotenv(PROJECT_ROOT / ".env")
        password = (
            os.getenv("PROBENET_CLICKHOUSE_PASSWORD")
            or os.environ["PROBENET_DB_PASSWORD"]
        )
        self.client = httpx.Client(
            base_url=os.getenv("PROBENET_CLICKHOUSE_URL", "http://127.0.0.1:8123"),
            headers={"X-ClickHouse-User": "probenet", "X-ClickHouse-Key": password},
            timeout=timeout,
        )

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.client.close()

    def query(self, sql: str, params=None, data=None):
        parameters = {
            "database": "probenet",
            "wait_end_of_query": "1",
            **(params or {}),
        }
        if data is None:
            response = self.client.post("/", params=parameters, content=sql.encode())
        else:
            response = self.client.post(
                "/", params={**parameters, "query": sql}, content=data
            )
        if response.is_error:
            raise RuntimeError(
                f"ClickHouse HTTP {response.status_code}: {response.text[:600]}"
            )
        return response.text

    def ensure_table(self, table: str = TABLE) -> None:
        table = validate_table(table)
        self.query(f"""
            CREATE TABLE IF NOT EXISTS {table} (
                measurement_id UInt32,
                probe_id UInt32,
                event_time DateTime64(6, 'UTC'),
                received_at DateTime64(6, 'UTC'),
                address_family Nullable(UInt8),
                packets_sent UInt32,
                packets_received UInt32,
                average_rtt_ms Nullable(Float64),
                minimum_rtt_ms Nullable(Float64),
                maximum_rtt_ms Nullable(Float64),
                backfill_attempt_id Nullable(UInt64),
                payload_hash FixedString(64),
                projected_at DateTime64(6, 'UTC') DEFAULT now64(6)
            ) ENGINE = ReplacingMergeTree(projected_at)
            PARTITION BY toYYYYMM(event_time)
            ORDER BY (measurement_id, event_time, probe_id)
            TTL toDateTime(projected_at) + INTERVAL 90 DAY
            SETTINGS fsync_after_insert = 1, fsync_part_directory = 1
        """)

    def insert(self, rows: list[dict], table: str = TABLE) -> None:
        if not rows:
            return
        table = validate_table(table)
        lines = []
        for row in rows:
            record = {column: row[column] for column in COLUMNS}
            for column in ("event_time", "received_at"):
                timestamp = record[column].astimezone(timezone.utc)
                record[column] = timestamp.strftime("%Y-%m-%d %H:%M:%S.%f")
            for column in ("average_rtt_ms", "minimum_rtt_ms", "maximum_rtt_ms"):
                value = record[column]
                if value is not None and not math.isfinite(value):
                    raise ValueError(f"Canonical {column} is not finite.")
            lines.append(json.dumps(record, allow_nan=False))
        self.query(
            f"INSERT INTO {table} FORMAT JSONEachRow", data="\n".join(lines).encode()
        )

    def hourly(self, measurement_id, start, stop, *, table=TABLE):
        table = validate_table(table)
        sql = f"""
            SELECT formatDateTime(toStartOfHour(event_time), '%Y-%m-%dT%H:%i:%SZ', 'UTC') AS hour_utc,
                measurement_id, count() AS observation_count,
                count(average_rtt_ms) AS observations_with_rtt,
                uniqExact(probe_id) AS unique_probes,
                sum(packets_sent) AS total_packets_sent,
                sum(packets_received) AS total_packets_received,
                sum(packets_sent - packets_received) AS total_packets_lost,
                avgOrNull(average_rtt_ms) AS mean_rtt
            FROM {table} FINAL
            WHERE measurement_id = {{measurement:UInt32}} AND event_time >= fromUnixTimestamp64Micro({{start:Int64}}, 'UTC')
                AND event_time < fromUnixTimestamp64Micro({{stop:Int64}}, 'UTC')
            GROUP BY measurement_id, toStartOfHour(event_time)
            ORDER BY hour_utc DESC
            SETTINGS output_format_json_quote_64bit_integers = 0, max_threads = 2
            FORMAT JSONEachRow
        """
        params = {
            "param_measurement": measurement_id,
            "param_start": (start - EPOCH) // MICROSECOND,
            "param_stop": (stop - EPOCH) // MICROSECOND,
        }
        rows = [json.loads(line) for line in self.query(sql, params).splitlines()]
        for row in rows:
            row["average_rtt_ms"] = round_decimal(row.pop("mean_rtt"), "0.01")
            sent = row["total_packets_sent"]
            row["packet_loss_ratio"] = (
                round_decimal(Decimal(row["total_packets_lost"]) / sent, "0.0001")
                if sent
                else None
            )
        return rows
