# M6 · Kafka, ClickHouse, and Parquet

The streaming profile adds a one-broker Kafka topic and a ClickHouse analytical projection. Live RIPE Atlas observations and opted-in REST backfills share the same versioned Kafka envelope. A consumer validates each message, stores canonical data in PostgreSQL, and projects the canonical row to ClickHouse. PostgreSQL also supplies bounded Parquet exports for rebuilding the projection.

```mermaid
flowchart LR
    Live[RIPE Atlas live collector] --> Topic[Kafka atlas.results.raw]
    Backfill[Historical REST importer] --> Topic
    Topic --> Worker[Validating consumer]
    Worker --> PG[PostgreSQL canonical facts]
    Worker --> Quarantine[PostgreSQL quarantine and backfill receipts]
    Worker --> CH[ClickHouse ping_events]
    PG --> Parquet[Parquet archive and manifest]
    Parquet --> CH
    PG --> Verify[Verified hourly API]
    CH --> Verify
```

## Run locally

Set `PROBENET_DB_PASSWORD` in the project’s ignored `.env`. ClickHouse can use a separate `PROBENET_CLICKHOUSE_PASSWORD` and otherwise uses the development database password. Kafka and ClickHouse publish ports only on loopback.

```bash
uv sync --locked
docker compose --profile streaming up -d --wait db kafka clickhouse
uv run --locked alembic upgrade head
uv run --locked python -m probenet.streaming init
```

Run the Kafka consumer in one terminal.

```bash
uv run --locked python -m probenet.streaming consume
```

Run the collector in another terminal. Kafka acknowledgements are logged in `pings_kafka_acknowledged`. Inspect consumer progress with `status`.

```bash
PROBENET_INGEST_TRANSPORT=kafka uv run --locked python -m probenet.collectors.subscriber
uv run --locked python -m probenet.streaming status --fail-on-alert
```

The Kafka path for historical imports uses the existing manifest and resume controls.

```bash
PROBENET_INGEST_TRANSPORT=kafka uv run --locked python -m probenet.backfill run \
  --measurement 1001 --start 2026-11-01T12:00:00Z \
  --stop 2026-11-01T12:15:00Z --probe-id 72 --rerun
```

Keep the consumer running during this command. If durable receipts fail to arrive within 60 seconds, the manifest records the failed attempt. Once the consumer recovers, use the manifest to inspect the outcome and start a new attempt as needed. The storage-only quick start and the existing Airflow profile use the original direct PostgreSQL transport. A process can select that path explicitly with `PROBENET_INGEST_TRANSPORT=postgres`.

## Event identity and delivery

| Field | Meaning |
| --- | --- |
| Kafka key | ASCII `measurement_id:probe_id:source_timestamp_seconds`, shared by live capture and historical reruns |
| `schema_version` | Required integer `1` |
| `delivery_id` | Required UUID for one published delivery. Kafka retries retain it. A new import may issue a new UUID for the same observation. |
| `event_time` | Source timestamp expressed as a timezone-aware datetime. The consumer checks it against the original result. |
| `received_at` | Time the collector or importer received the result |
| `source_type` | `live` or `backfill` |
| `backfill_attempt_id` | PostgreSQL manifest attempt ID, required for a backfill |
| `payload` | Validated RIPE Atlas ping result with source fields |

The producer uses `acks=all`, Kafka producer idempotence, at most three retries, and a ten-second delivery deadline. A publish counts as successful only after its delivery callback acknowledges it. The single broker has one replica.

The consumer disables automatic offset commits. For each bounded batch it commits PostgreSQL facts and quarantine entries, synchronously writes the ClickHouse projection, and records any historical receipts. It then commits the next Kafka offset. Invalid records are stored with the topic, partition, offset, reason, full Kafka value, and digest in `kafka_quarantine`. The quarantine key makes a replay of the same invalid record idempotent. PostgreSQL enforces a unique observation identity and records differing payloads as conflicts. A historical delivery's UUID is saved with a newly inserted canonical row, so recovery can preserve the original insert count if it stops before the receipt is written.

ClickHouse uses `ReplacingMergeTree` with the canonical event identity as its sorting key and the projection timestamp as its replacement version. All verified analytical reads use `FINAL` so the results deduplicate immediately, including before background merges. The consumer projects the accepted canonical row even when a replay encounters a competing payload.

## Archive, restore, and verify

Each export is immutable and scoped to one measurement, one UTC date, and a half-open time window of at most one hour. The manifest records the interval, row and byte counts, schema version, and SHA-256 digest. Export is limited to 250,000 rows and 128 MiB per archive, with a 4 GiB default quota for the archive root. Restore verifies the checksum, schema, count, identities, and time bounds before opening the ClickHouse destination.

```bash
uv run --locked python -m probenet.streaming archive \
  --measurement 1001 --start 2026-11-01T12:00:00Z --stop 2026-11-01T13:00:00Z

uv run --locked python -m probenet.streaming restore \
  data/archives/measurement_id=1001/event_date=2026-11-01/120000000000-20261101T130000000000 \
  --table ping_rebuild

uv run --locked python -m probenet.streaming verify \
  --measurement 1001 --start 2026-11-01T12:00:00Z --stop 2026-11-01T13:00:00Z \
  --table ping_rebuild
```

The archive restores normalized facts to ClickHouse. The raw RIPE Atlas JSON and history of import attempts are kept in PostgreSQL. If the PostgreSQL reference has late arrivals in an already exported window, use a fresh archive root to create a revised snapshot and rerun parity.

To populate the serving projection from the reference archive, restore to `--table ping_events`. The opt-in endpoint `GET /measurements/1001/verified-hourly?start=2026-11-01T12:00:00Z&stop=2026-11-01T13:00:00Z` serves ClickHouse after matching hourly counts, RTT, and packet-loss measures against PostgreSQL. It returns HTTP 409 if the stores disagree. The existing hourly endpoint remains available during migration.

## Retention and disk checks

| Layer | Policy |
| --- | --- |
| Kafka | Up to 48 hours or 256 MiB per partition, with 16 MiB segments. Deletion runs periodically and acts on whole segments. The Kafka container has a 1 GiB memory cap and a 512 MiB JVM heap limit. |
| PostgreSQL | Retains unique canonical observations and provenance as the local reference. The consumer prunes quarantine and receipt rows older than seven days in batches. The status command alerts when the database reaches 4 GiB. |
| ClickHouse | Retains projected rows for 90 days from projection. Background merges apply TTL and remove old physical versions. The container has a 2 GiB memory cap. |
| Parquet | Defaults to a 4 GiB export budget. Status alerts at 80% of the budget. Review verified archives before moving or removing them to free quota. |

The status command alerts when free space drops below 2 GiB for the archive or ClickHouse, when lag reaches 10,000 records, or when a saved offset is outside the retained log. Check Docker volumes directly if Docker and the archive directory use different filesystems. This check exits with status 1 when any listed volume has less than 2 GiB free.

```bash
check_space() {
  docker compose --profile streaming exec -T "$1" df -Pk "$2" |
    awk -v service="$1" 'NR == 2 { print service, $4 " KiB free"; checked=1; low=($4 < 2097152) }
                         END { exit (!checked || low) }'
}
check_space kafka /var/lib/kafka/data &&
  check_space clickhouse /var/lib/clickhouse &&
  check_space db /var/lib/postgresql/data
```

Inspect topic bytes with Kafka’s log-directory command and live memory with Docker.

```bash
docker compose --profile streaming exec -T kafka /opt/kafka/bin/kafka-log-dirs.sh \
  --bootstrap-server localhost:29092 --describe --topic-list atlas.results.raw
docker stats --no-stream probenet-kafka-1 probenet-clickhouse-1 probenet-db-1
```

A process or broker restart can replay records that are still retained on the volume. A new group starts at the earliest retained offset. A consumer with a saved offset outside the log stops for reconciliation, including if the position becomes unavailable while it is already running. Reconcile the affected time window through RIPE Atlas REST and inspect the manifest before resetting the group. The WebSocket feed has no application-level historical replay guarantee. A REST retry can recover available source records, but source coverage can remain unknown. Single-replica Kafka and local disk provide at-least-once processing with idempotent logical results within those bounds. [Kafka offset reset behavior](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_INTRODUCTION.html)

## Handbook acceptance evidence

Verified locally on 2026-12-18 against the configured public RIPE Atlas measurements `1001`, `1004`, and `1005`.

| Handbook items | Observed result |
| --- | --- |
| M6.02–M6.05 · Broker, contract, and live producer | Broker health and topic retention checks passed. With the consumer stopped, Kafka accepted **2,280 live records**. At the 10-second collector checkpoint, 1,602 acknowledgements and zero PostgreSQL inserts had been reported. Against an unreachable local broker, the producer surfaced a timeout after **10.01 s**. |
| M6.06–M6.08 · Durable consumer, quarantine, and crash | Killed the consumer after persisting offsets **0–127** and before its offset commit. The group still had no committed offset. Reprocessing those 128 events advanced the group to offset 128 with unchanged PostgreSQL and ClickHouse logical counts. Injected one malformed message, observed one quarantine row, and drained lag to zero. |
| M6.09 · Historical envelope | Reimported 15 minutes of real REST data for measurement `1001` and probe `72`. All three manifest attempts succeeded with four durable duplicate receipts, zero new facts, and source completeness reported as unknown. |
| M6.10–M6.14 · Analytical parity and archive restore | Exported **2,126** observations for `1001`, 12:00–13:00 UTC on 2026-11-01, in **157,033 bytes**. Restored the archive twice into a separate table. The verified query returned 2,121 probes, 6,367 packets sent, 155 lost, **44.03 ms** average RTT, and **0.0243** packet loss in both stores. A modified archive failed checksum verification. The verified API returned HTTP 200 on the restored interval and HTTP 409 for a PostgreSQL observation outside the ClickHouse projection. |
| M6.15–M6.16 · Resources and limits | Kafka topic log used **1,776,793 bytes** for the bounded sample. PostgreSQL reported **17,905,331 bytes** for the database and ClickHouse reported **866,654 active-part bytes** including the rebuild table before the final replay. A post-replay Docker snapshot showed **333.8 MiB** for Kafka, **518.5 MiB** for ClickHouse, and **49.38 MiB** for PostgreSQL. No disk or lag alerts fired. |
| M6.17 · Retained replay after restart | Restarted the broker with the persistent volume and used a fresh group to replay all **2,285** retained records. Lag dropped from 2,285 to zero, PostgreSQL stayed at **5,702** facts, the serving ClickHouse table stayed at **4,406** logical rows, and quarantine stayed at one row. |

For the frozen reference hour, 20 warm local queries through each Python client gave PostgreSQL **2.12 ms p50 / 2.68 ms p95** and ClickHouse **5.90 ms p50 / 6.77 ms p95**. This sample measures the local query path on 2,126 observations. Both queries contribute to the opt-in API’s parity check.

The at-least-once boundary begins once Kafka acknowledges the event. If the worker stops after the sink writes but before the offset commit, the broker can send the same event again. Reusing the same observation key makes that replay safe for canonical counts.

A follow-up broker check resumed a test group from offset 1 and advanced it to offset 2. In a separate test topic, the consumer refused to resume at offset 1 after the start of the retained log advanced to 2. The regression suite also checks that a failed ClickHouse write leaves both the Kafka offset and the historical receipt uncommitted.

[Kafka Python client](https://docs.confluent.io/kafka-clients/python/current/index.html) · [ClickHouse deduplication with FINAL](https://clickhouse.com/resources/engineering/clickhouse-optimize-table-final)
