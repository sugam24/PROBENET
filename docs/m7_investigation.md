# M7 · Investigation, pipeline health, and recovery

## Investigate observations

Run PostgreSQL, the API, and Streamlit as described in the [README](../README.md#getting-started-and-running-probenet). Apply a measurement, UTC date range and optional probe ID. Enable **Show geography, probe details and incident evidence**. With no explicit date filter, these three views use the 24 hours ending at the boundary after the latest matching observation. The dashboard’s selectable dates include both calendar days. The API uses an inclusive start and an exclusive stop.

| View | Source and interpretation |
| --- | --- |
| Geography | Canonical pings join the current probe dimension on its unique probe ID. Missing country metadata remains visible under **Unknown**. Observation and distinct-probe counts describe participation for this measurement. Country labels reflect current metadata. The selected probes are a sample and do not establish country or ISP performance. |
| Probe details | Each row represents a participating probe. Median RTT is the median of stored per-observation means for observations with a reply. The table includes the valid RTT sample count and the packets sent and lost. Loss is lost packets divided by sent packets. Gaps count adjacent observation times more than twice the configured measurement interval apart. There is no estimate for interval boundaries, a silent probe, or a measurement without a configured interval. Up to 100 probes display in descending sample count. |
| Incident evidence | One cohort per UTC hour for the chosen measurement. The table gives observed, eligible, and flagged probe counts for each signal. Expand a suspect hour to see the probe IDs and both current and baseline measurements. Up to 20 flagged probe records display per hour. |

The incident baseline covers the 28 days immediately before the selected window for the **same measurement ID and probe ID**, which keeps different targets and measurement configurations from being combined by the query. For a complete-hour comparison, use UTC-aligned bounds. Rules operate on stored observations within the requested window.

| Signal | Required sample | Rule |
| --- | --- | --- |
| RTT | At least 10 valid baseline observations and three valid observations in the current hour | Current median reaches both twice the baseline median and a 20 ms increase |
| Packet loss | At least 30 baseline packets and nine packets sent in the current hour | Current packet-weighted loss exceeds or equals baseline loss plus 10 percentage points |

A second flagged probe can corroborate a signal for that measurement in that hour. Distinct probe IDs can share an ASN, path, or physical network. A signal remains a candidate for investigation. Probe metadata and participation change, and the baseline does not compensate for seasonality or undocumented source-configuration changes.

DNS and traceroute views were deferred under the optional M7.07 gate. The configured live measurements, canonical fact and current archive contain ping data. The repository has no validated DNS or traceroute cohort or normalized fact from which to measure coverage.

## Check pipeline health

Choose **Pipeline health** in Streamlit. The API endpoint `/pipeline-health` also works directly. It reports PostgreSQL, ClickHouse, Kafka, and archive status independently. Kafka lag is the number of pending offsets in the configured group and topic. A missing broker is shown as unavailable. An offset outside the retained log is flagged for reconciliation. A group with no saved offset also warns when earlier records have expired, even if there is no retained backlog.

The ingestion table reports canonical inserts over the most recent hour and separates live and historical sources using the historical manifest provenance on the canonical row. Receipt age describes the most recent receipt among those inserts. Delay percentiles measure receipt-to-PostgreSQL-write time. Negative delays are counted separately as clock-skew samples. Duplicate replays are represented in historical attempt counts and do not inflate canonical throughput. Application and consumer logs record database and storage exceptions.

Select a measurement and a completed UTC hour to inspect Parquet coverage. The check verifies the manifest’s window, checksum, schema and count. It compares the row count and projected values, including event identities and payload hashes, with current PostgreSQL facts for that exact hour. An intact archive whose rows match covers that canonical snapshot. It provides no evidence about RIPE Atlas observations that ProbeNet never received. Late arrivals can turn a previously matching archive into a mismatch.

## Recovery runbooks

### 1. Collector disconnect or source gap

1. Inspect collector logs for `connection_error` or `reconnecting`, and inspect **Suspected collection gaps** in the dashboard.
2. Restart the collector if it stopped, or wait for normal reconnect. Verify that RIPE Atlas acknowledges the subscriptions and that the closed gap has the expected measurement and UTC bounds.
3. Run `uv run --locked python -m probenet.backfill reconcile --gap GAP_ID`. Inspect the manifest and the gap report. An empty response leaves the gap unresolved. A checked response records the observations that were returned and still has unknown source completeness. [M3 recovery evidence](m3_acceptance.md)

### 2. PostgreSQL unavailable

1. Check `docker compose --profile streaming ps db`, PostgreSQL logs and the local database connection settings. Compare the dashboard PostgreSQL status with Kafka lag.
2. Restore PostgreSQL access, run `uv run --locked alembic current`, and restart the consumer with its existing group. Preserve its offsets while the fault is diagnosed. Inspect `kafka_batch_committed` and verify that pending offsets drain.
3. Compare canonical and verified hourly counts over the affected interval. Resume a failed historical import through its manifest. If a collector stopped before a broker acknowledgement, inspect the suspected source gap.

### 3. Kafka lag or ClickHouse projection failure

1. Run `uv run --locked python -m probenet.streaming status --fail-on-alert`. Inspect the affected partition and the ClickHouse logs and free space.
2. Restore the failed service and restart the consumer with the original group. A ClickHouse write failure leaves historical receipts and offsets uncommitted, so replay can finish the projection using the canonical observation key.
3. If the saved offset has expired, reconcile the missing time window before changing the group offset. If the serving projection needs rebuilding, restore a verified Parquet interval into a dedicated table, compare it with PostgreSQL, and then restore it into the serving table. [M6 replay and restore runbook](m6_streaming.md)

## Repeatable verification

```bash
uv run --locked alembic upgrade head
uv run --locked pytest -q tests/unit tests/integration/check_*.py
uv run --locked ruff check src tests scripts
```

The frozen PostgreSQL test uses known hourly and daily counts, two flagged probes, a third probe without enough baseline history, and an unknown country bucket. It verifies that duplicate replay preserves counts and that a late observation updates both aggregates and makes the earlier archive count stale. The dbt warehouse check independently exercises its hourly and daily materializations. Malformed JSON and a version-2 Kafka envelope are tested as separate quarantine cases.

To reproduce the benchmark, run the live collector and consumer from the [M6 runbook](m6_streaming.md), capture the UTC start and drained stop timestamps, then run the following against the fixed archive. The benchmark writes to the explicitly named ClickHouse benchmark table and can reuse it on subsequent runs.

```bash
uv run --locked python scripts/benchmark_m7.py \
  data/archives/measurement_id=1001/event_date=2026-11-01/120000000000-20261101T130000000000 \
  --rebuild-table m7_bench_reference --live-start "$LIVE_START" --live-stop "$LIVE_STOP"
docker stats --no-stream probenet-kafka-1 probenet-clickhouse-1 probenet-db-1
```

The benchmark reports throughput over the bounded live interval and p50/p95 persistence delay for valid clock samples. Archive p50/p95 measure whole-archive restore duration after one warm-up. Query p50/p95 use 20 warm calls through each store’s Python client, with parity checked before and after replay. Numbers characterize this local dataset and setup. A single broker, finite retention, a public best-effort source and a small probe cohort place limits on delivery and inference.

## Local acceptance evidence · 2026-12-19

| Handbook items | Verified observation |
| --- | --- |
| M7.01–M7.03 | The real API and Streamlit rendered the filtered observation views, geography and probe detail. The frozen integration data preserved all nine facts across the geography join, including three observations from a probe without country metadata. |
| M7.04–M7.07 | The frozen hour had three participating probes. Two met the baseline threshold and were flagged for RTT. The third appeared in the observed count and was excluded from the eligible count. DNS and traceroute were deferred for lack of validated source coverage. |
| M7.08–M7.10 | The dashboard rendered independent PostgreSQL, Kafka, ClickHouse, and archive results. The reference archive matched all 2,126 PostgreSQL rows. A same-count archive with a changed projected value was flagged as different. An isolated Kafka topic held malformed JSON and a valid-shaped envelope with an unsupported schema version. Both produced durable quarantine entries. |
| M7.11–M7.12 | The WebSocket reconnect test exercised a dropped connection and re-subscription. The PostgreSQL gap integration confirmed that an empty source window stays unresolved. In real REST drill 59 for measurement 1001, 2026-11-01 12:00:20–12:00:35 UTC, RIPE Atlas returned 925 already stored observations with zero conflicts and rejections. The report marked the window `source_checked` and recorded source completeness as `unknown`. In the live-broker fault drill, the consumer used an unreachable PostgreSQL endpoint and stopped with both messages pending and no offset committed. Restoring the correct connection drained the topic. A fresh-group replay preserved the two quarantine rows and added no observations. |
| M7.15 | The frozen test replayed its nine events without changing hourly or daily totals. A late event raised both totals to ten observations and 30 packets, and the nine-row archive was flagged as stale. The dbt warehouse regression also verified late backfill and replay. |
| M7.16–M7.17 | The three recovery procedures above specify the signals, the recovery steps and where the guarantees end. |

### Measured performance · M7.13–M7.14

- **Live stream:** 2,263 distinct observations from measurements 1001, 1004 and 1005 were acknowledged and drained at zero lag. The 25-second observation window, including startup and drain, averaged **90.52 canonical inserts/s**. Collector-side acknowledgement processing averaged **165.22 pings/s** over its reported 13.70-second uptime. Receipt-to-PostgreSQL-write delay was **1.58 s p50** and **1.95 s p95** over 2,263 samples.
- **Parquet restore:** Eight measured restores of measurement 1001, 12:00–13:00 UTC on 2026-11-01. The **2,126-observation** archive used **157,033 bytes**. Restores averaged **15,780 projected rows/s** with **133.23 ms p50** and **143.71 ms p95** per restore. Deduplicated results matched PostgreSQL before and after the restores.
- **Query comparison:** For the same measurement and hour, PostgreSQL took **2.28 ms p50 / 3.06 ms p95** and ClickHouse took **4.74 ms p50 / 7.40 ms p95** across 20 warm queries each. The ClickHouse rebuild table had **209,200 active-part bytes** at measurement time.
- **Resource snapshot:** Kafka used **602.7 MiB**, ClickHouse **570 MiB** and PostgreSQL **74.9 MiB** after the run. These are point-in-time Docker measurements, with no sustained-load or peak-memory claim.
