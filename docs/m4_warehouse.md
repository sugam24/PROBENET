# ProbeNet analytics warehouse

The dbt project answers the [three M4 reporting questions](m4_reporting_questions.md) in the `analytics` schema of the local PostgreSQL database. The warehouse has a separate locked Python 3.13 environment under `warehouse/`. The ProbeNet application uses its existing Python 3.14 environment. Run these commands from the repository root after setting up the local `.env`.

```bash
docker compose --profile storage up -d --wait db
uv run --locked alembic upgrade head
uv sync --locked --project warehouse
uv run --locked --project warehouse --env-file .env dbt build --project-dir warehouse --profiles-dir warehouse
uv run --locked --project warehouse --env-file .env dbt docs generate --project-dir warehouse --profiles-dir warehouse
```

To check freshness, run the command below while the live collector is expected to be active. It measures the newest PostgreSQL insertion time among live raw results. The check warns after 15 minutes and fails after 60 minutes. Historical loads have their own provenance and are excluded from that check. Freshness measures recent writes across the source and per-measurement health is available through the application's monitoring API.

```bash
uv run --locked --project warehouse --env-file .env dbt source freshness --project-dir warehouse --profiles-dir warehouse
```

## Lineage and row definitions

```mermaid
flowchart LR
    Raw["PostgreSQL raw_results"] --> RawStage["stg_raw_results"]
    Pings["PostgreSQL fact_ping"] --> PingStage["stg_ping_observations"]
    RawStage --> Facts["fct_ping"]
    PingStage --> Facts
    Probe["PostgreSQL dim_probe"] --> ProbeStage["stg_probe_metadata"] --> ProbeDim["dim_probe_current"]
    Measurement["PostgreSQL dim_measurement"] --> MeasurementStage["stg_measurement_metadata"] --> MeasurementDim["dim_measurement_current"]
    PingStage --> ProbeDim
    PingStage --> MeasurementDim
    Gaps["PostgreSQL collection_gaps"] --> GapStage["stg_collection_gaps"]
    GapStage --> MeasurementDim
    GapStage --> GapReport["rpt_collection_gaps"]
    Facts --> Hourly["agg_ping_hourly"]
    Facts --> Daily["agg_ping_daily"]
    Facts --> ProbeHourly["agg_ping_probe_hourly"]
```

| Layer or model | One row represents | Key and source fields |
| --- | --- | --- |
| Bronze · `public.raw_results` | One stored source payload for a canonical result. | Raw ID. Stores `payload`, `payload_hash`, event, receipt and persistence times, and optional `backfill_attempt_id`. |
| Staging · `stg_raw_results` | One stored raw payload with validated shape and typed provenance. | `raw_result_id`. Checks the JSON shape and source identifiers against canonical columns. |
| Staging · `stg_ping_observations` | One typed, normalized operational ping. | `ping_id` and unique `raw_result_id`. Carries counts, nullable RTT and derived RTT status. |
| Silver · `fct_ping` | One canonical observation from one probe for one measurement at one event timestamp. | Business key `(measurement_id, probe_id, event_time)`. Joins typed observations to raw provenance through `raw_result_id`. |
| Silver · `dim_probe_current` | One catalogued or observed probe. | `probe_id`. Current country, IPv4 ASN and probe status, with a flag for known metadata. |
| Silver · `dim_measurement_current` | One catalogued, observed, or gap-associated measurement. | `measurement_id`. Current target, measurement type, interval and status. |
| Gold · `agg_ping_hourly` | One measurement during one observed UTC hour. | `(measurement_id, hour_utc)`. Counts, distinct probes, sent/received/lost totals, RTT and packet loss. |
| Gold · `agg_ping_daily` | One measurement during one observed UTC day. | `(measurement_id, day_utc)`. Computes distinct probes and rates from the whole day's facts. |
| Gold · `agg_ping_probe_hourly` | One probe and measurement during one observed UTC hour. | `(measurement_id, probe_id, hour_utc)`. Enables comparisons among participating probes. |
| Gold · `rpt_collection_gaps` | One suspected collection gap. | `gap_id`. Exposes bounds, reason, reconciliation status, recovered observations, and source uncertainty. |

An observed identity receives a dimension row even when the metadata catalog has no entry. Descriptive fields then stay null and `metadata_known` is false. Each dimension has one row per natural key, so joining it to observations preserves the fact grain. These are current-state dimensions. The metadata job overwrites older attributes, and the current data provides no reliable event-time history for ASN, country, or target changes. SCD Type 2 remains deferred until dated metadata is available and a report needs historical attribution.

## Metric and rebuild behavior

Canonical facts reuse the operational deduplication and normalization shared by the live collector and historical importer. The staging layer exposes `no_reply`, `missing_rtt`, and `no_packets_sent` alongside measured RTT. Quality tests reject invalid persisted payloads and check that raw and normalized packet counts agree. The ingestion code rejects malformed input before canonical storage, so those rejected records are outside this warehouse. Rows for wholly unobserved hours are absent from the aggregates. Collection gaps and environmental uncertainty are reported separately.

The aggregates count all canonical results as observations. They average available observation-level RTTs, round displayed RTTs to two decimal places, and compute packet-weighted loss as total lost divided by total sent, rounded to four decimal places. Zero sent packets leave loss null. The daily mart counts distinct probes from the facts for that day. UTC timestamps determine bucket membership and ingestion timestamps track when data arrived.

A normal dbt build replaces the fact snapshot and rebuilds all three aggregate tables. This deliberately trades a full scan for a simple, replay-safe rebuild at the current data volume. An old event recovered today updates its original UTC hour, day, and probe-hour on the next build. The aggregate tests use the same fact snapshot as the tables. The PostgreSQL profile uses one dbt worker to serialize view replacements and dependent queries. Run one dbt build at a time per target schema. Gap and dimension views expose their current source state.

## Example report queries

```sql
-- Find high-loss hours for the same measurement.
select hour_utc, observation_count, unique_probes, average_rtt_ms, packet_loss_ratio
from analytics.agg_ping_hourly
where measurement_id = 1001
order by packet_loss_ratio desc nulls last, hour_utc desc
limit 10;

-- Identify which probes contributed to a selected hour.
select probe_id, observation_count, total_packets_sent, total_packets_lost, packet_loss_ratio
from analytics.agg_ping_probe_hourly
where measurement_id = 1001 and hour_utc = timestamp '2026-11-01 12:00:00'
order by total_packets_lost desc, probe_id;

-- Check which suspected collection gaps overlap the hour.
select gap_id, start_utc, stop_utc, reconciliation_status, recovered_observations
from analytics.rpt_collection_gaps
where measurement_id = 1001
  and start_utc < timestamptz '2026-11-01 13:00:00+00'
  and (stop_utc is null or stop_utc > timestamptz '2026-11-01 12:00:00+00');
```

These reports can also support cohort analysis, independent SQL spot checks, and recovery audits. The same facts and metric definitions are reusable outside the dashboard.

## Verification

The [warehouse integration check](../tests/integration/check_warehouse.py) creates isolated schemas, applies the real migrations, and exercises a build, late historical insert, idempotent replay, freshness failure, and deliberate corruption of an aggregate and raw packet counts. It compares the hourly mart with the preexisting [reference SQL](../sql/analytics/hourly_ping_metrics.sql) and checks daily and probe-level results independently. The check is also configured as a PostgreSQL job in GitHub Actions.

The local PostgreSQL verification on 2026-12-16 built 12 models and passed 40 dbt data tests. dbt generated the model catalog. The unit and PostgreSQL regression suite passed 64 tests, including the warehouse integration check.

```bash
uv run --locked pytest -q tests/integration/check_warehouse.py
```
