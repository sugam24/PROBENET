# ProbeNet technical design

ProbeNet ingests public RIPE Atlas ping results into one canonical PostgreSQL grain. The live and historical paths share normalization and observation identity. The two optional profiles add scheduled warehouse builds and retained streaming replay.

```mermaid
flowchart LR
    WS[RIPE Atlas public WebSocket] --> Collector[Python live collector]
    REST[RIPE Atlas public REST] --> Importer[Interval importer]
    Airflow[Optional batch profile: Airflow] --> Importer
    Collector --> PG[(PostgreSQL: raw, canonical facts, manifests)]
    Collector -. Optional streaming transport .-> Kafka[(Kafka: retained envelopes)]
    Importer --> PG
    Importer -. Optional streaming transport .-> Kafka
    Kafka --> Consumer[Validating consumer]
    Consumer --> PG
    Consumer --> CH[(ClickHouse projection)]
    PG --> Export[Bounded Parquet and manifest]
    Export --> CH
    Airflow --> DBT[dbt build and tests]
    PG --> DBT
    DBT --> Marts[(PostgreSQL reporting marts)]
    PG --> API[FastAPI]
    CH -. Verified hourly route .-> API
    API --> UI[Streamlit investigation and pipeline health]
```

## Contracts, state and failure boundaries

| Component | Design |
| --- | --- |
| Live collector | A bounded async queue feeds validation and normalization. Direct PostgreSQL is the default local transport. Kafka mode counts a publish only after broker acknowledgement. |
| Historical importer | UTC half-open five-minute chunks run within a bounded request. PostgreSQL manifests preserve outcomes per attempt. Airflow orchestrates 15-minute intervals, metadata refresh and a dbt build. Run a bounded manual interval for the demo. |
| Canonical fact | Grain is measurement ID, probe ID, and source event timestamp. PostgreSQL persists the raw record and normalized fact together. An identical replay preserves one logical fact; a different payload at the same identity is recorded as a conflict. |
| Kafka and ClickHouse | Producers share the versioned envelope. The consumer commits offsets after canonical PostgreSQL, ClickHouse and receipt/quarantine writes. ClickHouse deduplicates by observation identity on `FINAL` reads. The opt-in hourly API verifies parity for the requested scope. |
| Parquet | Exports are bounded by measurement, UTC hour, row count and bytes. The manifest records schema version, count and checksum. Pipeline health compares a checked archive with the current canonical rows. Restore rebuilds the ClickHouse projection. |
| Warehousing and serving | The dbt project builds dimensions, a tested fact and hourly, daily, probe-hourly and gap reporting models in PostgreSQL. FastAPI provides current PostgreSQL views and a verified ClickHouse route. Streamlit uses both the investigation and pipeline-health APIs. |

See the [warehouse lineage](m4_warehouse.md), [Airflow runbook](m5_airflow.md), [streaming contract and recovery](m6_streaming.md), [investigation rules and benchmark](m7_investigation.md), and [architecture decisions](architecture_decisions.md).

## RIPE Atlas use and interpretation

ProbeNet reads the public results of existing ping measurements **1001, 1004 and 1005** and attributes the data to RIPE NCC's RIPE Atlas. Use bounded REST requests and retain the existing retry and rate-limit handling. Consult the current RIPE NCC terms before redistributing data or using it commercially. Raw downloads, locally configured secrets and archives are excluded from the portfolio repository. [RIPE Atlas terms](https://www.ripe.net/about-us/legal/ripe-atlas-service-terms-and-conditions/) · [REST rate limits](https://atlas.ripe.net/docs/apis/rest-api-manual/core-concepts/rate-limiting/)

The public WebSocket is a live, buffered source. Slow consumers and disconnects can cause missing observations. REST reconciliation records what the source returned and preserves unknown completeness. Kafka replay begins at broker acknowledgement and covers retained offsets. It cannot recover a missing upstream event or volumes lost from the single broker. [RIPE Atlas Streaming API](https://atlas.ripe.net/docs/apis/streaming-api/) · [ProbeNet recovery evidence](m6_streaming.md)

Probe counts describe participating RIPE Atlas devices. Country grouping uses current metadata, including an explicit unknown bucket. The selected probes can share network paths and are not a representative sample of a country or ISP. The dashboard shows counts and eligibility beside the latency/loss evidence. The documented baseline is a candidate-signal heuristic. [Investigation design](m7_investigation.md)
