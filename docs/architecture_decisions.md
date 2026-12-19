# Architecture decisions

## ADR 1 · Keep PostgreSQL as the canonical store

**Accepted.** Observation identity, raw lineage, conflict audit, import claims and gap state need transactional consistency. PostgreSQL gives the collector and batch path one write contract and provides a queryable reference for delivery and aggregate checks. The storage-only profile keeps the smallest setup usable. The transactional source remains part of the deployment when Kafka and ClickHouse are enabled.

## ADR 2 · Add Kafka for bounded replay

**Accepted.** The live collector and sink fail independently. Kafka buffers broker-acknowledged observations so the sink can restart and resume within the retention window. The local broker has one replica and finite retention. The consumer commits after durable writes, so duplicates can arrive during recovery. Canonical uniqueness and conflict tracking keep logical counts stable.

## ADR 3 · Use dbt for warehouse transformations

**Accepted.** Checked SQL models make grains, dimensions and reporting definitions reviewable. dbt builds reproducible reporting tables and runs tests against canonical inputs, including independent hourly reconciliation. Warehouse changes are tested on PostgreSQL in CI. A serialized build avoids concurrent mutation of the same reporting schema.

## ADR 4 · Use Airflow for scheduled interval orchestration

**Accepted.** Airflow provides interval context, retries and observable task dependencies across metadata refresh, historical import and warehouse validation. The PostgreSQL manifest owns backfill progress, so retries recover at the interval level. Keep Airflow in the optional batch profile because running it increases resource use and operational setup.

## ADR 5 · Use ClickHouse and Parquet for analytical serving and rebuilds

**Accepted.** ClickHouse gives the project a separate analytical projection and a place to test time-range queries, deduplication and parity. PostgreSQL remains the reference. The small measured reference workload favored PostgreSQL, so the opt-in route requires parity before serving ClickHouse results. A bounded, checksummed Parquet projection makes rebuilds independently repeatable. It carries normalized facts and provenance references while raw JSON and the attempt history remain in PostgreSQL. [Reference benchmark](m7_investigation.md#measured-performance--m713m714)
