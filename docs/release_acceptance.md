# Release acceptance

Use this checklist on a clean workspace before publishing a release. Keep the commit SHA, test output, demo observations and any failed or deferred gates with the release evidence.

## Repeat the isolated setup

Choose unused ports and a new Compose project name for the checkout. Save the following in the new checkout's local `.env`, with a new PostgreSQL password.

```dotenv
COMPOSE_PROJECT_NAME=probenet-release-check
PROBENET_DB_PASSWORD=
PROBENET_DB_PORT=15434
PROBENET_KAFKA_PORT=19092
PROBENET_KAFKA_BOOTSTRAP=127.0.0.1:19092
PROBENET_CLICKHOUSE_PORT=18123
PROBENET_CLICKHOUSE_URL=http://127.0.0.1:18123
PROBENET_AIRFLOW_PORT=18088
PROBENET_AIRFLOW_AUTO_SCHEDULE=false
```

Repeat the [quick start](../README.md#quick-start) and confirm an empty PostgreSQL volume reaches Alembic head. Run FastAPI on an unused port and pass its URL explicitly to Streamlit. Run the two profiles independently before combining them. The API, collector and Alembic share the configured PostgreSQL port. Airflow connects to `db:5432` on its Compose network.

## Run the CI commands

Run the database scripts on the isolated database. Two legacy integration checks are standalone scripts, so pytest alone does not collect them.

```bash
uv sync --locked
uv run --locked ruff check src tests scripts orchestration migrations/env.py
uv run --locked pytest -q tests/unit

docker compose --profile batch --profile streaming config --quiet
uv run --locked alembic upgrade head
uv run --locked alembic current --check-heads
uv run --locked python tests/integration/check_ping_storage.py
uv run --locked python tests/integration/check_ping_conflicts.py
uv run --locked pytest -q tests/integration/check_interval_manifest.py tests/integration/check_backfill.py tests/integration/check_investigations.py
uv sync --locked --project warehouse --python 3.13
uv run --locked pytest -q tests/integration/check_warehouse.py
```

## Final sign-off checklist

- Verify a public observation in PostgreSQL, ClickHouse and the dashboard by measurement, probe and event time.
- Run one bounded historical interval through Airflow. Verify the manifest and warehouse build, then rerun that scope and compare logical counts.
- Force a consumer interruption before offset commit, then verify replay, canonical counts and lag. Record any unresolved source gaps.
- Export a completed hour to Parquet, restore into a dedicated ClickHouse table and validate its counts and metrics against PostgreSQL.
- Capture the investigation and pipeline-health views from the running product. Record the product and recovery walkthrough.
- Record Docker memory snapshots for the required profiles and distinguish them from peak or sustained usage.
- Check dependency locks, example configuration, ignored data and credentials, and the history scan scope. Review evidence for credentials before publication.
- Verify that `lint-and-test` and `warehouse` both pass on the **same GitHub release candidate SHA**. After review, create the release tag at that SHA and publish the evidence.

## Measured portfolio bullets

- Built a dual-path data platform using Kafka, Airflow, PostgreSQL, dbt, ClickHouse and Parquet to investigate public RIPE Atlas network measurements.
- Demonstrated replay-safe ingestion with **2,263 canonical live observations** in a bounded run, **zero final Kafka lag**, and **1.95 s p95** from source receipt to the PostgreSQL write timestamp.
- Verified analytics parity after repeatedly restoring **2,126 Parquet observations** into ClickHouse. Preserved canonical counts during consumer interruption and retained replay.

The figures are from the [M7 local benchmark](m7_investigation.md#measured-performance--m713m714). The run measured a development dataset and configuration.

## Publish after GitHub Actions passes

A commit saves a snapshot locally. A push uploads it to GitHub and triggers the workflow. A release tag gives the tested commit a version name.

Push the M8 commits, open the [Actions workflow runs](https://github.com/sugam24/PROBENET/actions), and verify that both jobs succeed on the SHA you intend to tag. On `main`, use `git log -1 --oneline` to confirm the local commit matches that run. Then publish the version label.

```bash
git tag -a v0.1.0 -m "ProbeNet v0.1.0"
git push origin v0.1.0
```

`git push origin v0.1.0` publishes the tag. It does not replace the earlier push of the commits. A GitHub Release page can use the same tag and link to the demo and acceptance evidence.

### Suggested commit split

Run from the repository root. The first commit contains the executable setup and CI changes. The second contains the portfolio material and measured evidence. Push both together to start one CI run on the release candidate.

```bash
git add .env.example .github/workflows/ci.yml compose.yaml migrations/env.py orchestration/Dockerfile pyproject.toml src/probenet/storage/database.py src/probenet/dashboard/app.py
git commit -m "build(m8): verify isolated setup and expand release CI"
git add README.md docs/architecture.md docs/architecture_decisions.md docs/demo.md docs/release_acceptance.md evidence/m8
git commit -m "docs(m8): publish architecture, demo, and release evidence"
git push -u origin main
```

## Clean-room evidence · 2026-12-19

The release candidate was tested in a source snapshot based on `c23456c` with the M8 edits applied. The environment used fresh application and warehouse virtual environments, a different Compose project, and empty PostgreSQL, Kafka, ClickHouse and Airflow volumes. Existing project volumes were separate.

| Handbook items | Observed result |
| --- | --- |
| M8.01–M8.03 | The architecture and ADRs describe the implemented live and historical paths and distinguish the optional profiles. The PostgreSQL-only quick-start ran independently. Public RIPE Atlas source constraints are documented. |
| M8.04–M8.06 | Nine migrations reached `80826f953ab1` on an empty PostgreSQL volume. The local equivalent of the updated workflow passed Ruff, 82 unit tests, six PostgreSQL integration tests, one dbt warehouse integration test and two standalone storage checks. The dependency locks were checked, and runtime image references use the same digests as the tested images. A targeted text and path scan of 212 historical Git blobs found no matches for the checked credential formats or the current local secret values. The scan has limited format coverage. |
| M8.07–M8.10 | The [recorded demo and screenshots](demo.md) use the isolated stack. The [benchmark write-up](m7_investigation.md#measured-performance--m713m714) records the dataset, methods, latency percentiles and limits. |
| M8.11–M8.12 | The README is the quick-start and portfolio entry point. The technical design, ADRs, and measured CV bullets are available from the release docs. |
| M8.13 | The local acceptance evidence is saved. The new hosted CI run and release tag are pending publication by the maintainer. |

- **Live trace and crash recovery.** Measurement `1001`, probe `1017931`, event `2026-12-19T15:13:07Z` was visible through the observations API. Kafka accepted 1,376 live events. The consumer exited after persisting 64 events and before committing its offset. The retry preserved 64 facts. Full replay left 1,376 canonical PostgreSQL facts, 1,376 deduplicated ClickHouse rows and zero lag.
- **Historical and warehouse path.** Airflow ran metadata refresh, the bounded historical import, and dbt build/test for measurement `1001` and probe `72`, from 12:00 to 12:15 UTC on 2026-11-01. Manifest attempts 18–20 inserted four observations. Attempts 21–23 matched the same four observations and inserted zero. The warehouse still contained four facts for the scope. Both executions reached Airflow success for the same logical interval. The clean Airflow image build used a local host-network build override after dependency downloads stalled on the default build network.
- **Parquet.** The dashboard screenshot shows an early four-row archive. The final export included both historical imports in the reference hour, totaling eight observations and 4,980 bytes. A separate ClickHouse rebuild matched PostgreSQL at eight observations, 24 packets sent, zero lost and 67.65 ms mean observation RTT. The earlier four-row archive remained an immutable snapshot.
- **Source gaps.** The intentional collector stop left an open suspected gap for each subscription. These gaps were recorded as unverified. The clean run verified a delivered sample and replay behavior within Kafka retention.
- **Resources.** The combined-profile Docker snapshot showed 35.42 MiB for PostgreSQL, 365.1 MiB for Kafka, 547.3 MiB for ClickHouse and 1,001 MiB for Airflow, approximately **1.90 GiB** across the four containers. This excludes host processes and does not measure peak or sustained usage.

[Machine-readable acceptance results](../evidence/m8/acceptance.json)
