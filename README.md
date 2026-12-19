# ProbeNet

**An end-to-end data engineering platform for investigating latency, packet loss, and collection gaps in public RIPE Atlas measurements.**

ProbeNet combines live ingestion, resumable historical imports, a tested warehouse, and a web dashboard. It lets a reviewer trace an observation from RIPE Atlas to a canonical fact, then see what happens when the consumer stops and replays its input.

- **Investigate** one measurement, UTC window, or probe. Inspect participating probes, RTT, packet loss, and incident evidence with explicit denominators.
- **Recover** historical intervals through durable manifests. Replay Kafka records within broker retention or rebuild the ClickHouse projection from bounded Parquet archives.
- **Verify** warehouse quality with dbt and compare the opt-in ClickHouse hourly API against PostgreSQL.

**Release candidate:** clean-room verification completed locally. Hosted CI and the version tag are the publication gates.

**[Chapter-by-chapter build history (M0–M8)](docs/development-roadmap.md#roadmap)**

[Technical design](docs/architecture.md) · [Architecture decisions](docs/architecture_decisions.md) · [Recovery runbooks](docs/m7_investigation.md#recovery-runbooks) · [Release evidence](docs/release_acceptance.md) · [Demo](docs/demo.md)

## Quick start

Use Python 3.14, uv, Docker with Compose, and network access to RIPE Atlas. Run from the repository root.

```bash
uv sync --locked
test -e .env || cp .env.example .env
```

Set `PROBENET_DB_PASSWORD` in the local `.env`. Compose initializes the database password on the first run against an empty volume. Keep `.env` private.

```bash
docker compose --profile storage up -d --wait db
uv run --locked alembic upgrade head
uv run --locked python -m probenet.storage.load_metadata
```

Run each command in a separate terminal at the repository root.

| Terminal | Command |
| --- | --- |
| API | `uv run --locked uvicorn probenet.api.main:app --host 127.0.0.1 --port 8000` |
| Dashboard | `uv run --locked streamlit run src/probenet/dashboard/app.py --server.address 127.0.0.1 --server.port 8501` |
| Live collector | `uv run --locked python -m probenet.collectors.subscriber` |

Open [Streamlit](http://127.0.0.1:8501) or the [API documentation](http://127.0.0.1:8000/docs). Select a measurement and enable the investigation views once observations arrive. Refresh manually to see fresh results.

### Optional profiles

| Profile | Services | Guide |
| --- | --- | --- |
| `storage` | PostgreSQL | Quick start above |
| `streaming` | PostgreSQL, Kafka, ClickHouse | [Streaming runbook](docs/m6_streaming.md) |
| `batch` | PostgreSQL, Airflow | [Batch and dbt runbook](docs/m5_airflow.md) |

The profiles share PostgreSQL by default. For an isolated run, use a distinct Compose project name and alternate loopback ports as described in [release acceptance](docs/release_acceptance.md#repeat-the-isolated-setup). Keep local volumes if you need their data.

## Verification

```bash
uv run --locked ruff check src tests scripts orchestration migrations/env.py
uv run --locked pytest -q tests/unit
```

See the [CI workflow](.github/workflows/ci.yml) for PostgreSQL migrations, historical and investigation integration tests, and dbt data-quality checks. See the [benchmark evidence](docs/m7_investigation.md#measured-performance--m713m714) for the exact dataset, methodology, resource measurements, and limits. A bounded live run recorded 2,263 canonical observations and drained Kafka to zero lag. The 2,126-row Parquet reference hour matched PostgreSQL after replay.

## Repository guide

| Area | Where to look |
| --- | --- |
| Live collection and interval imports | [Collectors](src/probenet/collectors) · [Backfill](src/probenet/backfill) |
| Canonical storage and migrations | [Storage](src/probenet/storage) · [Alembic](migrations/versions) |
| Replay and analytics | [Streaming](src/probenet/streaming) · [dbt warehouse](warehouse) |
| Scheduling and product | [Airflow DAG](orchestration/dags/probenet_batch.py) · [API](src/probenet/api) · [Dashboard](src/probenet/dashboard) |
| Evidence and scope | [M2 acceptance](docs/m2_acceptance.md) · [M3 recovery](docs/m3_acceptance.md) · [M7 investigation](docs/m7_investigation.md) · [Build handbook](docs/ProbeNet_Master_Build_Handbook_v1.1.docx) |

ProbeNet uses existing public RIPE Atlas measurements. Results describe the participating probes and source coverage remains unknown for reconciled gaps. The local Kafka profile demonstrates retained replay on one broker. [Source and delivery constraints](docs/architecture.md#ripe-atlas-use-and-interpretation)
