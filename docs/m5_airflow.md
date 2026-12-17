# M5 batch orchestration with Airflow

Apache Airflow 3.2.2 runs the local `probenet_batch` DAG. The Compose `batch` profile gives Airflow a 2 GiB memory limit, 1.5 CPUs, and one task slot. Airflow stores its scheduler state and task logs in its own local volume. ProbeNet observations, import checkpoints, and dbt tables stay in PostgreSQL.

## Start the local service

From the repository root, set up the private `.env` as described in the [README](../README.md#getting-started-and-running-probenet). Start PostgreSQL and apply its migrations before starting Airflow.

```bash
docker compose --profile storage up -d --wait db
uv run --locked alembic upgrade head
docker compose --profile batch up -d --build airflow
```

Open [Airflow on localhost](http://127.0.0.1:8088) and sign in as `admin` with the generated local password. You can read that password from your terminal.

```bash
docker compose --profile batch exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

The DAG is paused on first startup. Unpause it to enable the 15-minute UTC schedule. Scheduled runs use the latest closed interval. Use an explicit Airflow backfill for older intervals. You can rehearse manual runs and backfills with the same scheduler while disabling automatic scheduling.

```bash
PROBENET_AIRFLOW_AUTO_SCHEDULE=false docker compose --profile batch up -d airflow
docker compose --profile batch exec airflow airflow dags unpause probenet_batch
```

Restart the Airflow service through Compose with automatic scheduling enabled when you want scheduled runs again. Pause the DAG first if you want time to review queued work. To stop the local Airflow service while keeping its records, run `docker compose --profile batch stop airflow`.

For a sampled scheduled run, set `PROBENET_AIRFLOW_SCHEDULED_PROBES` to a comma-separated list of probe IDs when starting the container. An empty value uses all available probes. Manual runs and explicit backfills use their own `probe_ids` parameter.

```bash
PROBENET_AIRFLOW_SCHEDULED_PROBES=72,92,242 docker compose --profile batch up -d airflow
```

## DAG and interval semantics

```mermaid
flowchart LR
    Refresh["refresh_metadata"] --> Import["import_interval"]
    Import --> Build["build_and_test_warehouse"]
```

| Task | Responsibility |
| --- | --- |
| `refresh_metadata` | Upsert the configured RIPE Atlas measurement and probe catalog through the existing CLI. |
| `import_interval` | Pass Airflow's UTC interval bounds to the M3 importer. Check each measurement's manifest and fail the task if its checkpoint remains unfinished. |
| `build_and_test_warehouse` | Run `dbt build` after every selected measurement has reached its checkpoint. A failed dbt model or data test fails the task. |

Scheduled runs and native Airflow backfills take their bounds from the DAG's data interval. The logical date is the start of the interval. The run can execute much later and still read the same historical window. Manual triggers can instead supply both `window_start` and `window_end` for a window of up to 15 minutes. The CLI uses half-open bounds. [Airflow DAG runs](https://airflow.apache.org/docs/apache-airflow/3.2.2/core-concepts/dag-run.html)

The default measurement IDs come from `config/measurements.json`. A backfill can override `measurement_ids` and optionally pass a `probe_ids` filter. A normal retry reuses completed chunks. An explicit `rerun` re-fetches the exact interval so replay can be audited against canonical counts. An import task gets two retries after the first attempt. Metadata and warehouse tasks each get one retry. An exhausted import prevents the downstream warehouse task from running. Source completeness stays unknown after a successfully processed REST response. [Historical import semantics](m3_acceptance.md)

## Reproduce the historical backfill and replay

Start in rehearsal mode as shown above. The two commands select the same logical interval for measurement 1001 and probe 72. Wait for the first backfill to finish in Airflow before submitting the replay.

```bash
docker compose --profile batch exec airflow airflow backfill create \
  --dag-id probenet_batch \
  --from-date 2026-11-01T12:00:00Z --to-date 2026-11-01T12:00:00Z \
  --reprocess-behavior completed --max-active-runs 1 \
  --dag-run-conf '{"measurement_ids":[1001],"probe_ids":[72]}'

docker compose --profile batch exec airflow airflow backfill create \
  --dag-id probenet_batch \
  --from-date 2026-11-01T12:00:00Z --to-date 2026-11-01T12:00:00Z \
  --reprocess-behavior completed --max-active-runs 1 \
  --dag-run-conf '{"measurement_ids":[1001],"probe_ids":[72],"rerun":true}'
```

Inspect the graph and run history from Airflow. The ProbeNet status command shows the underlying import attempts and counts.

```bash
docker compose --profile batch exec airflow airflow dags show probenet_batch
docker compose --profile batch exec airflow airflow dags list-runs probenet_batch
uv run --locked python -m probenet.backfill status --measurement 1001
docker stats --no-stream probenet-airflow-1
```

For the retry drill, submit a separate interval with a nonexistent measurement ID to provoke a source error. Check the import task's attempts, the failed manifest rows, and the downstream task state in Airflow.

```bash
docker compose --profile batch exec airflow airflow backfill create \
  --dag-id probenet_batch \
  --from-date 2026-11-01T12:15:00Z --to-date 2026-11-01T12:15:00Z \
  --reprocess-behavior completed --max-active-runs 1 \
  --dag-run-conf '{"measurement_ids":[2147483647],"probe_ids":[72]}'
uv run --locked python -m probenet.backfill status --measurement 2147483647
```

## Local acceptance on 2026-12-17

| Check | Observed result |
| --- | --- |
| Resource use | On a host reporting 14,652 MiB of RAM, Docker reported 935.8 MiB after the first backfill and a highest sampled value of 1.036 GiB during replay. The container limit was 2 GiB. |
| Historical backfill 1 | Airflow used 12:00–12:15 UTC on 2026-11-01. All three tasks succeeded. Manifest attempts 91–93 inserted three observations and matched one existing observation for probe 72. |
| Historical replay 2 | Airflow processed the same logical interval. Manifest attempts 94–96 matched four existing observations and inserted zero. The probe retained four canonical observations, and the measurement's hourly aggregate remained at 2,126 observations, 6,367 sent packets, 155 lost packets, 44.03 ms mean observation RTT, and 0.0243 packet-weighted loss. |
| Failure drill 3 | RIPE Atlas returned HTTP 404 for the invalid measurement. Airflow ran the import three times, recorded three failed manifest entries, and marked the warehouse task `upstream_failed`. |
| Regression suite | All 64 unit and PostgreSQL integration tests passed, including warehouse reconciliation and historical replay checks. |

## Handbook audit

- **M5.03–M5.06 scheduled run.** Airflow scheduled the 08:45–09:00 UTC interval on 2026-12-17 and executed it after 09:00. With probes 72, 92, and 242, all three tasks passed. PostgreSQL recorded three completed chunks per measurement and 29 new canonical observations across measurements 1001, 1004, and 1005. The highest sampled Airflow memory use during this run was 1.005 GiB.
- **M5.06 quality gate.** Manual Airflow run `m5_audit_quality_26116143bc32` reused the three completed import chunks for probe 72. The dbt build read from an isolated PostgreSQL source schema containing one intentionally malformed raw ping. `accepted_values_stg_raw_results_payload_status__valid_ping` failed on both warehouse task attempts and Airflow marked the run failed. The audit cleaned up the isolated source and target schemas.
