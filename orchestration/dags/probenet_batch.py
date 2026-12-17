"""Scheduled historical RIPE Atlas imports and warehouse validation."""

import json
import logging
import os
import subprocess
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

ROOT = Path(__file__).resolve().parents[2]
APP_PYTHON = ROOT / ".venv" / "bin" / "python"
DBT = ROOT / "warehouse" / ".venv" / "bin" / "dbt"
LOGGER = logging.getLogger(__name__)


def run_batch(executable: Path, *args: str, read_json: bool = False) -> dict | None:
    command = [str(executable), *args]
    if not read_json:
        subprocess.run(command, cwd=ROOT, check=True)
        return None

    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
    if result.stdout:
        LOGGER.info("%s", result.stdout.strip())
    if result.stderr:
        LOGGER.warning("%s", result.stderr.strip())
    result.check_returncode()
    return json.loads(result.stdout)


def resolve_interval(context):
    params = context["params"]
    start, stop = params["window_start"], params["window_end"]
    if start is None and stop is None:
        start, stop = (
            context.get("data_interval_start"),
            context.get("data_interval_end"),
        )
        if start is None or stop is None:
            raise ValueError(
                "Use a logical data interval or provide both explicit manual bounds."
            )
    else:
        if context["dag_run"].run_type != "manual" or start is None or stop is None:
            raise ValueError("Both explicit bounds are reserved for manual runs.")
        start, stop = pendulum.parse(start), pendulum.parse(stop)
    if stop <= start or stop - start > timedelta(minutes=15):
        raise ValueError(
            "Each run requires a positive interval of no more than 15 minutes."
        )
    return pendulum.instance(start).in_timezone("UTC"), pendulum.instance(
        stop
    ).in_timezone("UTC")


def resolve_probes(context):
    probes = context["params"]["probe_ids"]
    configured = os.environ.get("PROBENET_AIRFLOW_SCHEDULED_PROBES", "")
    if context["dag_run"].run_type == "scheduled" and configured.strip():
        probes = sorted({int(probe.strip()) for probe in configured.split(",")})
        if len(probes) > 100 or any(not 1 <= probe <= 2**31 - 1 for probe in probes):
            raise ValueError(
                "Scheduled probes must be a list of up to 100 positive probe IDs."
            )
    return probes


with DAG(
    dag_id="probenet_batch",
    description="Refresh RIPE Atlas metadata, import an interval, and build and test the warehouse.",
    schedule=CronDataIntervalTimetable("*/15 * * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=20),
        "execution_timeout": timedelta(minutes=20),
    },
    params={
        "measurement_ids": Param(
            None,
            type=["array", "null"],
            minItems=1,
            maxItems=3,
            uniqueItems=True,
            items={"type": "integer", "minimum": 1, "maximum": 2**31 - 1},
        ),
        "probe_ids": Param(
            [],
            type="array",
            maxItems=100,
            uniqueItems=True,
            items={"type": "integer", "minimum": 1, "maximum": 2**31 - 1},
        ),
        "window_start": Param(None, type=["string", "null"], format="date-time"),
        "window_end": Param(None, type=["string", "null"], format="date-time"),
        "rerun": Param(False, type="boolean"),
    },
    tags=["probenet", "ripe-atlas", "dbt"],
) as dag:

    @task
    def refresh_metadata() -> None:
        run_batch(APP_PYTHON, "-m", "probenet.storage.load_metadata")

    @task(
        retries=2, retry_exponential_backoff=True, max_retry_delay=timedelta(minutes=2)
    )
    def import_interval() -> None:
        context = get_current_context()
        start, stop = resolve_interval(context)
        params = context["params"]
        measurements = params["measurement_ids"]
        if measurements is None:
            config = json.loads((ROOT / "config" / "measurements.json").read_text())
            measurements = config["measurement_ids"]

        probe_flags = [
            argument
            for probe in resolve_probes(context)
            for argument in ("--probe-id", str(probe))
        ]
        replay_flags = ["--rerun"] if params["rerun"] else []
        for measurement in measurements:
            report = run_batch(
                APP_PYTHON,
                "-m",
                "probenet.backfill",
                "run",
                "--measurement",
                str(measurement),
                "--start",
                start.to_iso8601_string(),
                "--stop",
                stop.to_iso8601_string(),
                *probe_flags,
                *replay_flags,
                read_json=True,
            )
            if report is None or report.get("checkpoint_reached") is not True:
                raise RuntimeError(f"Measurement {measurement} has unfinished chunks.")

    @task
    def build_and_test_warehouse() -> None:
        run_batch(
            DBT,
            "build",
            "--project-dir",
            str(ROOT / "warehouse"),
            "--profiles-dir",
            str(ROOT / "warehouse"),
        )

    refresh_metadata() >> import_interval() >> build_and_test_warehouse()
