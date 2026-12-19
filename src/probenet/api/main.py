
"""ProbeNet REST API for network measurement observability."""

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.exc import OperationalError, SQLAlchemyError

from probenet.storage.collection_gaps import GAP_FIELDS
from probenet.storage.database import get_engine

logger = logging.getLogger(__name__)


# ---------------------------------------------------------
# Response models
# ---------------------------------------------------------


class HealthResponse(BaseModel):
    status: str


class MeasurementResponse(BaseModel):
    measurement_id: int
    target: str | None
    measurement_type: str | None
    interval_seconds: int | None
    status: str | None
    is_public: bool | None


class HourlyMetricsResponse(BaseModel):
    measurement_id: int
    hour_utc: datetime
    observation_count: int
    observations_with_rtt: int
    unique_probes: int
    total_packets_sent: int
    total_packets_received: int
    total_packets_lost: int
    average_rtt_ms: float | None
    packet_loss_ratio: float | None


class PingResponse(BaseModel):
    measurement_id: int
    probe_id: int
    event_time: datetime
    received_at: datetime
    packets_sent: int
    packets_received: int
    loss_ratio: float | None
    average_rtt_ms: float | None
    min_rtt_ms: float | None
    max_rtt_ms: float | None


class CollectionGapResponse(BaseModel):
    id: int
    measurement_id: int
    start_utc: datetime
    stop_utc: datetime | None
    reason: str
    status: str
    checked_at: datetime | None
    report: dict | None


# ---------------------------------------------------------
# Database lifecycle
# ---------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Create and dispose the SQLAlchemy engine."""
    engine = get_engine()
    app.state.engine = engine

    try:
        yield
    finally:
        engine.dispose()


app = FastAPI(
    title="ProbeNet API",
    description="Real-time network observability using RIPE Atlas.",
    version="0.1.0",
    lifespan=lifespan,
)


# ---------------------------------------------------------
# Database utilities
# ---------------------------------------------------------


def execute_query(
    request: Request,
    query: str,
    parameters: dict | None = None,
) -> list[dict]:
    """Execute a read-only SQL query and return dictionaries."""
    try:
        with request.app.state.engine.connect() as connection:
            result = connection.execute(
                text(query),
                parameters or {},
            )
            return [dict(row) for row in result.mappings().all()]

    except OperationalError:
        logger.exception("Database connection or operation failed")
        raise HTTPException(
            status_code=503,
            detail="Database is temporarily unavailable",
        ) from None

    except SQLAlchemyError:
        logger.exception("Database query execution failed")
        raise HTTPException(
            status_code=500,
            detail="Internal database query error",
        ) from None


def ensure_measurement_exists(
    request: Request,
    measurement_id: int,
) -> None:
    """Raise HTTP 404 for an unknown measurement."""
    rows = execute_query(
        request,
        """
        SELECT measurement_id
        FROM dim_measurement
        WHERE measurement_id = :measurement_id
        """,
        {"measurement_id": measurement_id},
    )

    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"Measurement {measurement_id} not found",
        )


def observation_filters(
    start: datetime | None = None,
    stop: datetime | None = None,
    probe_id: int | None = Query(default=None, ge=1, le=2**31 - 1),
) -> dict:
    filters = {}
    if start is not None or stop is not None:
        if start is None or stop is None or start.utcoffset() is None or stop.utcoffset() is None:
            raise HTTPException(422, "Provide both start and stop with timezones.")
        start, stop = start.astimezone(timezone.utc), stop.astimezone(timezone.utc)
        if not timedelta(0) < stop - start <= timedelta(days=7):
            raise HTTPException(422, "Choose a positive time range of at most seven days.")
        filters.update(start=start, stop=stop)
    if probe_id is not None:
        filters["probe_id"] = probe_id
    return filters


def observation_predicates(filters: dict) -> str:
    clauses = []
    if "start" in filters:
        clauses.append("AND event_time >= :start AND event_time < :stop")
    if "probe_id" in filters:
        clauses.append("AND probe_id = :probe_id")
    return "\n".join(clauses)


# ---------------------------------------------------------
# Health endpoint
# ---------------------------------------------------------


@app.get(
    "/health",
    response_model=HealthResponse,
    tags=["Health"],
)
def health_check():
    """Check whether the API application is running."""
    return {"status": "ok"}


# ---------------------------------------------------------
# Measurement metadata endpoint
# ---------------------------------------------------------


@app.get(
    "/measurements",
    response_model=list[MeasurementResponse],
    tags=["Measurements"],
)
def list_measurements(request: Request):
    """Retrieve RIPE Atlas measurement metadata."""
    return execute_query(
        request,
        """
        SELECT
            measurement_id,
            target,
            measurement_type,
            interval_seconds,
            status,
            is_public
        FROM dim_measurement
        ORDER BY measurement_id
        """,
    )


# ---------------------------------------------------------
# Hourly analytics endpoint
# ---------------------------------------------------------


@app.get(
    "/measurements/{measurement_id}/hourly",
    response_model=list[HourlyMetricsResponse],
    tags=["Analytics"],
)
def get_hourly_metrics(
    measurement_id: int,
    request: Request,
    filters: Annotated[dict, Depends(observation_filters)],
    limit: int = Query(default=24, ge=1, le=168),
):
    """Retrieve hourly latency and packet-loss statistics."""
    ensure_measurement_exists(request, measurement_id)

    return execute_query(
        request,
        f"""
        SELECT
            measurement_id,

            (
                date_trunc(
                    'hour',
                    event_time AT TIME ZONE 'UTC'
                ) AT TIME ZONE 'UTC'
            ) AS hour_utc,

            COUNT(*) AS observation_count,

            COUNT(average_rtt_ms) AS observations_with_rtt,

            COUNT(DISTINCT probe_id) AS unique_probes,

            SUM(packets_sent)::bigint
                AS total_packets_sent,

            SUM(packets_received)::bigint
                AS total_packets_received,

            SUM(packets_sent - packets_received)::bigint
                AS total_packets_lost,

            ROUND(
                AVG(average_rtt_ms)::numeric,
                2
            ) AS average_rtt_ms,

            ROUND(
                SUM(packets_sent - packets_received)::numeric
                / NULLIF(SUM(packets_sent), 0),
                4
            ) AS packet_loss_ratio

        FROM fact_ping

        WHERE measurement_id = :measurement_id
        {observation_predicates(filters)}

        GROUP BY
            measurement_id,
            hour_utc

        ORDER BY hour_utc DESC

        LIMIT :limit
        """,
        {
            "measurement_id": measurement_id,
            "limit": limit,
            **filters,
        },
    )


# ---------------------------------------------------------
# Recent ping observations endpoint
# ---------------------------------------------------------


@app.get(
    "/measurements/{measurement_id}/pings",
    response_model=list[PingResponse],
    tags=["Observations"],
)
def get_recent_pings(
    measurement_id: int,
    request: Request,
    filters: Annotated[dict, Depends(observation_filters)],
    limit: int = Query(default=50, ge=1, le=500),
):
    """Retrieve recent persisted ping observations."""
    ensure_measurement_exists(request, measurement_id)

    return execute_query(
        request,
        f"""
        SELECT
            measurement_id,
            probe_id,
            event_time,
            received_at,
            packets_sent,
            packets_received,
            packet_loss_ratio AS loss_ratio,
            average_rtt_ms,
            minimum_rtt_ms AS min_rtt_ms,
            maximum_rtt_ms AS max_rtt_ms
        FROM fact_ping
        WHERE measurement_id = :measurement_id
        {observation_predicates(filters)}
        ORDER BY event_time DESC, id DESC
        LIMIT :limit
        """,
        {
            "measurement_id": measurement_id,
            "limit": limit,
            **filters,
        },
    )


# ---------------------------------------------------------
# Data freshness and collection continuity
# ---------------------------------------------------------


class MonitoringResponse(BaseModel):
    measurement_id: int
    latest_received_at: datetime | None
    age_seconds: float | None
    freshness_status: str
    recent_observation_count: int
    active_five_minute_buckets: int
    total_five_minute_buckets: int
    continuity_percent: float
    continuity_status: str


@app.get(
    "/measurements/{measurement_id}/monitoring",
    response_model=MonitoringResponse,
    tags=["Monitoring"],
)
def get_measurement_monitoring(
    measurement_id: int,
    request: Request,
):
    """Report observation freshness and recent ingestion continuity."""
    ensure_measurement_exists(request, measurement_id)

    rows = execute_query(
        request,
        """
        WITH clock AS (
            SELECT
                now() AS checked_at,
                date_bin(
                    '5 minutes',
                    now(),
                    TIMESTAMPTZ '2000-01-01 00:00:00+00'
                ) AS current_bucket
        )
        SELECT
            MAX(f.received_at) AS latest_received_at,

            EXTRACT(
                EPOCH FROM (c.checked_at - MAX(f.received_at))
            ) AS age_seconds,

            COUNT(*) FILTER (
                WHERE f.received_at >= c.checked_at - INTERVAL '1 hour'
                  AND f.received_at <= c.checked_at
            ) AS recent_observation_count,

            COUNT(DISTINCT date_bin(
                '5 minutes',
                f.received_at,
                TIMESTAMPTZ '2000-01-01 00:00:00+00'
            )) FILTER (
                WHERE f.received_at >=
                    c.current_bucket - INTERVAL '55 minutes'
                  AND f.received_at <= c.checked_at
            ) AS active_five_minute_buckets

        FROM clock AS c
        LEFT JOIN fact_ping AS f
            ON f.measurement_id = :measurement_id
            AND NOT EXISTS (
                SELECT 1 FROM raw_results AS r
                WHERE r.id = f.raw_result_id AND r.backfill_attempt_id IS NOT NULL
            )

        GROUP BY c.checked_at, c.current_bucket
        """,
        {"measurement_id": measurement_id},
    )

    row = rows[0]

    age = (
        float(row["age_seconds"])
        if row["age_seconds"] is not None
        else None
    )

    active_buckets = int(row["active_five_minute_buckets"])
    recent_count = int(row["recent_observation_count"])

    total_buckets = 12
    continuity_percent = round(
        active_buckets / total_buckets * 100,
        2,
    )

    # Freshness thresholds are initial operational defaults.
    if age is None:
        freshness_status = "no_data"
    elif age < -60:
        freshness_status = "clock_skew"
    elif age <= 300:
        freshness_status = "fresh"
    elif age <= 900:
        freshness_status = "delayed"
    else:
        freshness_status = "stale"

    # Continuity means an interval contains at least one
    # observation. It does not measure per-probe coverage.
    if active_buckets == 0:
        continuity_status = "no_recent_data"
    elif active_buckets < 6:
        continuity_status = "intermittent"
    else:
        continuity_status = "active"

    return {
        "measurement_id": measurement_id,
        "latest_received_at": row["latest_received_at"],
        "age_seconds": round(age, 2) if age is not None else None,
        "freshness_status": freshness_status,
        "recent_observation_count": recent_count,
        "active_five_minute_buckets": active_buckets,
        "total_five_minute_buckets": total_buckets,
        "continuity_percent": continuity_percent,
        "continuity_status": continuity_status,
    }


@app.get(
    "/measurements/{measurement_id}/gaps",
    response_model=list[CollectionGapResponse],
    tags=["Monitoring"],
)
def get_measurement_gaps(
    measurement_id: int,
    request: Request,
    limit: int = Query(20, ge=1, le=100),
):
    """Show suspected gaps and the result of checking them against historical REST."""
    ensure_measurement_exists(request, measurement_id)
    return execute_query(
        request,
        f"""
        SELECT {GAP_FIELDS} FROM collection_gaps
        WHERE measurement_id = :measurement_id
        ORDER BY (report->>'status' IS DISTINCT FROM 'source_checked') DESC, id DESC
        LIMIT :limit
        """,
        {"measurement_id": measurement_id, "limit": limit},
    )


@app.get(
    "/measurements/{measurement_id}/verified-hourly",
    response_model=list[HourlyMetricsResponse],
    tags=["Analytics"],
)
def get_verified_hourly_metrics(
    measurement_id: int,
    request: Request,
    start: datetime,
    stop: datetime,
):
    """Serve ClickHouse analytics once they match PostgreSQL for the requested interval."""
    from probenet.streaming.analytics import validate_interval, verified_hourly
    from probenet.streaming.clickhouse import ClickHouse

    try:
        start, stop = validate_interval(measurement_id, start, stop)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    ensure_measurement_exists(request, measurement_id)
    try:
        with ClickHouse() as clickhouse:
            return verified_hourly(request.app.state.engine, clickhouse, measurement_id, start, stop)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except (RuntimeError, OSError, httpx.HTTPError, SQLAlchemyError) as exc:
        logger.exception("Verified hourly query failed")
        raise HTTPException(status_code=503, detail="The analytics comparison is unavailable.") from exc


@app.get("/measurements/{measurement_id}/investigation/{view}", tags=["Investigations"])
def get_investigation(
    measurement_id: int,
    view: Literal["geography", "probes", "incidents"],
    request: Request,
    filters: Annotated[dict, Depends(observation_filters)],
):
    """Return investigation evidence for an explicit UTC event-time window."""
    from probenet.api import investigations

    if "start" not in filters:
        raise HTTPException(422, "This investigation requires start and stop timestamps.")
    ensure_measurement_exists(request, measurement_id)
    params = {"measurement_id": measurement_id, "probe_id": None, **filters}
    if view == "incidents":
        params.update(
            baseline_start=filters["start"] - timedelta(days=investigations.BASELINE_DAYS),
            baseline_rtt=investigations.BASELINE_MIN_RTT,
            current_rtt=investigations.MIN_CURRENT_RTT,
            baseline_packets=investigations.MIN_BASELINE_PACKETS,
            current_packets=investigations.MIN_CURRENT_PACKETS,
        )
    return execute_query(
        request,
        {"geography": investigations.GEOGRAPHY, "probes": investigations.PROBES,
         "incidents": investigations.INCIDENTS}[view],
        params,
    )


@app.get("/pipeline-health", tags=["Monitoring"])
def get_pipeline_health(
    request: Request,
    measurement_id: int = Query(ge=1, le=2**31 - 1),
    archive_start: datetime | None = None,
):
    """Check pipeline components and one completed UTC archive hour."""
    from probenet.api.pipeline_health import snapshot

    current_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = archive_start if archive_start is not None else current_hour - timedelta(hours=1)
    if start.utcoffset() is None:
        raise HTTPException(422, "Archive start must include a timezone.")
    start = start.astimezone(timezone.utc)
    if start >= current_hour or start != start.replace(minute=0, second=0, microsecond=0):
        raise HTTPException(422, "Select the start of a completed UTC hour.")
    return snapshot(request.app.state.engine, measurement_id, start)
