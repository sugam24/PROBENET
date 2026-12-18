"""Bounded PostgreSQL reference for ClickHouse read verification."""

from datetime import datetime, timedelta, timezone

from sqlalchemy import text


def validate_interval(measurement, start, stop):
    if not 1 <= measurement <= 2**31 - 1:
        raise ValueError("Measurement ID must be a positive PostgreSQL integer.")
    if start.utcoffset() is None or stop.utcoffset() is None:
        raise ValueError("Both interval boundaries must include a timezone.")
    start, stop = start.astimezone(timezone.utc), stop.astimezone(timezone.utc)
    if not timedelta(0) < stop - start <= timedelta(days=7):
        raise ValueError("Select a positive UTC window of at most seven days.")
    return start, stop


def postgres_hourly(engine, measurement, start, stop):
    with engine.connect() as connection:
        rows = connection.execute(
            text("""
                SELECT measurement_id,
                    date_trunc('hour', event_time AT TIME ZONE 'UTC') AS hour_utc,
                    count(*) AS observation_count, count(average_rtt_ms) AS observations_with_rtt,
                    count(DISTINCT probe_id) AS unique_probes,
                    sum(packets_sent) AS total_packets_sent,
                    sum(packets_received) AS total_packets_received,
                    sum(packets_sent - packets_received) AS total_packets_lost,
                    round(avg(average_rtt_ms)::numeric, 2) AS average_rtt_ms,
                    round(sum(packets_sent - packets_received)::numeric / nullif(sum(packets_sent), 0), 4)
                        AS packet_loss_ratio
                FROM public.fact_ping
                WHERE measurement_id = :measurement AND event_time >= :start AND event_time < :stop
                GROUP BY measurement_id, hour_utc ORDER BY hour_utc DESC
            """),
            {"measurement": measurement, "start": start, "stop": stop},
        ).mappings()
        return [
            dict(row) | {"hour_utc": row["hour_utc"].isoformat() + "Z"} for row in rows
        ]


def verified_hourly(
    engine,
    clickhouse,
    measurement,
    start: datetime,
    stop: datetime,
    *,
    table="ping_events",
):
    start, stop = validate_interval(measurement, start, stop)
    expected = postgres_hourly(engine, measurement, start, stop)
    actual = clickhouse.hourly(measurement, start, stop, table=table)
    if actual != expected:
        raise ValueError("ClickHouse and PostgreSQL differ for this interval.")
    return actual
