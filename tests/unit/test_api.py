
"""Tests for ProbeNet's HTTP API."""

from datetime import datetime, timezone
from unittest.mock import MagicMock, Mock

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from probenet.api import main, pipeline_health


@pytest.fixture
def client(monkeypatch):
    """Create an API client with controlled database responses."""

    def fake_execute_query(request, query, parameters=None):
        parameters = parameters or {}

        if "WITH clock AS" in query:
            return [
                {
                    "latest_received_at": "2026-11-01T10:53:15Z",
                    "age_seconds": 3879.28,
                    "recent_observation_count": 0,
                    "active_five_minute_buckets": 0,
                }
        ]

        if "FROM dim_measurement" in query:
            if "WHERE measurement_id" in query:
                if parameters["measurement_id"] == 999999:
                    return []
                return [{"measurement_id": parameters["measurement_id"]}]

            return [
                {
                    "measurement_id": 1001,
                    "target": "k.root-servers.net",
                    "measurement_type": "ping",
                    "interval_seconds": 240,
                    "status": "Ongoing",
                    "is_public": True,
                }
            ]

        if "GROUP BY" in query:
            return [
                {
                    "measurement_id": 1001,
                    "hour_utc": "2026-11-01T10:00:00Z",
                    "observation_count": 2,
                    "observations_with_rtt": 1,
                    "unique_probes": 2,
                    "total_packets_sent": 6,
                    "total_packets_received": 3,
                    "total_packets_lost": 3,
                    "average_rtt_ms": 42.5,
                    "packet_loss_ratio": 0.5,
                }
            ]

        if "FROM fact_ping" in query:
            return [
                {
                    "measurement_id": 1001,
                    "probe_id": 62240,
                    "event_time": "2026-11-01T10:53:08Z",
                    "received_at": "2026-11-01T10:53:11Z",
                    "packets_sent": 3,
                    "packets_received": 0,
                    "loss_ratio": 1.0,
                    "average_rtt_ms": None,
                    "min_rtt_ms": None,
                    "max_rtt_ms": None,
                }
            ]

        raise AssertionError(f"Unexpected query: {query}")

    monkeypatch.setattr(main, "execute_query", fake_execute_query)
    return TestClient(main.app)


def test_health(client):
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_list_measurements(client):
    response = client.get("/measurements")

    assert response.status_code == 200

    data = response.json()
    assert len(data) == 1
    assert data[0]["measurement_id"] == 1001
    assert data[0]["target"] == "k.root-servers.net"


def test_hourly_metrics(client):
    response = client.get("/measurements/1001/hourly?limit=3")

    assert response.status_code == 200

    data = response.json()
    assert len(data) == 1
    assert data[0]["observation_count"] == 2
    assert data[0]["total_packets_lost"] == 3
    assert data[0]["packet_loss_ratio"] == 0.5
    assert data[0]["observations_with_rtt"] == 1


def test_recent_pings_preserve_null_rtt(client):
    response = client.get("/measurements/1001/pings?limit=5")

    assert response.status_code == 200

    ping = response.json()[0]

    assert ping["packets_sent"] == 3
    assert ping["packets_received"] == 0
    assert ping["loss_ratio"] == 1.0
    assert ping["average_rtt_ms"] is None
    assert ping["min_rtt_ms"] is None
    assert ping["max_rtt_ms"] is None


def test_unknown_measurement_returns_404(client):
    response = client.get("/measurements/999999/hourly")

    assert response.status_code == 404


@pytest.mark.parametrize("limit", [0, 169, -1])
def test_invalid_hourly_limit_returns_422(client, limit):
    response = client.get(
        "/measurements/1001/hourly",
        params={"limit": limit},
    )

    assert response.status_code == 422


@pytest.mark.parametrize("limit", [0, 501])
def test_invalid_ping_limit_returns_422(client, limit):
    response = client.get(
        "/measurements/1001/pings",
        params={"limit": limit},
    )

    assert response.status_code == 422

def test_monitoring_reports_stale_data(client):
    response = client.get("/measurements/1001/monitoring")

    assert response.status_code == 200

    data = response.json()

    assert data["measurement_id"] == 1001
    assert data["freshness_status"] == "stale"
    assert data["recent_observation_count"] == 0
    assert data["active_five_minute_buckets"] == 0
    assert data["total_five_minute_buckets"] == 12
    assert data["continuity_percent"] == 0.0
    assert data["continuity_status"] == "no_recent_data"


@pytest.mark.parametrize("resource", ["hourly", "pings"])
def test_observation_filters_apply_before_aggregation_or_limit(client, monkeypatch, resource):
    query = Mock(return_value=[])
    monkeypatch.setattr(main, "ensure_measurement_exists", Mock())
    monkeypatch.setattr(main, "execute_query", query)

    response = client.get(f"/measurements/1001/{resource}", params={
        "start": "2026-11-01T13:00:00+01:00",
        "stop": "2026-11-01T14:00:00+01:00",
        "probe_id": 72,
    })

    assert response.status_code == 200
    _, sql, parameters = query.call_args.args
    assert sql.index("event_time >= :start") < sql.index("LIMIT")
    assert sql.index("event_time < :stop") < sql.index("LIMIT")
    assert sql.index("probe_id = :probe_id") < sql.index("GROUP BY" if resource == "hourly" else "LIMIT")
    assert parameters["start"] == datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    assert parameters["stop"] == datetime(2026, 11, 1, 13, tzinfo=timezone.utc)
    assert parameters["probe_id"] == 72


@pytest.mark.parametrize("params", [
    {"start": "2026-11-01T12:00:00Z"},
    {"start": "2026-11-01T12:00:00", "stop": "2026-11-01T13:00:00Z"},
    {"start": "2026-11-01T12:00:00Z", "stop": "2026-11-01T11:00:00Z"},
    {"start": "2026-11-01T12:00:00Z", "stop": "2026-11-09T12:00:00Z"},
    {"probe_id": 0},
])
def test_invalid_observation_filters_return_422(client, params):
    assert client.get("/measurements/1001/pings", params=params).status_code == 422


def test_pipeline_warns_of_expired_history_without_checkpoint(tmp_path, monkeypatch):
    engine = Mock()
    engine.connect.side_effect = OperationalError(None, None, OSError("database offline"))
    clickhouse = MagicMock()
    clickhouse.__enter__.return_value.query.return_value = "1"
    monkeypatch.setattr(pipeline_health, "ClickHouse", Mock(return_value=clickhouse))
    monkeypatch.setattr(pipeline_health, "consumer_lag", Mock(return_value=[{
        "expired_offset": False, "offset_ahead_of_log": False,
        "committed": None, "earliest": 5, "lag": 0,
    }]))

    hour = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    result = pipeline_health.snapshot(engine, 1001, hour, tmp_path)

    assert result["kafka"]["status"] == "history_expired"
    assert result["kafka"]["lag"] == 0
    assert result["postgres"]["status"] == "unavailable"
    assert result["clickhouse"]["status"] == "ok"
