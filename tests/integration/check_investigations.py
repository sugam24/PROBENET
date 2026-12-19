"""Frozen investigation data, arrival order, and replay invariants."""

from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi.testclient import TestClient
from sqlalchemy import text

from probenet.api import pipeline_health
from probenet.api.investigations import INCIDENTS
from probenet.api.main import app
from probenet.contracts.atlas import AtlasPingResult
from probenet.storage.database import get_engine
from probenet.storage.ping_repository import save_ping
from probenet.streaming.archive import export_window
from probenet.transforms.ping import normalize_ping


def test_incident_cohort_and_aggregates_survive_replay_and_late_arrival(tmp_path, monkeypatch):
    base = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    fixture_id = 1_650_000_000 + uuid4().int % 40_000_000
    probes = [fixture_id + offset for offset in (1, 2, 3)]
    engine = get_engine()

    def store(probe, event, rtt):
        ping = AtlasPingResult(
            msm_id=fixture_id, prb_id=probe, timestamp=int(event.timestamp()),
            type="ping", sent=3, rcvd=3, avg=rtt, min=rtt, max=rtt, result=[{"rtt": rtt}] * 3,
        )
        return save_ping(engine, ping, normalize_ping(ping, base + timedelta(days=1)))

    def daily():
        with engine.connect() as conn:
            return conn.execute(text("""
                SELECT count(*), sum(packets_sent), sum(packets_received)
                FROM fact_ping WHERE measurement_id = :measurement
                AND event_time >= :start AND event_time < :stop
            """), {"measurement": fixture_id, "start": base.replace(hour=0),
                   "stop": base.replace(hour=0) + timedelta(days=1)}).one()

    try:
        with engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO dim_measurement (measurement_id, measurement_type, target, interval_seconds)
                VALUES (:id, 'ping', 'fixture.invalid', 60)
            """), {"id": fixture_id})
            conn.execute(text("INSERT INTO dim_probe (probe_id, country_code) VALUES (:id, 'NP')"),
                         [{"id": key} for key in probes[:2]])
        for probe in probes[:2]:
            for minute in range(12):
                assert store(probe, base - timedelta(days=1, minutes=minute), 10) == "inserted"
        observations = [
            (probe, base + timedelta(minutes=minute), 35)
            for probe in probes for minute in (0, 1, 5)
        ]
        for event in observations:
            assert store(*event) == "inserted"

        with TestClient(app) as client:
            route = f"/measurements/{fixture_id}"
            params = {"start": base.isoformat(), "stop": (base + timedelta(hours=1)).isoformat()}

            def query(resource):
                result = client.get(f"{route}/{resource}", params=params)
                assert result.status_code == 200, result.text
                return result.json()

            counts = tuple(daily())
            before = query("hourly")
            assert before[0]["observation_count"] == counts[0] == 9
            for event in reversed(observations):
                assert store(*event) == "duplicate"
            assert query("hourly") == before and tuple(daily()) == counts

            incidents = query("investigation/incidents")
            assert incidents[0]["rtt_flagged_probes"] == incidents[0]["rtt_eligible_probes"] == 2
            assert incidents[0]["loss_flagged_probes"] == 0
            assert incidents[0]["loss_eligible_probes"] == 2
            assert incidents[0]["observed_probes"] == 3
            assert [row["probe_id"] for row in incidents[0]["probe_evidence"]] == probes[:2]
            geography = {row["country"]: row for row in query("investigation/geography")}
            assert [(geography[key]["observations"], geography[key]["probes"])
                    for key in ("NP", "Unknown")] == [(6, 2), (3, 1)]
            assert {row["suspected_internal_gaps"] for row in query("investigation/probes")} == {1}

            monkeypatch.setattr(pipeline_health, "consumer_lag", lambda **_: [])
            end = base + timedelta(hours=1)
            export_window(engine, tmp_path, fixture_id, base, end)
            assert pipeline_health.snapshot(engine, fixture_id, base, tmp_path)["archive"]["status"] == "matches_canonical"
            with engine.begin() as conn:
                conn.execute(text("""
                    UPDATE fact_ping SET average_rtt_ms = 36
                    WHERE measurement_id = :measurement AND probe_id = :probe AND event_time = :event
                """), {"measurement": fixture_id, "probe": probes[0], "event": base})
            archive = pipeline_health.snapshot(engine, fixture_id, base, tmp_path)["archive"]
            assert archive["status"] == "data_mismatch"
            assert archive["archived_observations"] == archive["canonical_observations"] == 9
            assert store(probes[0], base + timedelta(minutes=2), 35) == "inserted"
            assert query("hourly")[0]["observation_count"] == 10
            assert tuple(daily()) == (10, 30, 30)
            archive = pipeline_health.snapshot(engine, fixture_id, base, tmp_path)["archive"]
            assert (archive["status"], archive["archived_observations"], archive["canonical_observations"]) == (
                "count_mismatch", 9, 10,
            )
    finally:
        with engine.begin() as conn:
            for table in ("fact_ping", "raw_results", "dim_measurement"):
                conn.execute(text(f"DELETE FROM {table} WHERE measurement_id = :id"), {"id": fixture_id})
            for probe in probes[:2]:
                conn.execute(text("DELETE FROM dim_probe WHERE probe_id = :id"), {"id": probe})
        engine.dispose()


def test_loss_rule_includes_exact_ten_percentage_point_boundary():
    engine = get_engine()
    hour = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    try:
        with engine.begin() as conn:
            conn.execute(text("""
                CREATE TEMP TABLE fact_ping (
                    measurement_id integer, probe_id integer, event_time timestamptz,
                    average_rtt_ms float, packets_sent integer, packets_received integer
                ) ON COMMIT DROP
            """))
            conn.execute(text("""
                INSERT INTO fact_ping VALUES
                (1001, 1, :previous, NULL, 30, 24),
                (1001, 2, :previous, NULL, 30, 24),
                (1001, 1, :hour, NULL, 10, 7),
                (1001, 2, :hour, NULL, 10, 8)
            """), {"previous": hour - timedelta(days=1), "hour": hour})
            result = conn.execute(text(INCIDENTS), {
                "measurement_id": 1001, "probe_id": None, "start": hour,
                "stop": hour + timedelta(hours=1), "baseline_start": hour - timedelta(days=28),
                "baseline_rtt": 10, "current_rtt": 3, "baseline_packets": 30, "current_packets": 9,
            }).mappings().one()
            assert result["loss_eligible_probes"] == 2
            assert result["loss_flagged_probes"] == 1
            assert result["probe_evidence"][0]["probe_id"] == 1
    finally:
        engine.dispose()
