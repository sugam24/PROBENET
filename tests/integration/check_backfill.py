"""Backfill acceptance against PostgreSQL with controlled source failures."""

from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlparse
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from probenet.api import main as api
from probenet.backfill import importer
from probenet.contracts.atlas import AtlasPingResult
from probenet.storage.collection_gaps import close_gaps, open_gaps, record_warning
from probenet.storage.database import get_engine
from probenet.storage.interval_manifest import (
    create_attempt,
    list_attempts,
    start_attempt,
)
from probenet.storage.ping_repository import save_ping
from probenet.transforms.ping import normalize_ping


@pytest.fixture
def database():
    engine = get_engine()
    measurement = 1_800_000_000 + uuid4().int % 200_000_000
    try:
        yield engine, measurement
    finally:
        with engine.begin() as connection:
            for table in (
                "fact_ping",
                "raw_results",
                "backfill_interval_manifest",
                "collection_gaps",
            ):
                connection.execute(
                    text(f"DELETE FROM {table} WHERE measurement_id = :measurement"),
                    {"measurement": measurement},
                )
        engine.dispose()


START = datetime(2026, 11, 1, tzinfo=timezone.utc)
STOP = START + timedelta(minutes=10)


def fake_source(measurement, offsets, interrupt=None):
    def stream(url, *, metadata=None):
        params = parse_qs(urlparse(url).query)
        start, stop = int(params["start"][0]), int(params["stop"][0])
        metadata["http_status"] = 200
        for offset in offsets:
            ts = int(START.timestamp()) + offset
            if start <= ts <= stop:
                ping = AtlasPingResult.model_validate(
                    {
                        "msm_id": measurement,
                        "prb_id": 7475,
                        "timestamp": ts,
                        "type": "ping",
                        "sent": 3,
                        "rcvd": 1,
                        "avg": 12.5,
                        "result": [{"rtt": 12.5}, {"x": "*"}, {"x": "*"}],
                    }
                )
                yield ping, normalize_ping(ping, datetime.now(timezone.utc))
        if interrupt and start < int(STOP.timestamp()) <= stop:
            raise KeyboardInterrupt

    return stream


def aggregates(engine, measurement):
    with engine.connect() as connection:
        return connection.execute(
            text("""
                SELECT count(*), sum(packets_sent), sum(packets_received),
                    avg(average_rtt_ms)
                FROM fact_ping WHERE measurement_id = :measurement
            """),
            {"measurement": measurement},
        ).one()


def test_historical_delivery_replays_its_original_insert_outcome(database):
    engine, measurement = database
    attempt = create_attempt(engine, measurement, START, STOP)
    start_attempt(engine, attempt)
    url = f"https://example.test?start={int(START.timestamp())}&stop={int(STOP.timestamp())}"
    source, ping = next(fake_source(measurement, [10])(url, metadata={}))
    delivery_id = uuid4()

    assert save_ping(
        engine, source, ping, backfill_attempt_id=attempt, kafka_delivery_id=delivery_id
    ) == "inserted"
    assert save_ping(
        engine, source, ping, backfill_attempt_id=attempt, kafka_delivery_id=delivery_id
    ) == "inserted"
    assert save_ping(
        engine, source, ping, backfill_attempt_id=attempt, kafka_delivery_id=uuid4()
    ) == "duplicate"
    assert aggregates(engine, measurement)[0] == 1


def test_interrupted_import_resumes_and_replay_preserves_aggregates(
    database, monkeypatch
):
    engine, measurement = database
    # The second chunk fetches the late first-chunk record in its overlap.
    monkeypatch.setattr(
        importer, "stream_results", fake_source(measurement, [10, 295, 310], True)
    )
    with pytest.raises(KeyboardInterrupt):
        importer.backfill(engine, measurement, START, STOP)

    rows = list_attempts(engine, measurement, 10)
    interrupted = rows[0]
    assert [(row["status"], row["evidence"]["inserted_count"]) for row in rows] == [
        ("incomplete", 1),
        ("succeeded", 2),
    ]

    # Model an attempt whose process died before it could record its outcome.
    stale = create_attempt(engine, measurement, START + timedelta(minutes=5), STOP)
    start_attempt(engine, stale)

    monkeypatch.setattr(
        importer, "stream_results", fake_source(measurement, [10, 295, 310])
    )
    resumed = importer.backfill(engine, measurement, START, STOP)
    assert resumed["checkpoint_reached"]
    assert resumed["reused_chunks"] == 1
    assert resumed["attempts"][0]["evidence"]["duplicate_count"] == 2
    assert resumed["attempts"][0]["evidence"]["probe_count"] == 1
    before = aggregates(engine, measurement)
    assert tuple(before) == (3, 9, 3, 12.5)

    replay = importer.backfill(engine, measurement, START, STOP, rerun=True)
    assert all(chunk["evidence"]["inserted_count"] == 0 for chunk in replay["attempts"])
    assert aggregates(engine, measurement) == before
    history = {row["id"]: row for row in list_attempts(engine, measurement, 10)}
    assert history[interrupted["id"]]["status"] == "incomplete"
    assert history[stale]["status"] == "incomplete"
    assert history[stale]["evidence"] is None


def test_gap_report_and_live_freshness_are_separate(database, monkeypatch):
    engine, measurement = database
    open_gaps(engine, [measurement], "stream_disconnect")
    open_gaps(engine, [measurement], "stream_disconnect")
    close_gaps(engine, [measurement])
    record_warning(engine, [measurement], START + timedelta(minutes=5))
    with engine.connect() as connection:
        gap_id, prior_id = (
            connection.execute(
                text("""
                SELECT id FROM collection_gaps WHERE measurement_id = :measurement
                ORDER BY id DESC
            """),
                {"measurement": measurement},
            )
            .scalars()
            .all()
        )
    monkeypatch.setattr(importer, "stream_results", fake_source(measurement, []))
    empty = importer.reconcile_gap(engine, gap_id)
    assert empty["status"] == "unresolved"
    assert empty["report"]["empty_chunks"] == 1

    monkeypatch.setattr(importer, "stream_results", fake_source(measurement, [10, 280]))
    result = importer.reconcile_gap(engine, gap_id, recheck=True)
    assert result["status"] == "source_checked"
    assert result["report"]["recovered_observations"] == 2
    assert result["report"]["source_completeness"] == "unknown"
    assert (
        importer.reconcile_gap(engine, gap_id)["report"]["recovered_observations"] == 2
    )

    monkeypatch.setattr(api, "ensure_measurement_exists", lambda *_: None)
    monkeypatch.setattr(api.app.state, "engine", engine, raising=False)
    client = TestClient(api.app)
    assert (
        client.get(f"/measurements/{measurement}/monitoring").json()["freshness_status"]
        == "no_data"
    )
    gaps = client.get(f"/measurements/{measurement}/gaps").json()
    assert [(gap["id"], gap["status"]) for gap in gaps] == [
        (prior_id, "unresolved"),
        (gap_id, "source_checked"),
    ]
