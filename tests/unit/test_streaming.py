import json
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest
from confluent_kafka import OFFSET_INVALID, KafkaError, TopicPartition
from pydantic import ValidationError

from probenet.contracts.atlas import AtlasPingResult
from probenet.streaming import consumer
from probenet.streaming.envelope import PingEnvelope, make_envelope
from probenet.streaming.kafka import Publisher
from probenet.transforms.ping import normalize_ping


@pytest.fixture
def envelopes():
    fixture = Path(__file__).resolve().parents[1] / "fixtures" / "ping_success.json"
    source = AtlasPingResult.model_validate_json(fixture.read_bytes())
    ping = normalize_ping(source, datetime(2026, 10, 30, tzinfo=timezone.utc))
    return make_envelope(source, ping), make_envelope(source, ping, attempt_id=42)


def test_live_and_backfill_share_identity(envelopes):
    live, historical = envelopes

    assert live.key == historical.key
    assert live.delivery_id != historical.delivery_id
    assert PingEnvelope.model_validate_json(live.model_dump_json()) == live
    assert PingEnvelope.model_validate_json(historical.model_dump_json()) == historical


@pytest.mark.parametrize("field", ["schema_version", "delivery_id", "backfill_attempt_id"])
def test_backfill_envelope_rejects_missing_wire_fields(envelopes, field):
    _, historical = envelopes
    payload = json.loads(historical.model_dump_json())
    payload.pop(field)

    with pytest.raises(ValidationError):
        PingEnvelope.model_validate_json(json.dumps(payload))


def test_publish_requires_delivery_callback(envelopes, monkeypatch):
    live, _ = envelopes

    class ProducerWithoutAcknowledgement:
        def __init__(self, _config):
            pass

        def produce(self, *_args, **_kwargs):
            pass

        def flush(self, _timeout):
            return 0

    monkeypatch.setattr("probenet.streaming.kafka.Producer", ProducerWithoutAcknowledgement)

    with pytest.raises(RuntimeError, match="acknowledgement timed out"):
        Publisher().send([live])


@pytest.mark.parametrize(("committed", "start"), [(OFFSET_INVALID, 12), (20, 20)])
def test_assigns_retained_offset(committed, start):
    broker = Mock()
    broker.committed.return_value = [TopicPartition("test", 0, committed)]
    broker.get_watermark_offsets.return_value = (12, 30)

    consumer.assign_retained_offsets(broker, [TopicPartition("test", 0)])

    assert broker.assign.call_args.args[0][0].offset == start


@pytest.mark.parametrize("committed", [11, 31])
def test_rejects_offsets_outside_retained_log(committed):
    broker = Mock()
    broker.committed.return_value = [TopicPartition("test", 0, committed)]
    broker.get_watermark_offsets.return_value = (12, 30)

    with pytest.raises(RuntimeError, match="Reconcile the gap"):
        consumer.assign_retained_offsets(broker, [TopicPartition("test", 0)])

    broker.assign.assert_not_called()


def test_expired_fetch_stops_the_batch():
    message = Mock()
    message.error.return_value = KafkaError(KafkaError._AUTO_OFFSET_RESET)
    projection = Mock()

    with pytest.raises(RuntimeError, match="Reconcile the gap"):
        consumer.process_batch(Mock(), projection, [message])

    projection.insert.assert_not_called()


def test_quarantined_backfill_gets_a_rejected_receipt(envelopes, monkeypatch):
    _, historical = envelopes
    message = Mock()
    message.error.return_value = None
    message.value.return_value = historical.model_dump_json().encode()
    message.key.return_value = b"invalid-key"
    quarantine = Mock()
    write_receipts = Mock()
    monkeypatch.setattr(consumer, "quarantine", quarantine)
    monkeypatch.setattr(consumer, "write_receipts", write_receipts)
    engine = Mock()

    consumer.process_batch(engine, Mock(), [message])

    quarantine.assert_called_once()
    write_receipts.assert_called_once_with(engine, {historical.delivery_id: "rejected"})


def test_projection_failure_leaves_receipts_and_offsets_uncommitted(envelopes, monkeypatch):
    _, historical = envelopes
    message = Mock()
    message.error.return_value = None
    message.value.return_value = historical.model_dump_json().encode()
    message.key.return_value = historical.key
    broker = Mock()
    broker.consume.return_value = [message]
    projection = Mock()
    projection.insert.side_effect = RuntimeError("ClickHouse unavailable")
    clickhouse = Mock()
    clickhouse.__enter__ = Mock(return_value=projection)
    clickhouse.__exit__ = Mock(return_value=False)
    write_receipts = Mock()
    monkeypatch.setattr(consumer, "Consumer", lambda _: broker)
    monkeypatch.setattr(consumer, "ClickHouse", lambda: clickhouse)
    monkeypatch.setattr(consumer, "prune_delivery_records", Mock())
    monkeypatch.setattr(consumer, "receipts_for", Mock(return_value={}))
    monkeypatch.setattr(consumer, "save_ping", Mock(return_value="inserted"))
    monkeypatch.setattr(consumer, "canonical_row", Mock(return_value={"probe_id": 1}))
    monkeypatch.setattr(consumer, "write_receipts", write_receipts)

    with pytest.raises(RuntimeError, match="ClickHouse unavailable"):
        consumer.run_consumer(Mock(), max_messages=1)

    write_receipts.assert_not_called()
    broker.commit.assert_not_called()
    broker.close.assert_called_once()


@pytest.mark.parametrize("payload, reason", [(b"not-json", "ValidationError"), (None, "ValidationError")])
def test_invalid_or_unsupported_messages_are_quarantined(payload, reason, envelopes, monkeypatch):
    live, _ = envelopes
    message = Mock()
    message.error.return_value = None
    message.key.return_value = live.key
    incompatible = json.loads(live.model_dump_json())
    incompatible["schema_version"] = 2
    message.value.return_value = payload if payload is not None else json.dumps(incompatible).encode()
    quarantine = Mock()
    monkeypatch.setattr(consumer, "quarantine", quarantine)
    engine, projection = Mock(), Mock()

    consumer.process_batch(engine, projection, [message])

    quarantine.assert_called_once_with(engine, message, f"Invalid Kafka ping envelope ({reason}).")
    projection.insert.assert_called_once_with([])
