
import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic

from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from probenet.collectors.metrics import CollectorMetrics
from probenet.collectors.raw_capture import RawCaptureWriter
from probenet.contracts.atlas import AtlasPingResult
from probenet.storage.collection_gaps import close_gaps, open_gaps, record_warning
from probenet.storage.database import get_engine
from probenet.storage.ping_repository import (
    PayloadConflictError,
    save_ping,
)
from probenet.streaming.envelope import make_envelope
from probenet.streaming.kafka import Publisher, kafka_enabled
from probenet.transforms.ping import normalize_ping

STREAM_URL = "wss://atlas-stream.ripe.net/stream/?client=probenet"
CONFIG_PATH = Path("config/measurements.json")

QUEUE_MAXSIZE = 1000
METRICS_INTERVAL_SECONDS = 10
RECONNECT_INITIAL_DELAY = 1
RECONNECT_MAX_DELAY = 30
CONNECT_TIMEOUT = 15
STABLE_CONNECTION_SECONDS = 60

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
)
logger = logging.getLogger("probenet.collector")


def log_event(event: str, **fields):
    """Write a structured JSON log entry."""
    record = {
        "time": datetime.now(timezone.utc).isoformat(),
        "event": event,
        **fields,
    }
    logger.info(json.dumps(record))


async def record_gap(write, engine, measurement_ids, *args):
    try:
        await asyncio.to_thread(write, engine, measurement_ids, *args)
    except SQLAlchemyError as exc:
        log_event("gap_tracking_error", operation=write.__name__, error_type=type(exc).__name__)


def load_measurements() -> list[int]:
    """Load measurement IDs from configuration."""
    with CONFIG_PATH.open(encoding="utf-8") as file:
        config = json.load(file)

    return config["measurement_ids"]


def create_capture_writer():
    """Create an optional raw capture writer."""
    enabled = os.getenv("PROBENET_CAPTURE_ENABLED", "false").lower()

    if enabled != "true":
        return None

    path = Path(
        os.getenv(
            "PROBENET_CAPTURE_PATH",
            "data/raw/live_capture.jsonl",
        )
    )

    max_events = int(
        os.getenv("PROBENET_CAPTURE_MAX_EVENTS", "1000")
    )

    if path.exists():
        raise FileExistsError(
            f"Capture file already exists: {path}"
        )

    return RawCaptureWriter(path=path, max_events=max_events)


async def read_messages(
    websocket,
    queue: asyncio.Queue,
    capture_writer=None,
    metrics=None,
):
    """Receive, optionally capture, and enqueue WebSocket messages."""
    async for raw_message in websocket:
        received_at = datetime.now(timezone.utc)

        if capture_writer is not None:
            capture_writer.write(raw_message, received_at)

        await queue.put((raw_message, received_at))

        if metrics is not None:
            metrics.record_received(queue.qsize())


async def process_messages(
    queue: asyncio.Queue,
    metrics=None,
    engine=None,
    measurement_ids=(),
):
    """Validate queued observations and deliver them to the active sink."""
    publisher = Publisher() if kafka_enabled() else None
    while True:
        raw_message, received_at = await queue.get()

        try:
            try:
                message = json.loads(raw_message)

                if not isinstance(message, list) or len(message) != 2:
                    if metrics is not None:
                        metrics.record_invalid()

                    log_event(
                        "unexpected_message",
                        message_type="unknown",
                    )
                    continue

                event_type, payload = message

                if event_type != "atlas_result":
                    if metrics is not None:
                        metrics.record_control()

                    if (
                        measurement_ids and event_type == "atlas_error"
                        and isinstance(payload, dict) and payload.get("code") == "warning"
                    ):
                        await record_gap(record_warning, engine, measurement_ids, received_at)
                    elif event_type == "atlas_subscribed" and isinstance(payload, dict):
                        subscribed_measurement = payload.get("msm")
                        if subscribed_measurement in measurement_ids:
                            await record_gap(close_gaps, engine, [subscribed_measurement])

                    log_event(
                        "control_message",
                        event_type=event_type,
                    )
                    continue

                source = AtlasPingResult.model_validate(payload)
                normalized = normalize_ping(source, received_at)

            except (json.JSONDecodeError, ValidationError, ValueError) as exc:
                if metrics is not None:
                    metrics.record_invalid()

                log_event(
                    "invalid_message",
                    error_type=type(exc).__name__,
                )
                continue

            if metrics is not None:
                metrics.record_ping()

            try:
                if publisher is None:
                    result = await asyncio.to_thread(save_ping, engine, source, normalized)
                else:
                    event = make_envelope(source, normalized)
                    await asyncio.to_thread(publisher.send, [event])
                    result = "kafka_acknowledged"

            except PayloadConflictError:
                if metrics is not None:
                    metrics.record_conflict()

                log_event(
                    "ping_conflict_recorded",
                    measurement_id=normalized.measurement_id,
                    probe_id=normalized.probe_id,
                    event_time=normalized.event_time.isoformat(),
                )
                continue

            except Exception as exc:
                if metrics is not None:
                    metrics.record_storage_error()

                log_event(
                    "storage_error",
                    measurement_id=normalized.measurement_id,
                    probe_id=normalized.probe_id,
                    error_type=type(exc).__name__,
                )
                raise

            if metrics is not None:
                metrics.record_storage_result(result)

        finally:
            queue.task_done()


async def report_metrics(
    queue: asyncio.Queue,
    metrics: CollectorMetrics,
):
    """Periodically publish collector health metrics."""
    while True:
        await asyncio.sleep(METRICS_INTERVAL_SECONDS)

        log_event(
            "collector_metrics",
            **metrics.snapshot(queue.qsize()),
        )




async def run_pipeline(
    websocket,
    queue: asyncio.Queue,
    capture_writer=None,
    metrics=None,
    engine=None,
    measurement_ids=(),
):
    """Run producer and consumer with controlled shutdown."""

    consumer = asyncio.create_task(
        process_messages(queue, metrics, engine, measurement_ids)
    )

    producer = asyncio.create_task(
        read_messages(
            websocket,
            queue,
            capture_writer,
            metrics,
        )
    )

    reporter = None

    if metrics is not None:
        reporter = asyncio.create_task(
            report_metrics(queue, metrics)
        )

    try:
        done, _ = await asyncio.wait(
            {producer, consumer},
            return_when=asyncio.FIRST_COMPLETED,
        )

        if consumer in done:
            await consumer
            raise RuntimeError("Consumer stopped unexpectedly")

        await producer

        drain = asyncio.create_task(queue.join())

        try:
            done, _ = await asyncio.wait(
                {drain, consumer},
                return_when=asyncio.FIRST_COMPLETED,
            )

            if consumer in done:
                await consumer
                raise RuntimeError("Consumer stopped during queue drain")

            await drain
        finally:
            if not drain.done():
                drain.cancel()
                await asyncio.gather(drain, return_exceptions=True)

    finally:
        # Stop the producer first, so no more messages enter the queue.
        if not producer.done():
            producer.cancel()

        await asyncio.gather(
            producer,
            return_exceptions=True,
        )

        # On ordinary shutdown, allow queued messages to finish.
        if not consumer.done():
            try:
                await asyncio.wait_for(queue.join(), timeout=15)
            except asyncio.TimeoutError:
                log_event(
                    "shutdown_drain_timeout",
                    pending_messages=queue.qsize(),
                )

        # Stop processing only after draining or timeout.
        if not consumer.done():
            consumer.cancel()

        tasks = [consumer]

        if reporter is not None:
            reporter.cancel()
            tasks.append(reporter)

        await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

        if metrics is not None:
            log_event(
                "collector_metrics_final",
                **metrics.snapshot(queue.qsize()),
            )


async def collect():
    """Keep the RIPE Atlas collector running across disconnections."""
    measurement_ids = load_measurements()
    retry_delay = RECONNECT_INITIAL_DELAY
    capture_writer = create_capture_writer()
    metrics = CollectorMetrics()
    engine = get_engine()

    try:
        while True:
            connected_at = None

            try:
                queue = asyncio.Queue(maxsize=QUEUE_MAXSIZE)

                async with connect(
                    STREAM_URL,
                    open_timeout=CONNECT_TIMEOUT,
                ) as websocket:
                    connected_at = monotonic()

                    log_event(
                        "connected",
                        measurements=measurement_ids,
                    )

                    for measurement_id in measurement_ids:
                        subscription = [
                            "atlas_subscribe",
                            {
                                "streamType": "result",
                                "msm": measurement_id,
                            },
                        ]

                        await websocket.send(
                            json.dumps(subscription)
                        )

                        log_event(
                            "subscription_sent",
                            measurement_id=measurement_id,
                        )

                    await run_pipeline(
                        websocket,
                        queue,
                        capture_writer,
                        metrics,
                        engine,
                        measurement_ids,
                    )

                    log_event(
                        "connection_closed",
                        reason="stream_ended",
                    )

            except (OSError, ConnectionClosed) as exc:
                log_event(
                    "connection_error",
                    error_type=type(exc).__name__,
                    retry_delay_seconds=retry_delay,
                )

            except Exception as exc:
                log_event(
                    "collector_failed",
                    error_type=type(exc).__name__,
                )
                await record_gap(open_gaps, engine, measurement_ids, "collector_failed")
                raise

            finally:
                if (
                    connected_at is not None
                    and monotonic() - connected_at
                    >= STABLE_CONNECTION_SECONDS
                ):
                    retry_delay = RECONNECT_INITIAL_DELAY

            await record_gap(open_gaps, engine, measurement_ids, "stream_disconnect")
            log_event(
                "reconnecting",
                delay_seconds=retry_delay,
            )

            await asyncio.sleep(retry_delay)

            retry_delay = min(
                retry_delay * 2,
                RECONNECT_MAX_DELAY,
            )

    except asyncio.CancelledError:
        await record_gap(open_gaps, engine, measurement_ids, "collector_stopped")
        raise
    finally:
        await asyncio.to_thread(engine.dispose)


if __name__ == "__main__":
    try:
        asyncio.run(collect())
    except KeyboardInterrupt:
        print("\nCollector stopped.")
