# ProbeNet demonstration

[Watch the narrated clean-room demonstration (4:39, MP4)](../evidence/m8/probenet-demo.mp4)

## Walkthrough

1. **Trace live input.** Start the streaming profile and collector. Follow a public RIPE Atlas ping through its Kafka envelope to a canonical observation. In Streamlit, select its measurement and probe and show the stored event time.
2. **Investigate.** Show the latency and packet-loss denominators. Open the probe and geography views to identify the participating cohort. Use the documented evidence view and explain the sample eligibility rules.
3. **Run a bounded historical interval.** In Airflow, trigger `probenet_batch` for measurement `1001`, probe `72`, from `2026-11-01T12:00:00Z` to `2026-11-01T12:15:00Z`. Inspect the interval manifest and passing dbt build. Rerun the same scope and compare the canonical counts.
4. **Recover.** Stop the consumer after the sink write and before the offset commit in the isolated demo project. Restart the same group, verify unchanged canonical counts for the replayed batch, and show zero lag once the input drains.
5. **Close with limits.** Explain the difference between retained Kafka replay and public source coverage. Show the verified Parquet snapshot and the independent PostgreSQL and ClickHouse health indicators.

Use the [M6 runbook](m6_streaming.md) for streamed backfill, archive restore and consumer recovery. Use the [M7 runbook](m7_investigation.md) to interpret cohort and health evidence and the [release checklist](release_acceptance.md) to reproduce the test environment.

## Reproduce the crash boundary

Use only the isolated demo project described in [release acceptance](release_acceptance.md#repeat-the-isolated-setup). Initialize an empty Kafka topic, leave the consumer stopped, and run the live collector in Kafka mode briefly to create a backlog. The observer below deliberately exits after the first durable batch. Start it with the normal group for that isolated topic.

```bash
uv run --locked python - <<'PY'
import os

from probenet.storage.database import get_engine
from probenet.streaming.consumer import run_consumer


def stop_after_write(messages):
    print(f"Sink writes completed for {len(messages)} messages", flush=True)
    os._exit(75)


run_consumer(get_engine(), max_messages=64, on_durable=stop_after_write)
PY
uv run --locked python -m probenet.streaming status
uv run --locked python -m probenet.streaming consume
```

Compare the committed offset and the PostgreSQL fact count before interrupting, after exit code 75, and after consuming the same batch. Once the group drains its backlog, the lag should be zero. For a full retained replay, start a separate group against the same isolated topic and compare the PostgreSQL and ClickHouse logical counts again.

## Screenshots

![Live ProbeNet network performance from the clean-room run](../evidence/m8/investigation.jpg)

![ProbeNet Kafka lag and matched Parquet archive from the clean-room run](../evidence/m8/pipeline-health.jpg)
