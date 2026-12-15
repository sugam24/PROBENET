# M3 historical import and reconciliation

## Operator workflow

Start PostgreSQL and apply the latest migration. Use the same measurement, UTC bounds and probe filter when continuing an import.

```bash
docker compose --profile storage up -d --wait db
uv run alembic upgrade head
uv run python -m probenet.backfill run --measurement 1001 --start 2026-11-01T12:00:00Z --stop 2026-11-01T12:00:20Z
uv run python -m probenet.backfill status --measurement 1001
```

A manual run accepts up to 24 hours per window and processes at most 12 new five-minute chunks by default. Use `--max-chunks` to set a per-invocation limit from 1 to 48. Chunks use half-open UTC bounds and adjacent requests overlap by up to 15 seconds. The last chunk can be shorter. A repeated run skips successful chunks with their exact scope. Use `--rerun` to deliberately replay a window that fits within the chunk limit.

One backfill worker per measurement can hold the PostgreSQL advisory lock. After a crash, a new worker acquires the lock, marks abandoned attempts as incomplete, and starts a new attempt for unfinished chunks. Previously committed pings remain in PostgreSQL. Canonical identity makes reprocessing them safe and payload changes remain in the conflict audit. A hard crash may leave the interrupted attempt without final counters.

Run the collector and refresh the dashboard to see suspected gaps. The collector looks back conservatively when it disconnects or receives a RIPE Atlas dropped-results warning. An acknowledged subscription closes an open disconnect window. The warning can affect any measurement on that connection, so ProbeNet records a suspected window for each subscription. The dashboard prioritizes open and unresolved gaps. [RIPE Atlas Streaming API](https://atlas.ripe.net/docs/apis/streaming-api/)

Inspect a closed gap by replacing `GAP_ID` with an ID from the status command. Repeated reconciliation continues unfinished chunks. Add `--recheck` to revisit empty or conflicted chunks.

```bash
uv run python -m probenet.backfill reconcile --gap GAP_ID
uv run python -m probenet.backfill status --gap GAP_ID
```

## What the status means

| Status or count | Meaning |
| --- | --- |
| `checkpoint_reached` | Every requested chunk through this checkpoint finished retrieval and downstream writes. |
| `source_checked` | The observed REST response for each gap chunk contained observations, all chunks finished, and the latest attempts had no conflicts or rejected results. |
| `unresolved` | The gap has no successful check yet, or the report describes unfinished chunks, empty responses, errors or conflicts. |
| Recovered observations | Canonical observations within the gap that this gap's attempts actually inserted, including insertions from earlier attempts. |
| Duplicate observations | Identical records already in canonical storage. The count can include repeated observations from adjacent request overlap. |
| Probe count | Distinct probes in the chunk's own bounds. It measures the observed response. |
| Source completeness | Unknown. Late responses and observations absent from the REST response may still be missing from storage. |

An empty HTTP 200 response can complete a chunk's checkpoint while keeping its gap unresolved. Backfilled rows appear in event-time analytics. Live freshness and continuity use live receipts only. Suspected windows rely on collector signals and approximate bounds. A hard collector crash can occur before it records a gap.

## Verification on 2026-12-15

- **Real replay.** Measurement 1001, 2026-11-01 from 12:00:00 to 12:00:20 UTC. Attempt 15 inserted 1,198 canonical observations. Replay attempt 37 found 1,198 exact duplicates and inserted zero. Both responses returned 49 records at the exclusive stop boundary, which were skipped. The independent hourly SQL returned the same counts, 3,587 packets sent, 3,510 received, 44.08 ms mean observation RTT, and 0.0215 packet-weighted loss before and after replay.
- **Controlled interruption against PostgreSQL.** The integration check interrupts the second chunk after a write, then resumes the same window. A separately abandoned running attempt is marked incomplete. The completed first chunk is reused, the previous writes deduplicate, and a full replay preserves counts and reference aggregates.
- **Gap detection and visibility.** The collector test delivers a documented dropped-result warning and checks that the suspected windows are recorded. PostgreSQL integration verifies closing disconnect windows, reporting an empty source response as unresolved, rechecking with returned observations, and keeping historical writes out of live freshness. The API lists unresolved windows ahead of checked windows.
- **Real gap drill.** Gap 7 was deliberately recorded for measurement 1001 from 12:00:20 to 12:00:35 UTC on 2026-11-01. The reconciliation fetched public RIPE Atlas history and recovered 925 canonical observations. Both the terminal status and a Streamlit rendering check showed the result. The report shows `source_checked`, with zero conflicts or rejections and source completeness `unknown`.
- **Full local smoke check.** Loaded the measurement catalog into the local database, then verified 1,267 recently stored live observations during a short collector run. FastAPI reported fresh live ingestion and served the analytics and gap endpoints. Streamlit rendered gap 7 from the real API. The combined unit and PostgreSQL suite passed 63 checks, including rejection of HTTP partial content.

Run the repeatable checks against a migrated local PostgreSQL database.

```bash
uv run pytest -q tests/unit tests/integration/check_interval_manifest.py tests/integration/check_backfill.py
uv run ruff check src tests
```
