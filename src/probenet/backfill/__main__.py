"""Operator commands for historical imports and gap reconciliation."""

import argparse
import json

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from probenet.backfill.importer import DEFAULT_CHUNKS, backfill, reconcile_gap
from probenet.backfill.rest_client import parse_utc
from probenet.storage.collection_gaps import GAP_FIELDS, get_gap
from probenet.storage.database import get_engine
from probenet.storage.interval_manifest import list_attempts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="Import or resume a historical window.")
    run.add_argument("--measurement", required=True, type=int)
    run.add_argument("--start", required=True)
    run.add_argument("--stop", required=True)
    run.add_argument("--probe-id", action="append", type=int, default=[])
    run.add_argument("--max-chunks", type=int, default=DEFAULT_CHUNKS)
    run.add_argument("--rerun", action="store_true", help="Replay completed chunks.")

    status = commands.add_parser("status", help="Inspect attempts and collection gaps.")
    scope = status.add_mutually_exclusive_group(required=True)
    scope.add_argument("--measurement", type=int)
    scope.add_argument("--gap", type=int)
    status.add_argument(
        "--limit", type=int, default=20, choices=range(1, 101), metavar="1..100"
    )

    reconcile = commands.add_parser(
        "reconcile", help="Check a closed collection gap using REST."
    )
    reconcile.add_argument("--gap", type=int, required=True)
    reconcile.add_argument("--max-chunks", type=int, default=DEFAULT_CHUNKS)
    reconcile.add_argument(
        "--recheck",
        action="store_true",
        help="Retry empty or conflicted source chunks.",
    )

    args = parser.parse_args()
    engine = None
    try:
        engine = get_engine()
        if args.command == "run":
            output = backfill(
                engine,
                args.measurement,
                parse_utc(args.start),
                parse_utc(args.stop),
                probe_ids=args.probe_id,
                max_chunks=args.max_chunks,
                rerun=args.rerun,
            )
        elif args.command == "reconcile":
            output = reconcile_gap(
                engine, args.gap, max_chunks=args.max_chunks, recheck=args.recheck
            )
        elif args.gap is not None:
            output = get_gap(engine, args.gap)
        else:
            with engine.connect() as connection:
                gaps = connection.execute(
                    text(f"""
                        SELECT {GAP_FIELDS} FROM collection_gaps
                        WHERE measurement_id = :measurement_id ORDER BY id DESC LIMIT :limit
                    """),
                    {"measurement_id": args.measurement, "limit": args.limit},
                ).mappings()
                output = {
                    "attempts": list_attempts(engine, args.measurement, args.limit),
                    "gaps": [dict(row) for row in gaps],
                }
        print(json.dumps(output, indent=2, default=str))
    except KeyboardInterrupt:
        parser.exit(
            130, "Backfill interrupted. Use status to inspect its checkpoint.\n"
        )
    except KeyError as exc:
        parser.exit(1, f"Missing configuration {exc}. Check your local .env.\n")
    except SQLAlchemyError:
        parser.exit(
            1, "PostgreSQL operation failed. Check the service and migration state.\n"
        )
    except (ValueError, RuntimeError) as exc:
        parser.exit(1, f"{exc}\n")
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    main()
