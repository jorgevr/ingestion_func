"""Replay dataset-available events from bronze (read-only; emits only).

Examples:
    python scripts/replay_from_bronze.py --site 9068 --site 2105            # dry run
    python scripts/replay_from_bronze.py --all --emit --output report.json

Exit status is non-zero if any bronze object could not be resolved or any
emit failed.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.adls_store import AdlsStore  # noqa: E402
from src.config import load_historical_config  # noqa: E402
from src.file_tracking_store import FileTrackingStore  # noqa: E402
from src.replay import (  # noqa: E402
    AdlsBronzeSource,
    TableTrackingSource,
    make_emitter,
    run_replay,
    storage_connection_string,
)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--site", type=int, action="append", default=[], help="repeatable")
    p.add_argument("--all", action="store_true", help="replay every site in bronze")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run", dest="emit", action="store_false", help="default: send nothing"
    )
    mode.add_argument("--emit", dest="emit", action="store_true", help="send events")
    p.set_defaults(emit=False)
    p.add_argument("--limit", type=int, help="max events to emit / would emit")
    p.add_argument("--output", type=Path, help="write a JSON report here")
    return p


async def amain(args: argparse.Namespace) -> int:
    config = load_historical_config()
    conn = storage_connection_string()
    async with (
        AdlsStore(
            account_url=config.data_storage_account_url,
            container_name=config.bronze_container,
            connection_string=conn,
        ) as adls,
        FileTrackingStore(
            table_name=config.file_tracking_table_name,
            table_service_uri=config.table_storage_uri,
            connection_string=conn,
        ) as tracker,
    ):
        bronze = AdlsBronzeSource(adls, config.bronze_container)
        tracking = TableTrackingSource(tracker, bronze)
        sites = None if args.all else args.site
        if args.emit:
            async with make_emitter(config) as emitter:
                report = await run_replay(
                    bronze=bronze,
                    tracking=tracking,
                    emitter=emitter,
                    config=config,
                    site_ids=sites,
                    dry_run=False,
                    limit=args.limit,
                )
        else:
            report = await run_replay(
                bronze=bronze,
                tracking=tracking,
                emitter=None,
                config=config,
                site_ids=sites,
                dry_run=True,
                limit=args.limit,
            )
    print(report.summary())
    if args.output:
        args.output.write_text(json.dumps(report.to_dict(), indent=2), encoding="utf-8")
    return 1 if report.failed else 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if bool(args.site) == bool(args.all):
        parser.error("give exactly one of --site <id> (repeatable) or --all")
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be >= 1")
    return asyncio.run(amain(args))


if __name__ == "__main__":
    sys.exit(main())
