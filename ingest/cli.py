"""Command line entry point: python -m ingest.cli --config sources.json --db data.duckdb"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from .client import Fetcher
from .config import load_sources
from .pipeline import run_all
from .store import Store


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Incrementally load REST API data into DuckDB.")
    ap.add_argument("--config", required=True, help="JSON file listing the sources")
    ap.add_argument("--db", default="data.duckdb", help="DuckDB file (default: data.duckdb)")
    ap.add_argument("--only", nargs="*", help="run only these source names")
    ap.add_argument("--full-refresh", action="store_true", help="ignore saved watermarks")
    ap.add_argument("--parquet-dir", help="also export each table to Parquet here")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING,
                        format="%(asctime)s %(levelname)s %(message)s")
    sources = load_sources(args.config)
    if args.only:
        unknown = set(args.only) - {s.name for s in sources}
        if unknown:
            ap.error(f"unknown source(s): {', '.join(sorted(unknown))}")
        sources = [s for s in sources if s.name in args.only]

    store = Store(args.db)
    results = run_all(sources, store, Fetcher(), args.full_refresh)

    print(f"{'source':<20}{'fetched':>9}{'loaded':>9}  watermark / error")
    for r in results:
        tail = f"ERROR: {r.error}" if r.error else (r.watermark or "-")
        print(f"{r.source:<20}{r.fetched:>9}{r.loaded:>9}  {tail}")

    if args.parquet_dir:
        out = Path(args.parquet_dir)
        out.mkdir(parents=True, exist_ok=True)
        for r in results:
            if not r.error and r.loaded:
                store.export_parquet(r.source, str(out / f"{r.source}.parquet"))

    return 1 if any(r.error for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
