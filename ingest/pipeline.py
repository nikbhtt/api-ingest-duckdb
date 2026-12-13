"""Run one or more sources end to end."""
from __future__ import annotations

import logging
from dataclasses import dataclass

from .client import Fetcher
from .config import Source
from .store import Store

log = logging.getLogger(__name__)


@dataclass
class RunResult:
    source: str
    fetched: int
    loaded: int
    watermark: str | None
    error: str | None = None


def run_source(source: Source, store: Store, fetcher: Fetcher, full_refresh: bool = False) -> RunResult:
    since = None if full_refresh else store.watermark(source.name)
    records = list(fetcher.records(source, since=since))

    # If the API can't filter by date, filter here so reruns only touch changed rows.
    if since and source.updated_field and not source.updated_param:
        records = [r for r in records if str(r.get(source.updated_field, "")) > since]

    loaded = store.upsert(source, records)
    watermark = since
    if source.updated_field:
        seen = [str(r[source.updated_field]) for r in records if r.get(source.updated_field) is not None]
        if seen:
            watermark = max(seen + ([since] if since else []))
    store.save_state(source.name, watermark, loaded)
    log.info("%s: fetched %d, loaded %d, watermark %s", source.name, len(records), loaded, watermark)
    return RunResult(source.name, len(records), loaded, watermark)


def run_all(sources: list[Source], store: Store, fetcher: Fetcher, full_refresh: bool = False) -> list[RunResult]:
    """Run every source; one failing source does not stop the others."""
    results = []
    for s in sources:
        try:
            results.append(run_source(s, store, fetcher, full_refresh))
        except Exception as exc:  # reported, and the CLI exits non-zero
            log.error("%s failed: %s", s.name, exc)
            results.append(RunResult(s.name, 0, 0, store.watermark(s.name), error=str(exc)))
    return results
