"""HTTP fetching with retries, backoff and pagination."""
from __future__ import annotations

import logging
import time
from typing import Iterator

import requests

from .config import Source

log = logging.getLogger(__name__)

RETRY_STATUS = {429, 500, 502, 503, 504}


def dig(obj, path: str):
    """Follow a dotted path like 'data.items' into nested dicts."""
    if not path:
        return obj
    for part in path.split("."):
        if obj is None:
            return None
        obj = obj.get(part) if isinstance(obj, dict) else None
    return obj


class Fetcher:
    def __init__(self, session: requests.Session | None = None, max_retries: int = 4,
                 backoff: float = 0.5, timeout: float = 30, sleep=time.sleep):
        self.session = session or requests.Session()
        self.max_retries = max_retries
        self.backoff = backoff
        self.timeout = timeout
        self.sleep = sleep
        self.requests_made = 0

    def get_json(self, url: str, params: dict, headers: dict):
        for attempt in range(self.max_retries + 1):
            self.requests_made += 1
            try:
                resp = self.session.get(url, params=params, headers=headers, timeout=self.timeout)
            except (requests.ConnectionError, requests.Timeout) as exc:
                if attempt == self.max_retries:
                    raise
                wait = self.backoff * 2 ** attempt
                log.warning("network error %s, retrying in %.1fs", exc, wait)
                self.sleep(wait)
                continue
            if resp.status_code in RETRY_STATUS and attempt < self.max_retries:
                retry_after = resp.headers.get("Retry-After")
                wait = float(retry_after) if retry_after and retry_after.isdigit() else self.backoff * 2 ** attempt
                log.warning("HTTP %s from %s, retrying in %.1fs", resp.status_code, url, wait)
                self.sleep(wait)
                continue
            resp.raise_for_status()
            return resp.json()
        raise RuntimeError("unreachable")

    def records(self, source: Source, since: str | None = None) -> Iterator[dict]:
        params = dict(source.params)
        if since and source.updated_param:
            params[source.updated_param] = since
        pag = source.pagination

        if pag.type == "none":
            yield from self._extract(source, self.get_json(source.url, params, source.headers))
            return

        if pag.type == "page":
            page = pag.start_page
            while True:
                p = {**params, pag.page_param: page, pag.size_param: pag.page_size}
                batch = self._extract(source, self.get_json(source.url, p, source.headers))
                yield from batch
                if len(batch) < pag.page_size:
                    return
                page += 1

        if pag.type == "cursor":
            cursor = None
            while True:
                p = dict(params)
                if cursor:
                    p[pag.cursor_param] = cursor
                body = self.get_json(source.url, p, source.headers)
                yield from self._extract(source, body)
                cursor = dig(body, pag.cursor_path)
                if not cursor:
                    return
            return

        raise ValueError(f"unknown pagination type {pag.type!r}")

    @staticmethod
    def _extract(source: Source, body) -> list[dict]:
        recs = dig(body, source.records_path)
        if recs is None:
            return []
        if not isinstance(recs, list):
            raise ValueError(f"{source.name}: expected a list at {source.records_path or 'top level'!r}")
        return recs
