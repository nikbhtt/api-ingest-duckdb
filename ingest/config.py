"""Source definitions loaded from a JSON file."""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Pagination:
    # "page": ?page=N&per_page=M, stop when a page comes back short or empty.
    # "cursor": follow a cursor value found at `cursor_path` in each response.
    # "none": a single request.
    type: str = "none"
    page_param: str = "page"
    size_param: str = "per_page"
    page_size: int = 100
    start_page: int = 1
    cursor_param: str = "cursor"
    cursor_path: str = "next_cursor"


@dataclass
class Source:
    name: str
    url: str
    primary_key: list[str]
    records_path: str = ""  # dotted path to the list of records, "" = response is the list
    updated_field: str | None = None  # enables incremental loads
    updated_param: str | None = None  # query param that filters by updated_field on the server
    params: dict = field(default_factory=dict)
    headers: dict = field(default_factory=dict)
    pagination: Pagination = field(default_factory=Pagination)

    @classmethod
    def from_dict(cls, d: dict) -> "Source":
        d = dict(d)
        pk = d.pop("primary_key")
        pag = Pagination(**d.pop("pagination", {}))
        return cls(primary_key=[pk] if isinstance(pk, str) else list(pk), pagination=pag, **d)


def load_sources(path: str | Path) -> list[Source]:
    raw = json.loads(Path(path).read_text())
    sources = [Source.from_dict(s) for s in raw["sources"]]
    names = [s.name for s in sources]
    if len(names) != len(set(names)):
        raise ValueError("source names must be unique")
    for s in sources:
        if not s.name.isidentifier():
            raise ValueError(f"source name {s.name!r} must be a valid identifier (it becomes a table name)")
    return sources
