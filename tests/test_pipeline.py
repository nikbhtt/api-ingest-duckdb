import json

import pytest
import requests
import responses

from ingest.client import Fetcher
from ingest.config import Pagination, Source, load_sources
from ingest.pipeline import run_all, run_source
from ingest.store import Store

URL = "https://api.example.com/items"


def fetcher():
    return Fetcher(sleep=lambda s: None)


@responses.activate
def test_page_pagination_stops_on_short_page():
    for page, ids in [(1, [1, 2]), (2, [3, 4]), (3, [5])]:
        responses.get(URL, json=[{"id": i} for i in ids],
                      match=[responses.matchers.query_param_matcher({"page": str(page), "per_page": "2"})])
    src = Source("items", URL, ["id"], pagination=Pagination(type="page", page_size=2))
    assert [r["id"] for r in fetcher().records(src)] == [1, 2, 3, 4, 5]


@responses.activate
def test_cursor_pagination_and_nested_records():
    responses.get(URL, json={"data": {"items": [{"id": 1}]}, "meta": {"next": "abc"}},
                  match=[responses.matchers.query_param_matcher({})])
    responses.get(URL, json={"data": {"items": [{"id": 2}]}, "meta": {"next": None}},
                  match=[responses.matchers.query_param_matcher({"cursor": "abc"})])
    src = Source("items", URL, ["id"], records_path="data.items",
                 pagination=Pagination(type="cursor", cursor_path="meta.next"))
    assert [r["id"] for r in fetcher().records(src)] == [1, 2]


@responses.activate
def test_retries_on_429_and_500_then_succeeds():
    responses.get(URL, status=429, headers={"Retry-After": "1"})
    responses.get(URL, status=500)
    responses.get(URL, json=[{"id": 1}])
    f = fetcher()
    assert list(f.records(Source("items", URL, ["id"]))) == [{"id": 1}]
    assert f.requests_made == 3


@responses.activate
def test_gives_up_after_max_retries():
    for _ in range(3):
        responses.get(URL, status=503)
    with pytest.raises(requests.HTTPError):
        list(Fetcher(max_retries=2, sleep=lambda s: None).records(Source("items", URL, ["id"])))


def test_upsert_replaces_existing_rows_and_adds_new_columns():
    store = Store()
    src = Source("items", URL, ["id"])
    store.upsert(src, [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}])
    store.upsert(src, [{"id": 2, "name": "B"}, {"id": 2, "name": "B2"}, {"id": 3, "name": "c", "price": 9.5}])
    rows = store.con.execute('SELECT id, name, price FROM items ORDER BY id').fetchall()
    assert rows == [("1", "a", None), ("2", "B2", None), ("3", "c", "9.5")]
    raw = json.loads(store.con.execute("SELECT _raw FROM items WHERE id = '2'").fetchone()[0])
    assert raw == {"id": 2, "name": "B2"}


def test_upsert_rejects_missing_primary_key():
    with pytest.raises(ValueError, match="missing primary key"):
        Store().upsert(Source("items", URL, ["id"]), [{"name": "no id"}])


@responses.activate
def test_incremental_run_uses_watermark_and_only_loads_changes():
    store = Store()
    src = Source("items", URL, ["id"], updated_field="updated_at", updated_param="updated_since")
    responses.get(URL, json=[{"id": 1, "updated_at": "2026-01-01"}, {"id": 2, "updated_at": "2026-01-03"}],
                  match=[responses.matchers.query_param_matcher({})])
    first = run_source(src, store, fetcher())
    assert (first.loaded, first.watermark) == (2, "2026-01-03")

    responses.get(URL, json=[{"id": 2, "updated_at": "2026-01-05"}],
                  match=[responses.matchers.query_param_matcher({"updated_since": "2026-01-03"})])
    second = run_source(src, store, fetcher())
    assert (second.loaded, second.watermark) == (1, "2026-01-05")
    assert store.count("items") == 2


@responses.activate
def test_client_side_filter_when_api_cannot_filter():
    store = Store()
    src = Source("items", URL, ["id"], updated_field="updated_at")
    data = [{"id": 1, "updated_at": "2026-01-01"}, {"id": 2, "updated_at": "2026-01-03"}]
    responses.get(URL, json=data)
    responses.get(URL, json=data)
    run_source(src, store, fetcher())
    again = run_source(src, store, fetcher())
    assert again.fetched == 0 and again.watermark == "2026-01-03"


@responses.activate
def test_one_failing_source_does_not_stop_others():
    responses.get(URL, status=404)
    responses.get("https://api.example.com/ok", json=[{"id": 1}])
    store = Store()
    results = run_all([Source("broken", URL, ["id"]), Source("ok", "https://api.example.com/ok", ["id"])],
                      store, fetcher())
    assert results[0].error and not results[1].error
    assert store.count("ok") == 1


def test_config_validation(tmp_path):
    p = tmp_path / "s.json"
    p.write_text(json.dumps({"sources": [{"name": "bad-name", "url": URL, "primary_key": "id"}]}))
    with pytest.raises(ValueError, match="identifier"):
        load_sources(p)
    p.write_text(json.dumps({"sources": [{"name": "a", "url": URL, "primary_key": ["id", "v"],
                                          "pagination": {"type": "page", "page_size": 50}}]}))
    (s,) = load_sources(p)
    assert s.primary_key == ["id", "v"] and s.pagination.page_size == 50
