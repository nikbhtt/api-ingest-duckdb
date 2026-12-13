# api-ingest-duckdb

![tests](https://github.com/nikbhtt/api-ingest-duckdb/actions/workflows/tests.yml/badge.svg)

A small, dependable way to pull data from REST APIs into DuckDB on a schedule.

You describe each API in a JSON file. The tool fetches every page, retries when the API is slow or rate-limits you, upserts rows by primary key so reruns never create duplicates, and remembers a watermark so the next run only loads what changed. One broken source doesn't stop the others, and the CLI exits with code 1 so your scheduler or CI notices.

## Features

- **Pagination:** page-number, cursor, or a single request
- **Retries:** exponential backoff on 429/5xx and network errors, and it honours `Retry-After`
- **Incremental loads:** server-side (`updated_since=` style params) or client-side filtering by an `updated_at` field
- **Idempotent upserts:** single or composite primary keys, with the last record winning inside a batch
- **Schema drift:** new fields become new columns automatically. The full original record is kept in a `_raw` JSON column.
- **Parquet export:** for each table, with `--parquet-dir`
- **Run state:** stored in `_ingest_state` (watermark, last run, rows loaded)

## Quick start

```bash
pip install -r requirements.txt
python -m ingest.cli --config examples/sources.json --db data.duckdb --parquet-dir out -v
```

```
source               fetched   loaded  watermark / error
posts                    100      100  -
users                     10       10  -
```

Query the result:

```bash
duckdb data.duckdb "select id, title from posts limit 5"
```

## Configuring a source

```json
{
  "name": "orders",
  "url": "https://api.example.com/v1/orders",
  "primary_key": ["order_id"],
  "records_path": "data.items",
  "updated_field": "updated_at",
  "updated_param": "updated_since",
  "headers": {"Accept": "application/json"},
  "pagination": {"type": "cursor", "cursor_param": "cursor", "cursor_path": "meta.next_cursor"}
}
```

| Field | Meaning |
|---|---|
| `name` | Table name in DuckDB (must be a valid identifier) |
| `primary_key` | Field or list of fields used for upserts |
| `records_path` | Dotted path to the list of records in the response (empty = top level) |
| `updated_field` | Turns on incremental loading using this timestamp field |
| `updated_param` | Query parameter the API uses to filter by that timestamp. If omitted, filtering happens client-side. |
| `pagination.type` | `page`, `cursor` or `none` |

CLI options: `--only NAME ...` runs a subset of sources, and `--full-refresh` ignores saved watermarks.

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

The 12 tests mock HTTP with `responses`. They cover both pagination styles, retry and give-up behaviour, upserts and schema drift, incremental runs, failure isolation and the CLI.

## Project layout

```
ingest/
  config.py    source definitions and validation
  client.py    HTTP fetching, retries, pagination
  store.py     DuckDB upserts, watermark state, Parquet export
  pipeline.py  run one source or all sources
  cli.py       command line entry point
```
