"""DuckDB storage: upsert by primary key and keep a per-source watermark."""
from __future__ import annotations

import json
from datetime import datetime, timezone

import duckdb

from .config import Source


class Store:
    def __init__(self, path: str = ":memory:"):
        self.con = duckdb.connect(path)
        self.con.execute(
            "CREATE TABLE IF NOT EXISTS _ingest_state ("
            " source VARCHAR PRIMARY KEY, watermark VARCHAR, last_run VARCHAR, rows_loaded BIGINT)"
        )

    def watermark(self, source: str) -> str | None:
        row = self.con.execute("SELECT watermark FROM _ingest_state WHERE source = ?", [source]).fetchone()
        return row[0] if row else None

    def upsert(self, source: Source, records: list[dict]) -> int:
        """Insert records, replacing any existing rows with the same primary key.

        Records are stored as flat columns for top-level scalars plus a raw JSON column,
        so nested API payloads never break the load.
        """
        if not records:
            return 0
        # Later records win when the same key appears twice in one batch.
        dedup: dict[tuple, dict] = {}
        for r in records:
            missing = [k for k in source.primary_key if r.get(k) is None]
            if missing:
                raise ValueError(f"{source.name}: record missing primary key field(s) {missing}: {r}")
            dedup[tuple(str(r[k]) for k in source.primary_key)] = r
        rows = list(dedup.values())

        scalar_cols = sorted({k for r in rows for k, v in r.items()
                              if isinstance(v, (str, int, float, bool)) or v is None})
        table = source.name
        cols_sql = ", ".join(f'"{c}" VARCHAR' for c in scalar_cols)
        self.con.execute(f'CREATE TABLE IF NOT EXISTS "{table}" ({cols_sql}, _raw JSON, _loaded_at VARCHAR)')
        existing = {r[0] for r in self.con.execute(f"DESCRIBE \"{table}\"").fetchall()}
        for c in scalar_cols:
            if c not in existing:
                self.con.execute(f'ALTER TABLE "{table}" ADD COLUMN "{c}" VARCHAR')

        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        key_where = " AND ".join(f'"{k}" = ?' for k in source.primary_key)
        self.con.execute("BEGIN")
        try:
            for r in rows:
                self.con.execute(f'DELETE FROM "{table}" WHERE {key_where}',
                                 [str(r[k]) for k in source.primary_key])
                cols = scalar_cols + ["_raw", "_loaded_at"]
                vals = [None if r.get(c) is None else str(r.get(c)) for c in scalar_cols]
                vals += [json.dumps(r), now]
                placeholders = ", ".join("?" for _ in cols)
                col_list = ", ".join(f'"{c}"' for c in cols)
                self.con.execute(f'INSERT INTO "{table}" ({col_list}) VALUES ({placeholders})', vals)
            self.con.execute("COMMIT")
        except Exception:
            self.con.execute("ROLLBACK")
            raise
        return len(rows)

    def save_state(self, source: str, watermark: str | None, rows: int) -> None:
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self.con.execute("DELETE FROM _ingest_state WHERE source = ?", [source])
        self.con.execute("INSERT INTO _ingest_state VALUES (?, ?, ?, ?)", [source, watermark, now, rows])

    def count(self, table: str) -> int:
        return self.con.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0]

    def export_parquet(self, table: str, path: str) -> None:
        self.con.execute(f"COPY \"{table}\" TO '{path}' (FORMAT PARQUET)")
