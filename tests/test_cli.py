import json

import duckdb
import responses

from ingest.cli import main


@responses.activate
def test_cli_loads_exports_and_reports(tmp_path, capsys):
    responses.get("https://api.example.com/users", json=[{"id": 1, "name": "Ada"}, {"id": 2, "name": "Lin"}])
    cfg = tmp_path / "sources.json"
    cfg.write_text(json.dumps({"sources": [{"name": "users", "url": "https://api.example.com/users",
                                            "primary_key": "id"}]}))
    db = tmp_path / "data.duckdb"
    code = main(["--config", str(cfg), "--db", str(db), "--parquet-dir", str(tmp_path / "pq")])
    assert code == 0
    assert "users" in capsys.readouterr().out
    con = duckdb.connect(str(db))
    assert con.execute("SELECT count(*) FROM users").fetchone()[0] == 2
    assert (tmp_path / "pq" / "users.parquet").exists()


@responses.activate
def test_cli_exits_1_on_failure(tmp_path):
    responses.get("https://api.example.com/x", status=404)
    cfg = tmp_path / "sources.json"
    cfg.write_text(json.dumps({"sources": [{"name": "x", "url": "https://api.example.com/x", "primary_key": "id"}]}))
    assert main(["--config", str(cfg), "--db", str(tmp_path / "d.duckdb")]) == 1
