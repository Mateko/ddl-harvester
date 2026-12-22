"""End-to-end integration tests exercising real SQLite databases, all 9 exporters, demo, and HTTP emit."""

from __future__ import annotations

import csv
import http.server
import io
import json
import threading
from pathlib import Path
from typing import Any

import pytest
import sqlglot
from typer.testing import CliRunner

import ddl_harvester
from ddl_harvester.cli.app import app
from ddl_harvester.demo import run_demo
from ddl_harvester.exporters.openlineage import OpenLineageExporter, OpenLineageTransportError, emit_events
from ddl_harvester.serialization import catalog_from_dict

runner = CliRunner()


@pytest.mark.integration
def test_demo_generates_every_format(tmp_path: Path) -> None:
    out_dir = tmp_path / "demo-out"
    paths = run_demo(out_dir)
    names = {p.name for p in paths}
    assert names == {
        "ddl.json",
        "ddl.ndjson",
        "ddl.html",
        "ddl.mmd",
        "ddl.dot",
        "ddl.csv",
        "ddl.md",
        "ddl.sql",
    }

    events = [json.loads(line) for line in (out_dir / "ddl.ndjson").read_text(encoding="utf-8").splitlines()]
    tables = {e["dataset"]["name"] for e in events if "dataset" in e}
    assert {"trades", "customers", "v_filled_trades"} <= tables, "the implicit schema of SQLite is no part of a name"
    [filled] = [e for e in events if e.get("job", {}).get("name") == "main.v_filled_trades"]
    notional = filled["outputs"][0]["facets"]["columnLineage"]["fields"]["notional"]["inputFields"]
    assert {(i["name"], i["field"]) for i in notional} == {("trades", "quantity"), ("trades", "price")}

    # Validate SQL DDL parses cleanly with sqlglot.
    sql_text = (out_dir / "ddl.sql").read_text(encoding="utf-8")
    statements = [s for s in sqlglot.parse(sql_text, read="sqlite") if s is not None]
    assert len(statements) >= 6

    # Validate CSV is information_schema.columns compatible (usable by lineage-scanner --schema).
    csv_rows = list(csv.DictReader(io.StringIO((out_dir / "ddl.csv").read_text(encoding="utf-8"))))
    assert len(csv_rows) >= 20
    assert {"table_catalog", "table_schema", "table_name", "column_name", "data_type", "is_nullable"} <= set(
        csv_rows[0].keys()
    )

    # Validate JSON reloads losslessly and supports impact analysis.
    catalog = catalog_from_dict(json.loads((out_dir / "ddl.json").read_text(encoding="utf-8")))
    downstream = {t.qualified_name for t in catalog.downstream("main.customers")}
    assert downstream == {"main.accounts", "main.trades", "main.v_filled_trades", "main.v_customer_exposure"}


@pytest.mark.integration
def test_openlineage_emit_sends_events_over_http_and_cli(tmp_path: Path) -> None:
    out_dir = tmp_path / "demo-out"
    run_demo(out_dir)

    received: list[tuple[dict[str, Any], str | None]] = []

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            received.append((body, self.headers.get("Authorization")))
            self.send_response(200)
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return None

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        res = runner.invoke(
            app,
            ["emit", str(out_dir / "ddl.json"), "--url", f"http://127.0.0.1:{port}", "--api-key", "test-tok"],
        )
        assert res.exit_code == 0, res.output
        assert len(received) >= 3
        assert all(auth == "Bearer test-tok" for _, auth in received)
        assert all("dataset" in ev or "job" in ev for ev, _ in received)

        # Direct API call also works
        catalog = catalog_from_dict(json.loads((out_dir / "ddl.json").read_text(encoding="utf-8")))
        events = OpenLineageExporter().events(catalog, ddl_harvester.exporters.ExportContext(project="demo"))
        sent = emit_events(events[:1], f"http://127.0.0.1:{port}/api/v1/lineage")
        assert sent == 1

        received.clear()
        assert emit_events(events, f"http://127.0.0.1:{port}", batch=True) == len(events)
        assert len(received) == 1 and isinstance(received[0][0], list), "one request with every event"
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.integration
def test_openlineage_emit_raises_on_http_500() -> None:
    class _FailHandler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.send_response(500)
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return None

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _FailHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with pytest.raises(OpenLineageTransportError, match="500"):
            emit_events([{"eventType": "COMPLETE"}], f"http://127.0.0.1:{port}")
    finally:
        server.shutdown()
        server.server_close()


def test_top_level_lazy_exports() -> None:
    assert ddl_harvester.Harvester is not None
    assert ddl_harvester.HarvestConfig is not None
    assert ddl_harvester.HarvestResult is not None
    assert ddl_harvester.BatchConfig is not None
    with pytest.raises(AttributeError):
        _ = ddl_harvester.nonexistent_symbol
