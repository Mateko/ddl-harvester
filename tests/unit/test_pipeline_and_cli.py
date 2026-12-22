"""Unit and CLI tests for HarvestConfig, BatchConfig, Harvester pipeline, and ddl-harvest CLI."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
from typer.testing import CliRunner

from ddl_harvester import harvest
from ddl_harvester.cli.app import app
from ddl_harvester.config import BatchConfig, ConfigError, HarvestConfig
from ddl_harvester.pipeline.harvester import Harvester

runner = CliRunner()


def _create_sample_sqlite(path: Path, *, extra_column: bool = False) -> Path:
    with sqlite3.connect(path) as conn:
        extra = ", loyalty_points INTEGER NOT NULL DEFAULT 0" if extra_column else ""
        conn.executescript(
            f"""
            CREATE TABLE customers (
                customer_id INTEGER PRIMARY KEY,
                email TEXT NOT NULL UNIQUE{extra}
            );
            CREATE TABLE orders (
                order_id INTEGER PRIMARY KEY,
                customer_id INTEGER NOT NULL REFERENCES customers(customer_id) ON DELETE CASCADE,
                amount REAL NOT NULL,
                status TEXT NOT NULL
            );
            CREATE VIEW v_paid_orders AS
                SELECT c.customer_id, c.email, SUM(o.amount) AS paid_total
                FROM customers c
                JOIN orders o ON c.customer_id = o.customer_id
                WHERE o.status = 'PAID'
                GROUP BY c.customer_id, c.email;
            """
        )
    return path


def test_harvest_api_and_export_roundtrip(tmp_path: Path) -> None:
    db = _create_sample_sqlite(tmp_path / "shop.sqlite")
    result = harvest(str(db), project="shop-prod")

    assert result.project == "shop-prod"
    assert result.catalog.stats().tables == 2
    assert result.catalog.stats().views == 1
    assert len(result.catalog.view_lineages) == 1

    out = tmp_path / "reports"
    written = result.write_reports(out, ["json", "openlineage", "html", "mermaid", "dot", "csv", "markdown", "sql"])
    assert len(written) == 8
    for path, _ in written:
        assert path.is_file() and path.stat().st_size > 0


def test_batch_config_interpolates_env_vars_and_isolates_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db1 = _create_sample_sqlite(tmp_path / "db1.sqlite")
    monkeypatch.setenv("TEST_BATCH_DB", str(db1))
    manifest = tmp_path / "harvest.yml"
    manifest.write_text(
        f"""
output_dir: {tmp_path / "batch-out"}
workers: 2
defaults:
  formats: [json, openlineage, sql]
targets:
  - name: shop_db
    target: "${{TEST_BATCH_DB}}"
  - name: broken_db
    target: "totally-invalid-connection-target"
""",
        encoding="utf-8",
    )

    cfg = BatchConfig.load(manifest)
    assert len(cfg.targets) == 2

    results = Harvester().harvest_batch(cfg)
    by_name = {r.name: r for r in results}
    assert by_name["shop_db"].error is None
    assert by_name["shop_db"].result is not None
    assert (tmp_path / "batch-out" / "shop_db" / "ddl.ndjson").is_file()
    assert by_name["broken_db"].error is not None


def test_config_rejects_unknown_fields() -> None:
    with pytest.raises(ConfigError):
        HarvestConfig.from_mapping({"not_a_real_field": True})


def test_cli_crawl_inventory_impact_diff_tns_engines_formats(tmp_path: Path) -> None:
    db_v1 = _create_sample_sqlite(tmp_path / "v1.sqlite", extra_column=False)
    db_v2 = _create_sample_sqlite(tmp_path / "v2.sqlite", extra_column=True)

    out1 = tmp_path / "out1"
    out2 = tmp_path / "out2"

    # 1. crawl
    r1 = runner.invoke(app, ["crawl", str(db_v1), "-f", "json", "-f", "openlineage", "-f", "sql", "-o", str(out1)])
    assert r1.exit_code == 0, r1.output
    assert (out1 / "ddl.json").is_file()
    assert (out1 / "ddl.ndjson").is_file()
    assert (out1 / "ddl.sql").is_file()

    r2 = runner.invoke(app, ["crawl", str(db_v2), "-f", "json", "-o", str(out2)])
    assert r2.exit_code == 0, r2.output

    # 2. inventory --json
    r_inv = runner.invoke(app, ["inventory", str(db_v1), "--json"])
    assert r_inv.exit_code == 0, r_inv.output
    inv_data = json.loads(r_inv.output)
    assert {item["object"] for item in inv_data} == {"main.customers", "main.orders", "main.v_paid_orders"}

    # 3. impact
    r_imp = runner.invoke(app, ["impact", str(out1 / "ddl.json"), "customers"])
    assert r_imp.exit_code == 0, r_imp.output
    assert "main.orders" in r_imp.output
    assert "main.v_paid_orders" in r_imp.output

    # 4. diff
    r_diff = runner.invoke(app, ["diff", str(out1 / "ddl.json"), str(out2 / "ddl.json"), "--json"])
    assert r_diff.exit_code == 0, r_diff.output
    diff_data = json.loads(r_diff.output)
    assert diff_data["has_changes"] is True
    assert diff_data["modified_tables"][0]["added_columns"] == ["loyalty_points"]

    # 5. tns
    tns_file = tmp_path / "tnsnames.ora"
    tns_file.write_text(
        "ORCL = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=ora.corp)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=ORCL)))\n",
        encoding="utf-8",
    )
    r_tns = runner.invoke(app, ["tns", str(tns_file)])
    assert r_tns.exit_code == 0, r_tns.output
    assert "ORCL" in r_tns.output
    assert "ora.corp" in r_tns.output

    # 6. engines & formats & --version
    assert runner.invoke(app, ["engines"]).exit_code == 0
    assert runner.invoke(app, ["formats"]).exit_code == 0
    r_ver = runner.invoke(app, ["--version"])
    assert r_ver.exit_code == 0
    assert "ddl-harvester" in r_ver.output


def test_cli_diff_exit_code_fails_a_job_only_on_drift(tmp_path: Path) -> None:
    for name, extra in (("v1", False), ("v2", True)):
        db = _create_sample_sqlite(tmp_path / f"{name}.sqlite", extra_column=extra)
        assert runner.invoke(app, ["crawl", str(db), "-f", "json", "-o", str(tmp_path / name)]).exit_code == 0
    old, new = str(tmp_path / "v1" / "ddl.json"), str(tmp_path / "v2" / "ddl.json")
    assert runner.invoke(app, ["diff", old, new]).exit_code == 0
    assert runner.invoke(app, ["diff", old, new, "--exit-code"]).exit_code == 1
    assert runner.invoke(app, ["diff", old, new, "--exit-code", "--json"]).exit_code == 1
    assert runner.invoke(app, ["diff", old, old, "--exit-code"]).exit_code == 0
