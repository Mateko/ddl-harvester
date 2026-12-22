"""Additional unit tests covering BigQuery crawler, edge cases, error paths, and CLI commands."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from typer.testing import CliRunner

from ddl_harvester import HarvestConfig, harvest
from ddl_harvester.cli.app import app
from ddl_harvester.config import BatchConfig, ConfigError
from ddl_harvester.connections.models import ConnectionTarget
from ddl_harvester.connections.resolver import ConnectionResolutionError, ConnectionResolver
from ddl_harvester.crawlers import BigQueryCrawler, CrawlOptions, SqliteCrawler
from ddl_harvester.crawlers.base import DatabaseCrawler, SchemaFilter
from ddl_harvester.domain.ddl_synthesizer import DdlSynthesizer, quote_identifier
from ddl_harvester.domain.models import (
    Column,
    Diagnostic,
    EngineKind,
    ObjectKind,
    PartitionInfo,
    SchemaObject,
    Sequence,
    TableObject,
)

runner = CliRunner()


def test_bigquery_crawler_harvests_tables_views_external_and_handles_table_errors() -> None:
    field_id = SimpleNamespace(name="user_id", field_type="INT64", mode="REQUIRED", description="User ID")
    field_tags = SimpleNamespace(name="tags", field_type="STRING", mode="REPEATED", description="Tags")
    field_day = SimpleNamespace(name="event_date", field_type="DATE", mode="REQUIRED", description="Partition day")

    table_full = SimpleNamespace(
        table_type="TABLE",
        schema=[field_id, field_tags, field_day],
        description="Events table",
        time_partitioning=SimpleNamespace(field="event_date"),
        range_partitioning=None,
        view_query="",
        mview_query="",
        external_data_configuration=None,
        num_rows=1000,
    )
    ext_full = SimpleNamespace(
        table_type="EXTERNAL",
        schema=[field_id],
        description="GCS Parquet",
        time_partitioning=None,
        range_partitioning=None,
        view_query="",
        mview_query="",
        external_data_configuration=SimpleNamespace(
            source_uris=["gs://lake/events/*.parquet"], source_format="PARQUET"
        ),
        num_rows=None,
    )
    view_full = SimpleNamespace(
        table_type="VIEW",
        schema=[field_id],
        description="Active users",
        time_partitioning=None,
        range_partitioning=None,
        view_query="SELECT user_id FROM analytics.events",
        mview_query="",
        external_data_configuration=None,
        num_rows=None,
    )

    class _FakeBqClient:
        def __init__(self) -> None:
            self.closed = False

        def list_datasets(self) -> list[Any]:
            return [SimpleNamespace(dataset_id="analytics")]

        def list_tables(self, dataset_id: str) -> list[Any]:
            return [
                SimpleNamespace(table_id="events", reference="analytics.events"),
                SimpleNamespace(table_id="ext_events", reference="analytics.ext_events"),
                SimpleNamespace(table_id="v_users", reference="analytics.v_users"),
                SimpleNamespace(table_id="broken_table", reference="analytics.broken_table"),
            ]

        def get_table(self, ref: str) -> Any:
            if ref == "analytics.events":
                return table_full
            if ref == "analytics.ext_events":
                return ext_full
            if ref == "analytics.v_users":
                return view_full
            raise PermissionError("Access denied to broken_table")

        def close(self) -> None:
            self.closed = True

    client = _FakeBqClient()
    target = ConnectionTarget(engine=EngineKind.BIGQUERY, host="my-gcp-project")
    catalog = BigQueryCrawler(target, client_factory=lambda _: client).crawl(CrawlOptions())

    assert client.closed is True
    assert catalog.endpoint.server_version == "Google BigQuery"
    events = catalog.find_table("analytics.events")
    ext = catalog.find_table("analytics.ext_events")
    view = catalog.find_table("analytics.v_users")
    assert events is not None and ext is not None and view is not None
    assert events.column_map()["tags"].data_type == "ARRAY<STRING>"
    assert events.column_map()["event_date"].is_partition_key is True
    assert ext.kind is ObjectKind.EXTERNAL_TABLE
    assert ext.storage_location == "gs://lake/events/*.parquet"
    assert ext.storage_format == "PARQUET"
    assert view.kind is ObjectKind.VIEW
    assert len(catalog.view_lineages) == 1
    assert any("broken_table" in d.target for d in catalog.diagnostics)


def test_crawler_fault_isolation_and_max_tables_and_context_manager() -> None:
    class _StubCrawler(DatabaseCrawler):
        engine = EngineKind.CUSTOM
        connected = False

        def connect(self) -> None:
            self.connected = True

        def disconnect(self) -> None:
            self.connected = False

        def fetch_server_version(self) -> str:
            raise RuntimeError("version unavailable")

        def list_schemas(self) -> list[str]:
            return ["good", "bad"]

        def crawl_schema(
            self,
            schema_name: str,
            options: CrawlOptions,
            schema_filter: SchemaFilter,
            diagnostics: list[Diagnostic],
        ) -> SchemaObject:
            if schema_name == "bad":
                raise RuntimeError("schema unreadable")
            return SchemaObject(
                name="good",
                tables=(
                    TableObject(schema="good", name="t1", columns=(Column("id", "INT"),)),
                    TableObject(schema="good", name="t2", columns=(Column("id", "INT"),)),
                ),
            )

    target = ConnectionTarget(engine=EngineKind.CUSTOM, database="demo")
    crawler = _StubCrawler(target)
    with crawler:
        assert crawler.connected is True
    assert crawler.connected is False

    seen_schemas: list[str] = []
    catalog = crawler.crawl(CrawlOptions(max_tables=1), progress=seen_schemas.append)
    assert seen_schemas == ["good", "bad"]
    assert len(list(catalog.all_tables())) == 1
    assert any(d.target == "bad" for d in catalog.diagnostics)
    assert any(d.target == "server" for d in catalog.diagnostics)


def test_ddl_synthesizer_sequence_hive_and_identifier_safety() -> None:
    synth = DdlSynthesizer()
    seq = Sequence(
        "sales", "seq_id", data_type="BIGINT", start_value=10, increment_by=5, min_value=1, max_value=1000, cycle=True
    )
    seq_sql = synth.synthesize_sequence(seq, engine=EngineKind.POSTGRESQL)
    assert (
        seq_sql
        == 'CREATE SEQUENCE "sales"."seq_id" AS BIGINT INCREMENT BY 5 MINVALUE 1 MAXVALUE 1000 START WITH 10 CYCLE;'
    )

    hive_tbl = TableObject(
        schema="lake",
        name="clicks",
        kind=ObjectKind.EXTERNAL_TABLE,
        columns=(Column("id", "BIGINT"), Column("dt", "STRING", is_partition_key=True)),
        partitioning=PartitionInfo(strategy="HIVE_PARTITION", columns=("dt",)),
        storage_format="PARQUET",
        storage_location="s3a://bucket/clicks",
    )
    hive_sql = synth.synthesize_table(hive_tbl, engine=EngineKind.HIVE)
    assert "CREATE EXTERNAL TABLE `lake`.`clicks`" in hive_sql
    assert "(\n    `id` BIGINT\n)\nPARTITIONED BY (`dt` STRING)" in hive_sql
    assert "STORED AS PARQUET" in hive_sql
    assert "LOCATION 's3a://bucket/clicks'" in hive_sql

    with pytest.raises(ValueError, match="NUL"):
        quote_identifier("bad\x00name")


def test_resolver_edge_cases_and_batch_config_security(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    tns_file = tmp_path / "tnsnames.ora"
    tns_file.write_text(
        "MYALIAS = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=ora.local)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=SVC)))\n",
        encoding="utf-8",
    )
    resolver = ConnectionResolver()
    t = resolver.resolve("tns://user:secret@MYALIAS", tns_admin=tmp_path)
    assert t.engine is EngineKind.ORACLE
    assert t.host == "ora.local"
    assert t.service_name == "SVC"
    assert t.username == "user"
    assert t.password_value() == "secret"

    duck = resolver.resolve(str(tmp_path / "analytics.duckdb"))
    assert duck.engine is EngineKind.DUCKDB

    mem = resolver.resolve(":memory:")
    assert mem.engine is EngineKind.SQLITE

    with pytest.raises(ConnectionResolutionError):
        resolver.resolve("")

    with pytest.raises(ConnectionResolutionError):
        resolver.resolve("unsupported://host/db")

    # BatchConfig TOML + path traversal protection
    toml_file = tmp_path / "batch.toml"
    toml_file.write_text(
        """
output_dir = "out"
workers = 1

[[targets]]
name = "../escape"
target = ":memory:"
""",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError):
        BatchConfig.load(toml_file)


def test_cli_batch_diff_table_and_error_exit_codes(tmp_path: Path) -> None:
    db = tmp_path / "app.sqlite"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")

    # Export single file via Python API
    res = harvest(str(db), HarvestConfig(project="app"), include_views=True)
    sql_out = tmp_path / "single.sql"
    rendered = res.export("sql", sql_out)
    assert "CREATE TABLE" in rendered
    assert sql_out.is_file()

    # Batch CLI (all ok)
    ok_manifest = tmp_path / "ok.yml"
    ok_manifest.write_text(
        f"""
output_dir: {tmp_path / "batch-ok"}
workers: 1
targets:
  - name: app_db
    target: "{db}"
    formats: [json, openlineage]
""",
        encoding="utf-8",
    )
    r_batch = runner.invoke(app, ["batch", str(ok_manifest)])
    assert r_batch.exit_code == 0, r_batch.output
    assert "app_db" in r_batch.output

    # Diff identical -> "No schema drift"
    j1 = tmp_path / "batch-ok" / "app_db" / "ddl.json"
    r_nodrift = runner.invoke(app, ["diff", str(j1), str(j1)])
    assert r_nodrift.exit_code == 0
    assert "No schema drift" in r_nodrift.output

    # Diff modified (table output)
    db2 = tmp_path / "app2.sqlite"
    with sqlite3.connect(db2) as conn:
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name VARCHAR(50), price REAL)")
        conn.execute("CREATE TABLE extra (x INT)")
    j2 = tmp_path / "j2.json"
    harvest(str(db2), project="app").export("json", j2)
    r_drift = runner.invoke(app, ["diff", str(j1), str(j2)])
    assert r_drift.exit_code == 0
    assert "extra" in r_drift.output
    assert "price" in r_drift.output

    # Rich inventory table (non-JSON)
    r_inv_tbl = runner.invoke(app, ["inventory", str(db)])
    assert r_inv_tbl.exit_code == 0
    assert "main.items" in r_inv_tbl.output

    # Error exit codes
    assert runner.invoke(app, ["crawl", str(db), "-f", "bogus_format"]).exit_code == 2
    assert runner.invoke(app, ["impact", str(j1), "nonexistent_table"]).exit_code == 1
    assert runner.invoke(app, ["crawl", "unrecognized-target-xyz"]).exit_code == 1

    # Context manager on SqliteCrawler directly
    with SqliteCrawler(ConnectionTarget(engine=EngineKind.SQLITE, database=str(db))) as sc:
        assert sc.list_schemas() == ["main"]
