"""Unit tests for all exporters (matching lineage-scanner export methods + SQL DDL)."""

from __future__ import annotations

import csv
import io
import json

import pytest

from ddl_harvester.domain.models import (
    Column,
    DatabaseCatalog,
    DatabaseEndpoint,
    Diagnostic,
    EngineKind,
    ForeignKey,
    Index,
    ObjectKind,
    SchemaObject,
    Severity,
    TableObject,
)
from ddl_harvester.domain.view_lineage import ViewLineageAnalyzer
from ddl_harvester.exporters import (
    ExportContext,
    OpenLineageExporter,
    available_exporters,
    emit_events,
    get_exporter,
)
from ddl_harvester.exporters.openlineage import OpenLineageTransportError


def _catalog() -> DatabaseCatalog:
    customers = TableObject(
        schema="sales",
        name="customers",
        kind=ObjectKind.TABLE,
        columns=(
            Column("customer_id", "BIGINT", ordinal_position=1, nullable=False, primary_key=True),
            Column("email", "VARCHAR(255)", ordinal_position=2, nullable=False, unique=True, comment="Email </script>"),
            Column("long_type_col", "X" * 180, ordinal_position=3, nullable=True),
        ),
        primary_key=("customer_id",),
        comment="Core customer table",
    )
    orders = TableObject(
        schema="sales",
        name="orders",
        kind=ObjectKind.TABLE,
        columns=(
            Column("order_id", "BIGINT", ordinal_position=1, nullable=False, primary_key=True),
            Column("customer_id", "BIGINT", ordinal_position=2, nullable=False),
            Column("amount", "DECIMAL(18,2)", ordinal_position=3, nullable=False),
            Column("status", "VARCHAR(20)", ordinal_position=4, nullable=False),
        ),
        primary_key=("order_id",),
        foreign_keys=(
            ForeignKey(
                name="fk_orders_customer",
                columns=("customer_id",),
                referenced_schema="sales",
                referenced_table="customers",
                referenced_columns=("customer_id",),
                on_delete="RESTRICT",
            ),
        ),
        indexes=(Index("idx_orders_status", ("status",)),),
    )
    view = TableObject(
        schema="analytics",
        name="v_order_metrics",
        kind=ObjectKind.VIEW,
        columns=(
            Column("customer_id", "BIGINT", ordinal_position=1),
            Column("total_amount", "DECIMAL(18,2)", ordinal_position=2),
            Column("doubled_amount", "DECIMAL(18,2)", ordinal_position=3),
        ),
        view_sql=(
            "SELECT o.customer_id, SUM(o.amount) AS total_amount, SUM(o.amount) * 2 AS doubled_amount "
            "FROM sales.orders o WHERE o.status = 'PAID' GROUP BY o.customer_id"
        ),
        comment="Paid order totals",
    )
    base = DatabaseCatalog(
        endpoint=DatabaseEndpoint(
            engine=EngineKind.POSTGRESQL,
            host="pg.corp",
            port=5432,
            database="warehouse",
            server_version="PostgreSQL 16.4",
        ),
        schemas=(
            SchemaObject(name="sales", tables=(customers, orders)),
            SchemaObject(name="analytics", tables=(view,)),
        ),
        diagnostics=(Diagnostic("analytics.v_old", "Skipped restricted view", Severity.WARNING),),
    )
    return ViewLineageAnalyzer(dialect="postgres").enrich_catalog(base)


def test_available_exporters_matches_all_lineage_scanner_formats_plus_sql() -> None:
    exporters = available_exporters()
    expected = {"json", "openlineage", "html", "mermaid", "dot", "csv", "markdown", "sql"}
    assert expected <= set(exporters)
    assert exporters["openlineage"].imports_into_entitix is True
    assert "entitix" not in exporters
    with pytest.raises(ValueError, match="Unknown format"):
        get_exporter("does_not_exist")


def test_openlineage_exporter_emits_static_events_with_standard_names_and_constraints() -> None:
    rendered = OpenLineageExporter().render(_catalog(), ExportContext(project="shop", version="0.1.0"))
    events = [json.loads(line) for line in rendered.splitlines()]
    assert all("run" not in ev and "eventType" not in ev for ev in events), "a crawl is no run"
    datasets = {ev["dataset"]["name"]: ev["dataset"] for ev in events if "dataset" in ev}
    assert set(datasets) == {
        "warehouse.sales.customers",
        "warehouse.sales.orders",
        "warehouse.analytics.v_order_metrics",
    }
    assert {d["namespace"] for d in datasets.values()} == {"postgres://pg.corp:5432"}

    customers = datasets["warehouse.sales.customers"]["facets"]
    assert customers["schema"]["fields"][1] == {
        "name": "email",
        "ordinal_position": 2,
        "type": "VARCHAR(255)",
        "description": "Email </script>",
    }
    assert customers["documentation"]["description"] == "Core customer table"
    assert customers["ddl_constraints"]["primaryKey"] == ["customer_id"]
    assert customers["ddl_constraints"]["unique"] == [{"fields": ["email"]}]
    assert datasets["warehouse.analytics.v_order_metrics"]["facets"]["datasetType"]["datasetType"] == "VIEW"
    [key] = datasets["warehouse.sales.orders"]["facets"]["ddl_constraints"]["foreignKeys"]
    assert key["fields"] == ["customer_id"] and key["onDelete"] == "RESTRICT"
    assert key["references"] == {
        "namespace": "postgres://pg.corp:5432",
        "name": "warehouse.sales.customers",
        "fields": ["customer_id"],
    }

    [view] = [ev for ev in events if "job" in ev]
    assert view["job"]["namespace"] == "shop" and view["job"]["name"] == "analytics.v_order_metrics"
    assert view["job"]["facets"]["sql"]["dialect"] == "postgres"
    assert [d["name"] for d in view["inputs"]] == ["warehouse.sales.orders"]
    lineage = view["outputs"][0]["facets"]["columnLineage"]
    assert {i["field"] for i in lineage["fields"]["total_amount"]["inputFields"]} == {"amount"}
    assert {i["field"] for i in lineage["dataset"]} >= {"status"}, "the filter influences every column"


def test_openlineage_emit_rejects_unsafe_url_schemes() -> None:
    with pytest.raises(OpenLineageTransportError, match="Unsupported URL scheme"):
        emit_events([], "file:///etc/passwd")


def test_csv_exporter_is_information_schema_compatible() -> None:
    cat = _catalog()
    text = get_exporter("csv").render(cat, ExportContext(project="warehouse"))
    rows = list(csv.DictReader(io.StringIO(text)))
    assert len(rows) == 10
    assert rows[0]["table_catalog"] == "warehouse"
    assert rows[0]["table_schema"] == "sales"
    assert rows[0]["table_name"] == "customers"
    assert rows[0]["column_name"] == "customer_id"
    assert rows[0]["is_nullable"] == "NO"
    assert rows[0]["is_primary_key"] == "YES"
    fk_row = next(r for r in rows if r["table_name"] == "orders" and r["column_name"] == "customer_id")
    assert fk_row["foreign_key"] == "sales.customers.customer_id"


def test_html_exporter_renders_safe_escaped_interactive_report() -> None:
    cat = _catalog()
    rendered = get_exporter("html").render(cat, ExportContext(project="warehouse"))
    assert "<!doctype html>" in rendered
    assert "cytoscape" in rendered
    # Ensure embedded JSON safely escaped </script> from column comment!
    assert "Email </script>" not in rendered
    assert "Email <\\/script>" in rendered


def test_mermaid_dot_markdown_json_and_sql_exporters_render_cleanly() -> None:
    cat = _catalog()
    ctx = ExportContext(project="warehouse", version="0.1.0")

    mmd = get_exporter("mermaid").render(cat, ctx)
    assert mmd.startswith("erDiagram\n")
    assert "sales_customers" in mmd
    assert "fk_orders_customer" in mmd

    dot = get_exporter("dot").render(cat, ctx)
    assert dot.startswith("digraph ddl_catalog {")
    assert "sales.customers" in dot
    assert "sales.orders" in dot

    md = get_exporter("markdown").render(cat, ctx)
    assert "# Database DDL report" in md
    assert "sales.customers" in md
    assert "analytics.v_order_metrics" in md

    raw_json = get_exporter("json").render(cat, ctx)
    parsed = json.loads(raw_json)
    assert parsed["endpoint"]["namespace"] == "postgres://pg.corp:5432"
    assert parsed["stats"]["tables"] == 2
    assert parsed["stats"]["views"] == 1

    sql = get_exporter("sql").render(cat, ctx)
    assert "CREATE TABLE" in sql
    assert "CREATE VIEW" in sql
