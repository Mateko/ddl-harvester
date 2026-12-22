"""Unit tests for the pure domain model, redaction, DDL synthesis, view lineage, and serialization."""

from __future__ import annotations

from dataclasses import replace

import pytest

from ddl_harvester.domain.ddl_synthesizer import DdlSynthesizer
from ddl_harvester.domain.models import (
    CheckConstraint,
    Column,
    DatabaseCatalog,
    DatabaseEndpoint,
    Diagnostic,
    EngineKind,
    ForeignKey,
    Index,
    ObjectKind,
    PartitionInfo,
    SchemaObject,
    Sequence,
    Severity,
    TableObject,
    TransformationType,
    Trigger,
    UniqueConstraint,
    ViewColumnFlow,
    ViewLineage,
)
from ddl_harvester.domain.redaction import redact, safe_error_message
from ddl_harvester.domain.view_lineage import ViewLineageAnalyzer
from ddl_harvester.serialization import catalog_from_dict, catalog_to_dict


def _sample_catalog() -> DatabaseCatalog:
    customers = TableObject(
        schema="sales",
        name="customers",
        kind=ObjectKind.TABLE,
        columns=(
            Column("customer_id", "BIGINT", ordinal_position=1, nullable=False, primary_key=True, is_identity=True),
            Column("email", "VARCHAR(255)", ordinal_position=2, nullable=False, unique=True, comment="Customer email"),
            Column("tier", "VARCHAR(32)", ordinal_position=3, nullable=False, default="'STANDARD'"),
        ),
        primary_key=("customer_id",),
        unique_constraints=(UniqueConstraint("uq_customers_email", ("email",)),),
        check_constraints=(CheckConstraint("chk_customers_tier", "tier IN ('STANDARD', 'VIP')"),),
        indexes=(Index("idx_customers_tier", ("tier",), unique=False, index_type="BTREE"),),
        comment="Core customer master table",
    )
    orders = TableObject(
        schema="sales",
        name="orders",
        kind=ObjectKind.PARTITIONED_TABLE,
        columns=(
            Column("order_id", "BIGINT", ordinal_position=1, nullable=False, primary_key=True),
            Column("customer_id", "BIGINT", ordinal_position=2, nullable=False),
            Column("amount", "DECIMAL(18,2)", ordinal_position=3, nullable=False),
            Column("status", "VARCHAR(20)", ordinal_position=4, nullable=False),
            Column("order_date", "DATE", ordinal_position=5, nullable=False, is_partition_key=True),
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
        partitioning=PartitionInfo(strategy="RANGE", columns=("order_date",), partition_count=12),
        triggers=(Trigger("trg_orders_audit", "AFTER", ("INSERT", "UPDATE"), "BEGIN NULL; END;"),),
        comment="Customer orders",
    )
    revenue_view = TableObject(
        schema="analytics",
        name="v_customer_revenue",
        kind=ObjectKind.VIEW,
        columns=(
            Column("customer_id", "BIGINT", ordinal_position=1),
            Column("email", "VARCHAR(255)", ordinal_position=2),
            Column("total_amount", "DECIMAL(18,2)", ordinal_position=3),
        ),
        view_sql=(
            "SELECT c.customer_id, c.email, SUM(o.amount) AS total_amount "
            "FROM sales.customers c "
            "JOIN sales.orders o ON c.customer_id = o.customer_id "
            "WHERE o.status = 'PAID' "
            "GROUP BY c.customer_id, c.email"
        ),
        comment="Total paid revenue per customer",
    )
    vip_view = TableObject(
        schema="analytics",
        name="v_vip_revenue",
        kind=ObjectKind.VIEW,
        columns=(
            Column("customer_id", "BIGINT", ordinal_position=1),
            Column("email", "VARCHAR(255)", ordinal_position=2),
            Column("total_amount", "DECIMAL(18,2)", ordinal_position=3),
        ),
        view_sql="SELECT * FROM analytics.v_customer_revenue WHERE total_amount > 1000",
    )
    sales_schema = SchemaObject(
        name="sales",
        owner="sales_owner",
        tables=(customers, orders),
        sequences=(Sequence("sales", "seq_order_id", data_type="BIGINT", start_value=1, increment_by=1),),
    )
    analytics_schema = SchemaObject(name="analytics", tables=(revenue_view, vip_view))
    endpoint = DatabaseEndpoint(
        engine=EngineKind.POSTGRESQL,
        host="pg.internal",
        port=5432,
        database="warehouse",
        server_version="PostgreSQL 16.4",
    )
    return DatabaseCatalog(
        endpoint=endpoint,
        schemas=(sales_schema, analytics_schema),
        diagnostics=(Diagnostic("analytics.v_legacy", "Permission denied reading view body", Severity.WARNING),),
    )


def test_database_endpoint_namespaces_by_engine() -> None:
    pg = DatabaseEndpoint(EngineKind.POSTGRESQL, host="db.corp", port=5432, database="prod")
    assert pg.namespace == "postgres://db.corp:5432"
    assert pg.label == "postgres://db.corp:5432/prod"
    assert pg.dataset_name("sales", "orders") == "prod.sales.orders"

    ora = DatabaseEndpoint(EngineKind.ORACLE, host="ora.corp", port=1521, service_name="ORCLPDB1")
    assert ora.namespace == "oracle://ora.corp:1521"
    assert ora.dataset_name("SALES", "ORDERS") == "ORCLPDB1.SALES.ORDERS"

    mssql = DatabaseEndpoint(EngineKind.MSSQL, host="sql.corp", port=1433, database="SalesDB")
    assert mssql.namespace == "mssql://sql.corp:1433"

    hive = DatabaseEndpoint(EngineKind.HIVE, host="hive.corp", port=10000, database="default")
    assert hive.namespace == "hive://hive.corp:10000"

    sqlite = DatabaseEndpoint(EngineKind.SQLITE, database="/data/app.db")
    assert sqlite.namespace == "sqlite:///data/app.db"


@pytest.mark.parametrize(
    ("raw", "secret"),
    [
        ("postgresql://admin:Sup3rS3cret!@db.corp:5432/prod", "Sup3rS3cret!"),
        ("oracle://scott:tiger99@ora.corp:1521/ORCL", "tiger99"),
        ("scott/MyOraclePwd123@ora.corp:1521/ORCL", "MyOraclePwd123"),
        ("Driver={ODBC Driver 18};Server=sql;Uid=sa;Pwd=Pass!word123;Database=master", "Pass!word123"),
        ("host=pg port=5432 user=app password=hidden_pass dbname=prod", "hidden_pass"),
        ("Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9", "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"),
        ("token=ghp_abcdefghijklmnopqrstuvwxyz1234567890", "ghp_abcdefghijklmnopqrstuvwxyz1234567890"),
    ],
)
def test_redaction_strips_all_secret_patterns(raw: str, secret: str) -> None:
    masked = redact(raw)
    assert secret not in masked
    assert "***" in masked


def test_safe_error_message_redacts_exception_text() -> None:
    err = RuntimeError("Connection failed for postgres://user:topsecret@db.corp:5432/prod")
    msg = safe_error_message(err)
    assert "topsecret" not in msg
    assert "db.corp:5432/prod" in msg


def test_catalog_stats_and_table_lookup() -> None:
    catalog = _sample_catalog()
    stats = catalog.stats()
    assert stats.schemas == 2
    assert stats.tables == 2
    assert stats.views == 2
    assert stats.columns == 14
    assert stats.foreign_keys == 1
    assert stats.indexes == 1
    assert stats.sequences == 1
    assert stats.triggers == 1
    assert stats.diagnostics == 1

    assert catalog.find_table("sales.orders") is not None
    assert catalog.find_table("orders") is not None
    assert catalog.find_table("SALES.CUSTOMERS") is not None
    assert catalog.find_table("nonexistent") is None


def test_view_lineage_analyzer_resolves_direct_indirect_and_star_expansion() -> None:
    catalog = _sample_catalog()
    analyzer = ViewLineageAnalyzer(dialect="postgres")
    enriched = analyzer.enrich_catalog(catalog)

    by_view = {(vl.view_schema, vl.view_name): vl for vl in enriched.view_lineages}
    assert ("analytics", "v_customer_revenue") in by_view
    assert ("analytics", "v_vip_revenue") in by_view

    rev = by_view[("analytics", "v_customer_revenue")]
    assert ("sales", "customers") in rev.source_tables
    assert ("sales", "orders") in rev.source_tables

    flows = {(f.target_column, f.source_table, f.source_column, f.transformation) for f in rev.column_flows}
    assert ("customer_id", "customers", "customer_id", TransformationType.IDENTITY) in flows
    assert ("email", "customers", "email", TransformationType.IDENTITY) in flows
    assert ("total_amount", "orders", "amount", TransformationType.AGGREGATION) in flows
    assert ("", "orders", "status", TransformationType.FILTER) in flows

    vip = by_view[("analytics", "v_vip_revenue")]
    vip_targets = {f.target_column for f in vip.column_flows if f.target_column}
    assert vip_targets == {"customer_id", "email", "total_amount"}


def test_catalog_impact_analysis_walks_foreign_keys_and_views() -> None:
    catalog = ViewLineageAnalyzer(dialect="postgres").enrich_catalog(_sample_catalog())

    downstream_of_customers = {t.qualified_name for t in catalog.downstream("sales.customers")}
    assert downstream_of_customers == {"sales.orders", "analytics.v_customer_revenue", "analytics.v_vip_revenue"}

    upstream_of_vip = {t.qualified_name for t in catalog.upstream("analytics.v_vip_revenue")}
    assert upstream_of_vip == {"analytics.v_customer_revenue", "sales.customers", "sales.orders"}

    depth_one = {t.qualified_name for t in catalog.downstream("sales.customers", max_depth=1)}
    assert depth_one == {"sales.orders", "analytics.v_customer_revenue"}


def test_catalog_diff_detects_schema_drift() -> None:
    old = _sample_catalog()
    updated_customers = TableObject(
        schema="sales",
        name="customers",
        kind=ObjectKind.TABLE,
        columns=(
            Column("customer_id", "BIGINT", ordinal_position=1, nullable=False, primary_key=True),
            Column("email", "VARCHAR(320)", ordinal_position=2, nullable=False, unique=True),
            Column("phone", "VARCHAR(40)", ordinal_position=3, nullable=True),
        ),
        primary_key=("customer_id",),
    )
    new_table = TableObject(
        schema="sales",
        name="invoices",
        kind=ObjectKind.TABLE,
        columns=(Column("invoice_id", "BIGINT", ordinal_position=1, nullable=False, primary_key=True),),
        primary_key=("invoice_id",),
    )
    new = DatabaseCatalog(
        endpoint=old.endpoint,
        schemas=(SchemaObject(name="sales", tables=(updated_customers, new_table)),),
    )

    drift = old.diff(new)
    assert drift.added_tables == ("sales.invoices",)
    assert set(drift.removed_tables) == {"sales.orders", "analytics.v_customer_revenue", "analytics.v_vip_revenue"}
    assert len(drift.modified_tables) == 1
    mod = drift.modified_tables[0]
    assert mod.table == "sales.customers"
    assert mod.added_columns == ("phone",)
    assert mod.removed_columns == ("tier",)
    assert len(mod.modified_columns) == 1
    assert mod.modified_columns[0].column == "email"
    assert mod.modified_columns[0].old_type == "VARCHAR(255)"
    assert mod.modified_columns[0].new_type == "VARCHAR(320)"


def test_ddl_synthesizer_produces_valid_sql_and_transpiles() -> None:
    catalog = _sample_catalog()
    synth = DdlSynthesizer()

    orders = catalog.find_table("sales.orders")
    assert orders is not None
    sql = synth.synthesize_table(orders, engine=EngineKind.POSTGRESQL)
    assert "CREATE TABLE" in sql
    assert '"sales"."orders"' in sql
    assert "PRIMARY KEY" in sql
    assert "FOREIGN KEY" in sql
    assert "REFERENCES" in sql
    assert "COMMENT ON TABLE" in sql

    oracle_sql = synth.transpile(sql, source_engine=EngineKind.POSTGRESQL, target_dialect="oracle")
    assert "CREATE TABLE" in oracle_sql

    view = catalog.find_table("analytics.v_customer_revenue")
    assert view is not None
    view_ddl = synth.synthesize_table(view, engine=EngineKind.POSTGRESQL)
    assert "CREATE VIEW" in view_ddl
    assert "SELECT c.customer_id" in view_ddl


def test_serialization_roundtrip_preserves_full_catalog() -> None:
    original = ViewLineageAnalyzer(dialect="postgres").enrich_catalog(_sample_catalog())
    payload = catalog_to_dict(original, metadata={"project": "warehouse-prod"})
    restored = catalog_from_dict(payload)

    assert restored.endpoint == original.endpoint
    assert restored.stats() == original.stats()
    assert len(restored.view_lineages) == len(original.view_lineages)
    assert restored.diagnostics == original.diagnostics
    orders_orig = original.find_table("sales.orders")
    orders_rest = restored.find_table("sales.orders")
    assert orders_orig is not None and orders_rest is not None
    assert orders_rest.foreign_keys == orders_orig.foreign_keys
    assert orders_rest.partitioning == orders_orig.partitioning
    assert orders_rest.triggers == orders_orig.triggers
    assert isinstance(restored.view_lineages[0], ViewLineage)
    assert isinstance(restored.view_lineages[0].column_flows[0], ViewColumnFlow)


def test_diff_reports_constraints_defaults_indexes_and_view_queries() -> None:
    def catalog(*tables: TableObject) -> DatabaseCatalog:
        return DatabaseCatalog(DatabaseEndpoint(EngineKind.POSTGRESQL), (SchemaObject("s", tables=tables),))

    fk = ForeignKey("fk", ("customer_id",), "s", "customers", ("id",))
    orders = TableObject("s", "orders", columns=(Column("status", "text", default="'NEW'"),), foreign_keys=(fk,))
    view = TableObject("s", "v", kind=ObjectKind.VIEW, view_sql="SELECT 1")
    newer = replace(
        orders,
        columns=(Column("status", "text", default="'OPEN'"),),
        foreign_keys=(),
        indexes=(Index("i", ("status",)),),
    )
    drift = catalog(orders, view).diff(catalog(newer, replace(view, view_sql="SELECT 2")))
    changed = {t.table: t for t in drift.modified_tables}
    assert changed["s.orders"].modified_columns[0].new_default == "'OPEN'"
    assert changed["s.orders"].other_changes == (
        "+index (status)",
        "-foreign key (customer_id) -> s.customers(id)",
    )
    assert changed["s.v"].other_changes == ("~query",)
    same = catalog(orders, replace(view, view_sql="SELECT\n  1"))
    assert not catalog(orders, view).diff(same).has_changes, "layout is no change"
