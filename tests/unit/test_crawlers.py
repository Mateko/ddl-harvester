"""Unit tests for OOP database crawlers, SchemaFilter, and CrawlerRegistry."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest

from ddl_harvester.connections.models import ConnectionTarget
from ddl_harvester.crawlers import (
    ClickHouseCrawler,
    CrawlOptions,
    DuckDbCrawler,
    HiveCrawler,
    MissingDriverError,
    MssqlCrawler,
    MysqlCrawler,
    OracleCrawler,
    PostgresCrawler,
    SchemaFilter,
    SnowflakeCrawler,
    SqliteCrawler,
    available_crawlers,
    get_crawler,
)
from ddl_harvester.crawlers.base import CrawlerConnectionError
from ddl_harvester.domain.models import EngineKind, ObjectKind


class FakeCursor:
    """In-memory DB-API 2.0 cursor driven by pattern-matched query handlers."""

    def __init__(self, router: Callable[[str, Any], tuple[list[str], list[tuple[Any, ...]]]]) -> None:
        self._router = router
        self.description: list[tuple[str, ...]] = []
        self._rows: list[tuple[Any, ...]] = []
        self.executed: list[tuple[str, Any]] = []

    def execute(self, sql: str, params: Any = None) -> FakeCursor:
        self.executed.append((sql, params))
        cols, rows = self._router(sql, params)
        self.description = [(c,) for c in cols]
        self._rows = list(rows)
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def close(self) -> None:
        return None


class FakeConnection:
    """In-memory DB-API 2.0 connection for deterministic crawler testing."""

    def __init__(self, router: Callable[[str, Any], tuple[list[str], list[tuple[Any, ...]]]]) -> None:
        self._router = router
        self.closed = False
        self.queries: list[tuple[str, Any]] = []

    def cursor(self) -> FakeCursor:
        def wrapped(sql: str, params: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
            self.queries.append((sql, params))
            return self._router(sql, params)

        return FakeCursor(wrapped)

    def close(self) -> None:
        self.closed = True


def test_crawler_registry_lists_all_engines_and_resolves_aliases() -> None:
    crawlers = available_crawlers()
    for engine in (
        EngineKind.ORACLE,
        EngineKind.POSTGRESQL,
        EngineKind.MSSQL,
        EngineKind.HIVE,
        EngineKind.MYSQL,
        EngineKind.MARIADB,
        EngineKind.SQLITE,
        EngineKind.SNOWFLAKE,
        EngineKind.BIGQUERY,
        EngineKind.DUCKDB,
        EngineKind.CLICKHOUSE,
    ):
        assert engine in crawlers

    target = ConnectionTarget(engine=EngineKind.SQLITE, database=":memory:")
    crawler = get_crawler(target)
    assert isinstance(crawler, SqliteCrawler)


def test_schema_filter_excludes_system_schemas_and_applies_globs() -> None:
    flt = SchemaFilter(
        system_schemas=frozenset({"SYS", "SYSTEM", "XDB"}),
        include_schemas=("SALES*", "FINANCE"),
        exclude_schemas=("SALES_TMP",),
        include_tables=(),
        exclude_tables=("tmp_*",),
    )
    assert flt.allow_schema("SALES") is True
    assert flt.allow_schema("SALES_EU") is True
    assert flt.allow_schema("SALES_TMP") is False
    assert flt.allow_schema("SYS") is False
    assert flt.allow_schema("HR") is False
    assert flt.allow_table("orders") is True
    assert flt.allow_table("tmp_stage") is False


def test_sqlite_crawler_harvests_real_database_end_to_end(tmp_path: Path) -> None:
    db_path = tmp_path / "shop.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE customers (
                customer_id INTEGER PRIMARY KEY,
                email TEXT NOT NULL UNIQUE,
                country TEXT NOT NULL DEFAULT 'PL' CHECK (length(country) = 2)
            );
            CREATE TABLE orders (
                order_id INTEGER PRIMARY KEY,
                customer_id INTEGER NOT NULL REFERENCES customers(customer_id) ON DELETE CASCADE,
                amount REAL NOT NULL,
                status TEXT NOT NULL
            );
            CREATE INDEX idx_orders_customer ON orders(customer_id);
            CREATE VIEW v_customer_totals AS
                SELECT c.customer_id, c.email, SUM(o.amount) AS total_spent
                FROM customers c
                JOIN orders o ON c.customer_id = o.customer_id
                WHERE o.status = 'PAID'
                GROUP BY c.customer_id, c.email;
            CREATE TRIGGER trg_orders_after_insert AFTER INSERT ON orders
            BEGIN
                SELECT 1;
            END;
            """
        )

    target = ConnectionTarget(engine=EngineKind.SQLITE, database=str(db_path))
    catalog = SqliteCrawler(target).crawl(CrawlOptions())

    assert catalog.endpoint.engine is EngineKind.SQLITE
    assert catalog.endpoint.server_version.startswith("SQLite ")
    assert len(catalog.schemas) == 1
    assert catalog.schemas[0].name == "main"

    customers = catalog.find_table("main.customers")
    orders = catalog.find_table("main.orders")
    view = catalog.find_table("main.v_customer_totals")
    assert customers is not None and orders is not None and view is not None

    assert customers.primary_key == ("customer_id",)
    assert any(c.name == "email" and not c.nullable and c.unique for c in customers.columns)
    assert len(orders.foreign_keys) == 1
    assert orders.foreign_keys[0].referenced_table == "customers"
    assert orders.foreign_keys[0].on_delete == "CASCADE"
    assert any(idx.name == "idx_orders_customer" for idx in orders.indexes)
    assert any(tr.name == "trg_orders_after_insert" for tr in orders.triggers)
    assert view.kind is ObjectKind.VIEW
    assert "CREATE VIEW" in view.ddl
    assert len(catalog.view_lineages) == 1
    assert ("main", "customers") in catalog.view_lineages[0].source_tables
    assert ("main", "orders") in catalog.view_lineages[0].source_tables


def test_oracle_crawler_extracts_tables_views_constraints_and_falls_back_on_dbms_metadata() -> None:
    def router(sql: str, params: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
        upper = " ".join(sql.upper().split())
        if "FROM V$VERSION" in upper or "PRODUCT_COMPONENT_VERSION" in upper:
            return ["BANNER"], [("Oracle Database 19c Enterprise Edition Release 19.0.0.0.0",)]
        if "SELECT 1 FROM DBA_TABLES" in upper:
            raise PermissionError("ORA-00942: table or view does not exist")
        if "FROM ALL_USERS" in upper:
            return ["USERNAME"], [("SYS",), ("SALES",)]
        if "FROM ALL_TABLES" in upper:
            return (
                ["TABLE_NAME", "PARTITIONED", "NUM_ROWS", "TABLESPACE_NAME", "COMMENTS"],
                [
                    ("MV_TOTALS", "NO", 1, "USERS", None),  # the container table of the materialized view
                    ("ORDERS", "YES", 12000, "USERS", "Order fact table"),
                ],
            )
        if "FROM ALL_VIEWS" in upper:
            return ["VIEW_NAME", "TEXT", "COMMENTS"], [
                ("V_OPEN_ORDERS", "SELECT ORDER_ID, AMOUNT FROM SALES.ORDERS WHERE STATUS = 'OPEN'", "Open orders")
            ]
        if "FROM ALL_MVIEWS" in upper:
            return ["MVIEW_NAME", "QUERY", "COMMENTS"], [("MV_TOTALS", "SELECT AMOUNT FROM SALES.ORDERS", None)]
        if "FROM ALL_TAB_COLS" in upper:
            return (
                [
                    "TABLE_NAME",
                    "COLUMN_NAME",
                    "DATA_TYPE",
                    "DATA_LENGTH",
                    "CHAR_LENGTH",
                    "CHAR_USED",
                    "DATA_PRECISION",
                    "DATA_SCALE",
                    "NULLABLE",
                    "COLUMN_ID",
                    "DATA_DEFAULT",
                    "COMMENTS",
                ],
                [
                    ("ORDERS", "ORDER_ID", "NUMBER", 22, 0, None, 18, 0, "N", 1, None, "Primary key"),
                    ("ORDERS", "AMOUNT", "NUMBER", 22, 0, None, 18, 2, "N", 2, "0", "Total amount"),
                    ("ORDERS", "STATUS", "VARCHAR2", 40, 20, "C", None, None, "N", 3, "'OPEN'", None),
                    ("V_OPEN_ORDERS", "ORDER_ID", "NUMBER", 22, 0, None, 18, 0, "N", 1, None, None),
                    ("V_OPEN_ORDERS", "AMOUNT", "NUMBER", 22, 0, None, 18, 2, "N", 2, None, None),
                ],
            )
        if "FROM ALL_CONSTRAINTS" in upper:
            return (
                [
                    "TABLE_NAME",
                    "CONSTRAINT_NAME",
                    "CONSTRAINT_TYPE",
                    "COLUMN_NAME",
                    "POSITION",
                    "R_OWNER",
                    "R_TABLE_NAME",
                    "R_COLUMN_NAME",
                    "DELETE_RULE",
                    "SEARCH_CONDITION",
                ],
                [
                    ("ORDERS", "PK_ORDERS", "P", "ORDER_ID", 1, None, None, None, None, None),
                    ("ORDERS", "CHK_AMT", "C", None, None, None, None, None, None, "AMOUNT >= 0"),
                ],
            )
        if "FROM ALL_INDEXES" in upper:
            return (
                ["TABLE_NAME", "INDEX_NAME", "UNIQUENESS", "INDEX_TYPE", "COLUMN_NAME", "COLUMN_POSITION"],
                [("ORDERS", "IDX_ORDERS_STATUS", "NONUNIQUE", "NORMAL", "STATUS", 1)],
            )
        if "FROM ALL_PART_KEY_COLUMNS" in upper:
            return ["NAME", "PARTITIONING_TYPE", "COLUMN_NAME", "COLUMN_POSITION"], [("ORDERS", "RANGE", "ORDER_ID", 1)]
        if "FROM ALL_SEQUENCES" in upper:
            return ["SEQUENCE_NAME", "MIN_VALUE", "MAX_VALUE", "INCREMENT_BY", "CYCLE_FLAG"], [
                ("SEQ_ORDERS", 1, 999999, 1, "N")
            ]
        if "FROM ALL_TRIGGERS" in upper:
            return ["TABLE_NAME", "TRIGGER_NAME", "TRIGGER_TYPE", "TRIGGERING_EVENT", "TRIGGER_BODY"], []
        if "DBMS_METADATA.GET_DDL" in upper:
            raise PermissionError("ORA-31603: object not found")
        return [], []

    fake = FakeConnection(router)
    target = ConnectionTarget(engine=EngineKind.ORACLE, host="ora.corp", port=1521, service_name="ORCL")
    catalog = OracleCrawler(target, connection_factory=lambda _: fake).crawl(CrawlOptions())

    assert fake.closed is True
    assert catalog.endpoint.namespace == "oracle://ora.corp:1521"
    assert len(catalog.schemas) == 1
    assert catalog.schemas[0].name == "SALES"
    assert len(catalog.schemas[0].sequences) == 1

    orders = catalog.find_table("SALES.ORDERS")
    assert orders is not None
    assert orders.kind is ObjectKind.PARTITIONED_TABLE
    assert orders.primary_key == ("ORDER_ID",)
    cols = orders.column_map()
    assert cols["ORDER_ID"].data_type == "NUMBER(18)"
    assert cols["AMOUNT"].data_type == "NUMBER(18,2)"
    assert cols["STATUS"].data_type == "VARCHAR2(20 CHAR)"
    assert "CREATE TABLE" in orders.ddl
    kinds = [t.kind for t in catalog.all_tables() if t.name == "MV_TOTALS"]
    assert kinds == [ObjectKind.MATERIALIZED_VIEW], "a materialized view is listed once"
    assert len(catalog.view_lineages) == 2


def test_postgres_crawler_extracts_pg_catalog_tables_matviews_and_fks() -> None:
    def router(sql: str, params: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
        upper = " ".join(sql.upper().split())
        if "SELECT VERSION()" in upper:
            return ["version"], [("PostgreSQL 16.4 on x86_64-pc-linux-gnu",)]
        if "SET SESSION CHARACTERISTICS" in upper:
            return [], []
        if "FROM PG_CATALOG.PG_NAMESPACE" in upper:
            return ["nspname", "owner", "comment"], [("pg_catalog", "postgres", ""), ("sales", "app", "Sales schema")]
        if "FROM PG_CATALOG.PG_CLASS" in upper and "PG_GET_VIEWDEF" in upper:
            return (
                ["relname", "relkind", "owner", "comment", "view_sql", "reltuples", "part_strategy"],
                [
                    ("customers", "r", "app", "Customer master", "", 500, ""),
                    ("mv_customers", "m", "app", "Cached customers", "SELECT id, name FROM sales.customers", 500, ""),
                ],
            )
        if "FROM PG_CATALOG.PG_ATTRIBUTE" in upper:
            return (
                [
                    "relname",
                    "attname",
                    "data_type",
                    "attnum",
                    "not_null",
                    "default_expr",
                    "comment",
                    "is_identity",
                    "is_generated",
                ],
                [
                    ("customers", "id", "bigint", 1, True, "", "PK", True, False),
                    ("customers", "name", "character varying(120)", 2, False, "", "Full name", False, False),
                    ("mv_customers", "id", "bigint", 1, False, "", "", False, False),
                    ("mv_customers", "name", "character varying(120)", 2, False, "", "", False, False),
                ],
            )
        if "FROM PG_CATALOG.PG_CONSTRAINT" in upper and "PG_INDEX" not in upper:
            return (
                ["relname", "conname", "contype", "condef", "cols", "ref_schema", "ref_table", "ref_cols"],
                [("customers", "customers_pkey", "p", "PRIMARY KEY (id)", ["id"], "", "", [])],
            )
        if "FROM PG_CATALOG.PG_INDEX" in upper:
            return ["relname", "idxname", "indisunique", "amname", "cols", "filter_expr"], []
        if "FROM PG_CATALOG.PG_SEQUENCES" in upper:
            return ["sequencename", "data_type", "start_value", "increment_by", "min_value", "max_value", "cycle"], []
        if "FROM PG_CATALOG.PG_TRIGGER" in upper:
            return ["relname", "tgname", "tgdef"], []
        return [], []

    fake = FakeConnection(router)
    target = ConnectionTarget(engine=EngineKind.POSTGRESQL, host="pg.corp", port=5432, database="prod")
    catalog = PostgresCrawler(target, connection_factory=lambda _: fake).crawl(CrawlOptions())

    assert fake.closed is True
    assert catalog.endpoint.server_version.startswith("PostgreSQL 16.4")
    assert len(catalog.schemas) == 1
    customers = catalog.find_table("sales.customers")
    mv = catalog.find_table("sales.mv_customers")
    assert customers is not None and mv is not None
    assert customers.primary_key == ("id",)
    assert mv.kind is ObjectKind.MATERIALIZED_VIEW
    assert len(catalog.view_lineages) == 1


def test_mssql_crawler_extracts_sys_catalog_and_formats_nvarchar_lengths() -> None:
    def router(sql: str, params: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
        upper = " ".join(sql.upper().split())
        if "SELECT @@VERSION" in upper:
            return ["ver"], [("Microsoft SQL Server 2022 (RTM)",)]
        if "FROM SYS.SCHEMAS" in upper:
            return ["name", "owner"], [("sys", "sys"), ("dbo", "dbo")]
        if "FROM SYS.OBJECTS" in upper and "SYS.SQL_MODULES" in upper:
            return (
                ["name", "obj_type", "comment", "definition"],
                [
                    ("Orders", "U", "Sales orders", ""),
                    ("vOrders", "V", "Orders view", "CREATE VIEW dbo.vOrders AS SELECT OrderId, Note FROM dbo.Orders"),
                ],
            )
        if "FROM SYS.COLUMNS" in upper:
            return (
                [
                    "table_name",
                    "column_name",
                    "type_name",
                    "max_length",
                    "precision",
                    "scale",
                    "is_nullable",
                    "column_id",
                    "is_identity",
                    "is_computed",
                    "default_definition",
                    "comment",
                ],
                [
                    ("Orders", "OrderId", "bigint", 8, 19, 0, 0, 1, 1, 0, None, "Order ID"),
                    ("Orders", "Note", "nvarchar", 200, 0, 0, 1, 2, 0, 0, None, "Order note"),
                    ("Orders", "Payload", "nvarchar", -1, 0, 0, 1, 3, 0, 0, None, None),
                    ("vOrders", "OrderId", "bigint", 8, 19, 0, 0, 1, 0, 0, None, None),
                    ("vOrders", "Note", "nvarchar", 200, 0, 0, 1, 2, 0, 0, None, None),
                ],
            )
        if "FROM SYS.KEY_CONSTRAINTS" in upper:
            return ["table_name", "constraint_name", "type", "column_name"], [("Orders", "PK_Orders", "PK", "OrderId")]
        if "FROM SYS.FOREIGN_KEYS" in upper:
            return [
                "table_name",
                "fk_name",
                "col_name",
                "ref_schema",
                "ref_table",
                "ref_col",
                "delete_action",
                "update_action",
            ], []
        if "FROM SYS.CHECK_CONSTRAINTS" in upper:
            return ["table_name", "name", "definition"], []
        if "FROM SYS.INDEXES" in upper:
            return ["table_name", "index_name", "is_unique", "type_desc", "column_name", "filter_definition"], []
        if "FROM SYS.SEQUENCES" in upper:
            return ["name", "type_name", "start_value", "increment", "minimum_value", "maximum_value", "is_cycling"], []
        if "FROM SYS.TRIGGERS" in upper:
            return ["table_name", "trigger_name", "definition"], []
        return [], []

    fake = FakeConnection(router)
    target = ConnectionTarget(engine=EngineKind.MSSQL, host="sql.corp", port=1433, database="ERP")
    catalog = MssqlCrawler(target, connection_factory=lambda _: fake).crawl(CrawlOptions())

    orders = catalog.find_table("dbo.Orders")
    assert orders is not None
    cols = orders.column_map()
    assert cols["Note"].data_type == "nvarchar(100)"
    assert cols["Payload"].data_type == "nvarchar(max)"
    assert orders.primary_key == ("OrderId",)
    assert len(catalog.view_lineages) == 1


def test_hive_crawler_parses_describe_formatted_external_partitioned_table() -> None:
    describe_rows: Sequence[tuple[Any, ...]] = [
        ("# col_name", "data_type", "comment"),
        ("event_id", "bigint", "Unique event ID"),
        ("payload", "string", "JSON payload"),
        ("", None, None),
        ("# Partition Information", None, None),
        ("# col_name", "data_type", "comment"),
        ("dt", "string", "Event date partition"),
        ("", None, None),
        ("# Detailed Table Information", None, None),
        ("Database:", "analytics", None),
        ("Owner:", "dataeng", None),
        ("Location:", "s3a://corp-lake/analytics/events", None),
        ("Table Type:", "EXTERNAL_TABLE", None),
        ("Table Parameters:", None, None),
        ("", "comment", "Clickstream events"),
        ("", "parquet.compression", "SNAPPY"),
        ("", None, None),
        ("# Storage Information", None, None),
        ("SerDe Library:", "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe", None),
        ("InputFormat:", "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat", None),
    ]

    def router(sql: str, params: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
        upper = " ".join(sql.upper().split())
        if upper == "SELECT VERSION()":
            return ["version"], [("3.1.3",)]
        if upper == "SHOW DATABASES":
            return ["database_name"], [("analytics",)]
        if upper.startswith("SHOW TABLES IN"):
            return ["tab_name"], [("events",)]
        if upper.startswith("DESCRIBE FORMATTED"):
            return ["col_name", "data_type", "comment"], list(describe_rows)
        if upper.startswith("SHOW CREATE TABLE"):
            return ["createtab_stmt"], [
                ("CREATE EXTERNAL TABLE `analytics`.`events`(`event_id` bigint, `payload` string)",),
                ("PARTITIONED BY (`dt` string) STORED AS PARQUET LOCATION 's3a://corp-lake/analytics/events'",),
            ]
        return [], []

    fake = FakeConnection(router)
    target = ConnectionTarget(engine=EngineKind.HIVE, host="hive.corp", port=10000, database="analytics")
    catalog = HiveCrawler(target, connection_factory=lambda _: fake).crawl(CrawlOptions())

    events = catalog.find_table("analytics.events")
    assert events is not None
    assert events.kind is ObjectKind.EXTERNAL_TABLE
    assert events.storage_format == "PARQUET"
    assert events.storage_location == "s3a://corp-lake/analytics/events"
    assert events.comment == "Clickstream events"
    assert events.partitioning is not None
    assert events.partitioning.columns == ("dt",)
    assert events.column_map()["dt"].is_partition_key is True
    assert "CREATE EXTERNAL TABLE" in events.ddl


def test_mysql_snowflake_duckdb_and_clickhouse_crawlers_basic_paths() -> None:
    # Verify MySQL crawler with fake connection
    def mysql_router(sql: str, params: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
        upper = " ".join(sql.upper().split())
        if "SELECT VERSION()" in upper:
            return ["v"], [("8.0.36",)]
        if "FROM INFORMATION_SCHEMA.SCHEMATA" in upper:
            return ["SCHEMA_NAME"], [("mysql",), ("shop",)]
        if "FROM INFORMATION_SCHEMA.TABLES" in upper:
            return ["TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT", "TABLE_ROWS"], [("users", "BASE TABLE", "Users", 42)]
        if "FROM INFORMATION_SCHEMA.COLUMNS" in upper:
            return (
                [
                    "TABLE_NAME",
                    "COLUMN_NAME",
                    "COLUMN_TYPE",
                    "ORDINAL_POSITION",
                    "IS_NULLABLE",
                    "COLUMN_KEY",
                    "COLUMN_DEFAULT",
                    "EXTRA",
                    "COLUMN_COMMENT",
                ],
                [("users", "id", "bigint", 1, "NO", "PRI", None, "auto_increment", "User ID")],
            )
        if "SHOW CREATE TABLE" in upper:
            return ["Table", "Create Table"], [("users", "CREATE TABLE `users` (`id` bigint NOT NULL PRIMARY KEY)")]
        return [], []

    mysql_cat = MysqlCrawler(
        ConnectionTarget(engine=EngineKind.MYSQL, host="mysql.corp", port=3306, database="shop"),
        connection_factory=lambda _: FakeConnection(mysql_router),
    ).crawl(CrawlOptions())
    assert mysql_cat.find_table("shop.users") is not None

    # Verify Snowflake crawler
    def sf_router(sql: str, params: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
        upper = " ".join(sql.upper().split())
        if "CURRENT_VERSION()" in upper:
            return ["v"], [("8.15.0",)]
        if "INFORMATION_SCHEMA.SCHEMATA" in upper:
            return ["SCHEMA_NAME"], [("INFORMATION_SCHEMA",), ("CORE",)]
        if "INFORMATION_SCHEMA.TABLES" in upper:
            return ["TABLE_NAME", "TABLE_TYPE", "COMMENT", "ROW_COUNT"], [("TRADES", "BASE TABLE", "Trades", 100)]
        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            return (
                [
                    "TABLE_NAME",
                    "COLUMN_NAME",
                    "DATA_TYPE",
                    "ORDINAL_POSITION",
                    "IS_NULLABLE",
                    "COLUMN_DEFAULT",
                    "COMMENT",
                ],
                [("TRADES", "TRADE_ID", "NUMBER(38,0)", 1, "NO", None, "ID")],
            )
        return [], []

    sf_cat = SnowflakeCrawler(
        ConnectionTarget(engine=EngineKind.SNOWFLAKE, host="acct", database="PROD"),
        connection_factory=lambda _: FakeConnection(sf_router),
    ).crawl(CrawlOptions(fetch_native_ddl=False))
    assert sf_cat.find_table("CORE.TRADES") is not None

    # Verify DuckDB crawler
    def duck_router(sql: str, params: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
        upper = " ".join(sql.upper().split())
        if "SELECT VERSION()" in upper:
            return ["v"], [("v1.2.0",)]
        if "DUCKDB_SCHEMAS()" in upper:
            return ["schema_name"], [("main",)]
        if "DUCKDB_TABLES()" in upper:
            return ["table_name", "sql", "comment", "estimated_size"], [
                ("metrics", "CREATE TABLE metrics(id INT)", "", 10)
            ]
        if "DUCKDB_VIEWS()" in upper:
            return ["view_name", "sql", "comment"], []
        if "DUCKDB_COLUMNS()" in upper:
            return [
                "table_name",
                "column_name",
                "data_type",
                "column_index",
                "is_nullable",
                "column_default",
                "comment",
            ], [("metrics", "id", "INTEGER", 1, True, None, None)]
        return [], []

    duck_cat = DuckDbCrawler(
        ConnectionTarget(engine=EngineKind.DUCKDB, database=":memory:"),
        connection_factory=lambda _: FakeConnection(duck_router),
    ).crawl(CrawlOptions())
    assert duck_cat.find_table("main.metrics") is not None

    # Verify ClickHouse crawler
    def ch_router(sql: str, params: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
        upper = " ".join(sql.upper().split())
        if "SELECT VERSION()" in upper:
            return ["v"], [("24.8.1",)]
        if "FROM SYSTEM.DATABASES" in upper:
            return ["name"], [("system",), ("events",)]
        if "FROM SYSTEM.TABLES" in upper:
            return ["name", "engine", "create_table_query", "partition_key", "comment", "total_rows"], [
                (
                    "clicks",
                    "MergeTree",
                    "CREATE TABLE events.clicks (id UInt64) ENGINE = MergeTree",
                    "toYYYYMM(ts)",
                    "Clicks",
                    5000,
                )
            ]
        if "FROM SYSTEM.COLUMNS" in upper:
            return ["table", "name", "type", "position", "default_expression", "comment", "is_in_primary_key"], [
                ("clicks", "id", "UInt64", 1, "", "Click ID", 1)
            ]
        return [], []

    ch_cat = ClickHouseCrawler(
        ConnectionTarget(engine=EngineKind.CLICKHOUSE, host="ch.corp", port=8123, database="events"),
        connection_factory=lambda _: FakeConnection(ch_router),
    ).crawl(CrawlOptions())
    clicks = ch_cat.find_table("events.clicks")
    assert clicks is not None
    assert clicks.storage_format == "MergeTree"
    assert clicks.primary_key == ("id",)


def test_missing_driver_error_gives_actionable_install_hint() -> None:
    err = MissingDriverError(engine=EngineKind.ORACLE, driver="oracledb", extra="oracle")
    assert "oracledb" in str(err)
    assert "ddl-harvester[oracle]" in str(err)


def test_postgres_reports_a_refused_login_not_a_missing_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Driver:
        @staticmethod
        def connect(**_: Any) -> Any:
            raise RuntimeError("password authentication failed for user reader")

    crawler = PostgresCrawler(ConnectionTarget(engine=EngineKind.POSTGRESQL, host="db"))
    monkeypatch.setattr(crawler, "_import_driver", lambda name, **_: _Driver)
    with pytest.raises(CrawlerConnectionError, match="password authentication failed"):
        crawler.connect()


def test_postgres_names_the_extra_when_no_driver_is_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    crawler = PostgresCrawler(ConnectionTarget(engine=EngineKind.POSTGRESQL, host="db"))

    def missing(name: str, **_: Any) -> Any:
        raise MissingDriverError(engine=EngineKind.POSTGRESQL, driver=name, extra="postgres")

    monkeypatch.setattr(crawler, "_import_driver", missing)
    with pytest.raises(MissingDriverError, match=r"'psycopg' is required.*ddl-harvester\[postgres\]"):
        crawler.connect()
