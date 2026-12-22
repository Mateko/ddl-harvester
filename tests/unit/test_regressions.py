"""One test for each defect found in the review of version 0.1.0 that needs no database server."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from ddl_harvester import harvest
from ddl_harvester.cli.app import app
from ddl_harvester.config import BatchConfig, ConfigError, HarvestConfig
from ddl_harvester.connections.models import ConnectionTarget
from ddl_harvester.connections.mycnf import parse_my_cnf
from ddl_harvester.connections.resolver import ConnectionResolutionError, ConnectionResolver
from ddl_harvester.crawlers import CrawlOptions, HiveCrawler, MssqlCrawler, SnowflakeCrawler, SqliteCrawler
from ddl_harvester.crawlers.base import CrawlerConnectionError, CrawlerQueryError
from ddl_harvester.crawlers.mysql import tls_context
from ddl_harvester.domain.models import (
    Column,
    DatabaseCatalog,
    DatabaseEndpoint,
    EngineKind,
    ForeignKey,
    ObjectKind,
    SchemaObject,
    TableObject,
)
from ddl_harvester.domain.redaction import redact, redact_sql
from ddl_harvester.domain.view_lineage import ViewLineageAnalyzer
from ddl_harvester.exporters import available_exporters
from ddl_harvester.pipeline.harvester import HarvestResult
from ddl_harvester.serialization import catalog_from_dict, catalog_to_dict

runner = CliRunner()


@pytest.fixture
def shop(tmp_path: Path) -> Path:
    path = tmp_path / "shop.sqlite"
    with sqlite3.connect(path) as connection:
        connection.executescript(
            """
            CREATE TABLE zparent (id INTEGER PRIMARY KEY, email TEXT, code TEXT, deleted INT);
            CREATE UNIQUE INDEX live ON zparent (email) WHERE deleted = 0;
            CREATE UNIQUE INDEX low ON zparent (lower(email));
            CREATE UNIQUE INDEX by_code ON zparent (code);
            CREATE TABLE achild (id INTEGER PRIMARY KEY, pid INT REFERENCES zparent);
            CREATE VIEW b (x, y) AS SELECT id, email FROM zparent;
            CREATE VIEW a AS SELECT x FROM b UNION ALL SELECT pid FROM achild;
            """
        )
    return path


# ------------------------------------------------------------------------------------------------ failures are seen
def test_a_missing_file_is_an_error_and_is_not_created(tmp_path: Path) -> None:
    path = tmp_path / "typo.sqlite"
    with pytest.raises(CrawlerConnectionError, match="no such file"):
        harvest(str(path))
    assert not path.exists()


def test_a_schema_that_fails_fails_the_command_and_is_no_drift(
    shop: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    good, bad = tmp_path / "good", tmp_path / "bad"
    assert runner.invoke(app, ["crawl", str(shop), "-f", "json", "-o", str(good)]).exit_code == 0

    def fail(*_: Any) -> Any:
        raise RuntimeError("no rights")

    monkeypatch.setattr(SqliteCrawler, "crawl_schema", fail)
    crawl = runner.invoke(app, ["crawl", str(shop), "-f", "json", "-f", "sql", "-o", str(bad)])
    assert crawl.exit_code == 1 and "no rights" in crawl.output
    assert "Incomplete" in (bad / "ddl.sql").read_text()
    assert runner.invoke(app, ["inventory", str(shop)]).exit_code == 1

    files = [str(good / "ddl.json"), str(bad / "ddl.json")]
    drift = json.loads(runner.invoke(app, ["diff", *files, "--json"]).stdout)
    assert (drift["removed_tables"], drift["incomplete_schemas"]) == ([], ["main"])
    assert runner.invoke(app, ["diff", *files, "--exit-code"]).exit_code == 2, "nothing can be said"

    manifest = tmp_path / "batch.yml"
    manifest.write_text(f"output_dir: {tmp_path / 'out'}\ntargets:\n  - {{name: shop, target: '{shop}'}}\n")
    result = runner.invoke(app, ["batch", str(manifest)])
    assert result.exit_code == 1 and "INCOMPLETE" in result.output


def test_an_error_while_listing_schemas_is_reported_without_a_traceback(
    shop: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(_: Any) -> Any:
        raise RuntimeError("lost; password=S3CRET")

    monkeypatch.setattr(SqliteCrawler, "list_schemas", fail)
    with pytest.raises(CrawlerQueryError, match="lost"):
        harvest(str(shop))
    result = runner.invoke(app, ["inventory", str(shop)])
    assert result.exit_code == 1 and isinstance(result.exception, SystemExit) and "S3CRET" not in result.output


def test_a_limit_leaves_the_schema_incomplete(shop: Path) -> None:
    whole, part = harvest(str(shop)).catalog, harvest(str(shop), max_tables=1).catalog
    assert part.stats().tables == 1 and not part.schemas[0].complete
    assert whole.diff(part).removed_tables == ()


def test_keys_that_could_not_be_read_are_said_to_be_missing() -> None:
    class Cursor:
        description: Any = ()

        def execute(self, sql: str, _: Any = None) -> None:
            if "INFORMATION_SCHEMA.VIEWS" in sql:
                raise PermissionError("denied")
            names, self.rows = {
                "TABLES": (["TABLE_NAME", "TABLE_TYPE"], [("T", "BASE TABLE")]),
                "COLUMNS": (["TABLE_NAME", "COLUMN_NAME", "DATA_TYPE"], [("T", "ID", "NUMBER")]),
                "SCHEMATA": (["SCHEMA_NAME"], [("S",)]),
            }.get(sql.partition("INFORMATION_SCHEMA.")[2].split(" ")[0], ([], []))
            self.description = [(n,) for n in names]

        def fetchall(self) -> list[Any]:
            return self.rows

        def close(self) -> None: ...

    class Connection:
        cursor = Cursor

        def close(self) -> None: ...

    target = ConnectionTarget(engine=EngineKind.SNOWFLAKE, host="a", database="D")
    catalog = SnowflakeCrawler(target, connection_factory=lambda _: Connection()).crawl(CrawlOptions())
    assert any("Could not read view definitions: denied" in d.message for d in catalog.diagnostics)
    [found] = catalog.all_tables()
    assert "foreign keys" in found.unread, "this crawler reads no keys"
    [event] = [json.loads(x) for x in HarvestResult(catalog, "p", 0).export("openlineage").splitlines()]
    assert event["dataset"]["facets"]["ddl_constraints"]["complete"] is False

    keyed = TableObject("S", "T", columns=(Column("ID", "NUMBER", primary_key=True),), primary_key=("ID",))
    before = DatabaseCatalog(catalog.endpoint, (SchemaObject("S", tables=(keyed,)),))
    assert not before.diff(catalog).modified_tables, "a key that was not read is not gone"


def test_nothing_is_written_when_one_format_fails(shop: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*_: Any) -> str:
        raise TypeError

    monkeypatch.setattr(available_exporters()["sql"], "render", fail)
    with pytest.raises(TypeError):
        harvest(str(shop)).write_reports(tmp_path / "out", ["json", "sql"])
    assert not (tmp_path / "out").exists()


def test_paths_are_printed_whole(shop: Path, tmp_path: Path) -> None:
    out = tmp_path / ("long-" * 20) / ("name-" * 20)
    result = runner.invoke(app, ["crawl", str(shop), "-q", "-f", "json", "-o", str(out)])
    assert result.stdout.splitlines() == [str(out / "ddl.json")]


# ---------------------------------------------------------------------------------------------------------- secrets
@pytest.mark.parametrize(
    "target",
    [
        "postgresql://bob:S3CRET/x@h/db",
        "postgresql://bob:12/S3CRET@h/db",
        "postgresql://bob:12?S3CRET@h/db",
        "postgresql://bob:12#S3CRET@h/db",
        "postgresql://bob:S3CRET#x@h/db",
        "scott/S3CRET@NOWHERE",
        "user=bob;pass=S3CRET",
    ],
)
def test_a_target_that_cannot_be_read_does_not_show_its_password(
    target: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TNS_ADMIN", str(tmp_path))
    with pytest.raises(ConnectionResolutionError) as error:
        ConnectionResolver().resolve(target)
    assert "S3CRET" not in str(error.value)
    assert "S3CRET" not in runner.invoke(app, ["crawl", target]).output


def test_oracle_login_with_an_alias(tmp_path: Path) -> None:
    (tmp_path / "tnsnames.ora").write_text(
        "PROD = (DESCRIPTION=(ADDRESS=(HOST=ora)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=S)))\n"
    )
    resolver = ConnectionResolver()
    target = resolver.resolve('scott/"ti@g/er"@PROD', tns_admin=tmp_path)
    assert (target.host, target.username, target.password_value()) == ("ora", "scott", "ti@g/er")
    assert resolver.resolve("scott/ti@g/er@ora:1521/S").password_value() == "ti@g/er"
    unknown = resolver.resolve("scott/tiger@OTHER", engine="oracle", tns_admin=tmp_path)
    assert (unknown.dsn, unknown.password_value()) == ("OTHER", "tiger"), "left to the driver"


@pytest.mark.parametrize(
    "text",
    [
        "failed: postgresql://bob:S3@CRET@h/db",
        "failed: postgresql://bob:S3/CRET@h/db",
        "failed: bob/S3@CRET@ora:1521/x",
        "password='S3 CRET' host=h",
        "Server=h;PWD=S3 CRET;Database=d",
        "Server=h;PWD={S3;CRET};Database=d",
        "db_password=S3CRET",
        "hive.sql.dbcp.password: S3CRET",
    ],
)
def test_redaction_hides_whole_passwords(text: str) -> None:
    masked = redact(text)
    assert "CRET" not in masked and "S3" not in masked and "***" in masked


def test_secrets_in_ddl_are_hidden_and_queries_are_left_alone() -> None:
    table = "CREATE TABLE t (id int) TBLPROPERTIES ('hive.sql.dbcp.password'='S3CRET', 'x'='1')"
    assert redact_sql(table) == table.replace("S3CRET", "***")
    assert redact_sql("CONNECTION='mysql://u:S3CRET@h/db/t'") == "CONNECTION='mysql://***@h/db/t'"
    query = "SELECT * FROM t WHERE token = 'abc' AND password IS NOT NULL"
    assert redact_sql(query) == query


def test_no_export_holds_a_secret_of_a_table_property() -> None:
    describe = [
        ("id", "int", ""),
        ("", "", ""),
        ("# Detailed Table Information", "", ""),
        ("Table Parameters:", "", ""),
        ("", "hive.sql.dbcp.password", "S3CRET"),
    ]

    class Cursor:
        description: Any = ()

        def execute(self, sql: str, _: Any = None) -> None:
            self.rows = {
                "SHOW DATABASES": [("d",)],
                "SHOW TABLES IN `d`": [("t",)],
                "DESCRIBE FORMATTED `d`.`t`": describe,
                "SHOW CREATE TABLE `d`.`t`": [("CREATE TABLE t TBLPROPERTIES ('hive.sql.dbcp.password'='S3CRET')",)],
            }.get(sql, [])

        def fetchall(self) -> list[Any]:
            return self.rows

        def close(self) -> None: ...

    class Connection:
        cursor = Cursor

        def close(self) -> None: ...

    target = ConnectionTarget(engine=EngineKind.HIVE, host="h")
    result = HarvestResult(
        HiveCrawler(target, connection_factory=lambda _: Connection()).crawl(CrawlOptions()), "p", 0.0
    )
    assert result.catalog.stats().tables == 1
    for name in available_exporters():
        assert "S3CRET" not in result.export(name), name


@pytest.mark.parametrize(
    "text",
    [
        "targets:\n  - target: postgres://b:S3CRET@h/d\n",
        "targets:\n  - {name: y, target: y.db, pasword: S3CRET}\n",
        "targets:\n  - {name: y, target: y.db, password: [S3CRET]}\n",
        "targets:\n  - name: y\n    password: S3CRET\n   target: y.db\n",
    ],
)
def test_a_wrong_manifest_does_not_show_its_values(text: str, tmp_path: Path) -> None:
    path = tmp_path / "batch.yml"
    path.write_text(text)
    with pytest.raises(ConfigError) as error:
        BatchConfig.load(path)
    assert "S3CRET" not in str(error.value) and error.value.__suppress_context__


def test_variables_that_are_not_set_are_an_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DDLH_NOPE", raising=False)
    path = tmp_path / "batch.yml"
    off = "  - {name: off, target: '${DDLH_NOPE}', enabled: false}\n"
    path.write_text("targets:\n  - {name: y, target: y.db, password: '${DDLH_NOPE}'}\n" + off)
    with pytest.raises(ConfigError, match="DDLH_NOPE"):
        BatchConfig.load(path)
    path.write_text("targets:\n  - {name: y, target: y.db, password: '${DDLH_NOPE:-}'}\n" + off)
    assert [t.name for t in BatchConfig.load(path).targets] == ["y"]
    with pytest.raises(ConnectionResolutionError, match="DDLH_NOPE"):
        ConnectionResolver().resolve("postgres://h/db", password_env="DDLH_NOPE")


def test_tls_is_as_strict_as_asked() -> None:
    assert tls_context(None) is None and tls_context("disable") is None and tls_context("DISABLED") is None
    modes = {}
    for mode in ("require", "verify-ca", "verify_identity", "verify-full"):
        context = tls_context(mode)
        assert context is not None
        modes[mode] = (bool(context.verify_mode), context.check_hostname)
    assert modes == {
        "require": (False, False),
        "verify-ca": (True, False),
        "verify_identity": (True, True),
        "verify-full": (True, True),
    }


def _connected_with(crawler: Any, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """What the crawler hands to its driver."""
    seen: dict[str, Any] = {}

    class Driver:
        @staticmethod
        def connect(*args: Any, **kwargs: Any) -> Any:
            seen.update(kwargs, args=args)
            return type("Connection", (), {"close": lambda _: None})()

    monkeypatch.setattr(crawler, "_import_driver", lambda *_, **__: Driver)
    crawler.connect()
    return seen


def test_hive_kerberos_and_certificates(monkeypatch: pytest.MonkeyPatch) -> None:
    resolver = ConnectionResolver()
    seen = _connected_with(HiveCrawler(resolver.resolve("hive://h/db", auth_mechanism="KERBEROS")), monkeypatch)
    assert (seen["auth_mechanism"], seen["kerberos_service_name"]) == ("GSSAPI", "hive")
    with pytest.raises(CrawlerConnectionError, match="ca_cert"):
        _connected_with(HiveCrawler(resolver.resolve("hive://h/db", ssl_mode="verify-full")), monkeypatch)


def test_an_odbc_string_is_completed_with_the_options(monkeypatch: pytest.MonkeyPatch) -> None:
    dsn = "Driver={ODBC Driver 18 for SQL Server};Server=h;Database=d"
    target = ConnectionResolver().resolve(dsn, username="bob", password="a;b}c", ssl_mode="verify-full")
    [used] = _connected_with(MssqlCrawler(target), monkeypatch)["args"]
    assert used == dsn + ";UID={bob};PWD={a;b}}c};Encrypt=yes;TrustServerCertificate=no"
    trusted = ConnectionResolver().resolve(dsn + ";Trusted_Connection=yes", username="bob")
    assert "UID" not in _connected_with(MssqlCrawler(trusted), monkeypatch)["args"][0]


def test_my_cnf_with_includes_and_repeated_options(tmp_path: Path) -> None:
    path = tmp_path / "my.cnf"
    path.write_text("!includedir /etc/mysql/conf.d/\n[client]\nuser=a\nuser=b\n")
    assert parse_my_cnf(path) == {"user": "b"}


def test_redshift_is_refused_by_name() -> None:
    with pytest.raises(ConnectionResolutionError, match="redshift"):
        ConnectionResolver().resolve("redshift://h/db")


# --------------------------------------------------------------------------------------------------------- metadata
def test_sqlite_unique_indexes_and_implicit_references(shop: Path) -> None:
    catalog = harvest(str(shop)).catalog
    tables = catalog.table_index()
    parent = tables["main.zparent"]
    assert [c.name for c in parent.columns if c.unique] == ["code"], "not where the index covers some rows only"
    assert {i.name: (i.filter_condition, i.has_expressions) for i in parent.indexes} == {
        "live": ("deleted = 0", False),
        "low": ("", True),
        "by_code": ("", False),
    }
    assert tables["main.achild"].foreign_keys[0].referenced_columns == ("id",)
    assert harvest(str(shop), include_indexes=False).catalog.table_index()["main.zparent"].column_map()["code"].unique
    assert catalog_from_dict(catalog_to_dict(catalog)) == catalog


def test_a_version_of_two_lines_stays_in_its_comment(shop: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(SqliteCrawler, "fetch_server_version", lambda _: "Oracle 26ai\nVersion 23.26")
    assert "(Oracle 26ai Version 23.26)" in harvest(str(shop)).export("sql")


def test_exported_sql_recreates_the_database(shop: Path, tmp_path: Path) -> None:
    result = harvest(str(shop))
    copy = tmp_path / "copy.sqlite"
    with sqlite3.connect(copy) as connection:
        connection.executescript(result.export("sql"))
    assert not result.catalog.diff(harvest(str(copy)).catalog).has_changes


def test_tables_that_refer_to_each_other_get_their_keys_afterwards() -> None:
    def refers(name: str, other: str) -> TableObject:
        columns = (Column("id", "int"), Column("ref", "int"))
        key = ForeignKey(f"fk_{name}", ("ref",), "s", other, ("id",))
        return TableObject("s", name, columns=columns, primary_key=("id",), foreign_keys=(key,))

    tables = (refers("a", "b"), refers("b", "a"), refers("c", "c"))
    catalog = DatabaseCatalog(DatabaseEndpoint(EngineKind.POSTGRESQL), (SchemaObject("s", tables=tables),))
    sql = HarvestResult(catalog, "p", 0.0).export("sql")
    assert sql.count("FOREIGN KEY") == 3
    alter = sql.index('ALTER TABLE "s"."a" ADD CONSTRAINT "fk_a"')
    assert alter > sql.index('CREATE TABLE "s"."b"') and sql.count("ALTER TABLE") == 1


# ----------------------------------------------------------------------------------------------------- view lineage
def _lineage(
    engine: EngineKind,
    sql: str,
    *,
    columns: tuple[str, ...] = ("Id", "Name"),
    table: str = "Orders",
    view_columns: tuple[str, ...] = (),
    **endpoint: Any,
) -> tuple[Any, set[tuple[str, str, str]]]:
    source = TableObject("dbo", table, columns=tuple(Column(c, "int") for c in columns))
    view = TableObject("dbo", "v", ObjectKind.VIEW, columns=tuple(Column(c, "int") for c in view_columns), view_sql=sql)
    catalog = DatabaseCatalog(
        DatabaseEndpoint(engine, host="h", **endpoint), (SchemaObject("dbo", tables=(source, view)),)
    )
    [found] = ViewLineageAnalyzer().enrich_catalog(catalog).view_lineages
    return found, {
        (f.source_qualified_table, f.source_column, f.target_column) for f in found.column_flows if f.target_column
    }


def test_union_columns_go_by_position() -> None:
    sql = """WITH x AS (SELECT Id, Name FROM Orders)
             SELECT Id AS k, 1 AS n FROM x UNION ALL (SELECT Name, count(Id) FROM Orders GROUP BY Name)"""
    found, flows = _lineage(EngineKind.POSTGRESQL, sql, columns=("id", "name"), table="orders")
    assert flows == {("dbo.orders", "id", "k"), ("dbo.orders", "name", "k"), ("dbo.orders", "id", "n")}
    kinds = {(f.source_column, f.target_column): f.transformation.value for f in found.column_flows}
    assert (kinds["name", "k"], kinds["id", "n"]) == ("IDENTITY", "AGGREGATION")
    _, flows = _lineage(EngineKind.POSTGRESQL, "SELECT Id FROM Orders EXCEPT SELECT Name FROM Orders")
    assert {source for _, source, _ in flows} == {"Id"}


def test_columns_are_spelled_as_stored_and_named_by_the_view() -> None:
    _, flows = _lineage(EngineKind.MSSQL, "SELECT Id, Name AS n FROM dbo.Orders", view_columns=("Key", "Label"))
    assert flows == {("dbo.Orders", "Id", "Key"), ("dbo.Orders", "Name", "Label")}
    _, flows = _lineage(EngineKind.MSSQL, "SELECT * FROM Orders", view_columns=("Id", "Name"))
    assert flows == {("dbo.Orders", "Id", "Id"), ("dbo.Orders", "Name", "Name")}


@pytest.mark.parametrize(
    ("engine", "sql", "endpoint"),
    [
        (EngineKind.MSSQL, "SELECT o.Id AS k FROM Other.dbo.Orders o", {"database": "Mine"}),
        (EngineKind.SNOWFLAKE, 'SELECT "Id" AS k FROM "Other"."dbo"."Orders"', {"database": "Mine"}),
        (EngineKind.BIGQUERY, "SELECT Id AS k FROM `Other.dbo.Orders`", {}),
    ],
)
def test_a_table_of_another_database_is_not_the_local_one(engine: EngineKind, sql: str, endpoint: Any) -> None:
    found, flows = _lineage(engine, sql, view_columns=("k",), **endpoint)
    assert found.source_tables == () and found.external_tables == (("Other", "dbo", "Orders"),)
    assert [(s.lower(), t) for s, _, t in flows] == [("other.dbo.orders", "k")]
    own = sql.replace("Other", "h" if engine is EngineKind.BIGQUERY else "MINE")
    found, _ = _lineage(engine, own, view_columns=("k",), **endpoint)
    assert found.source_tables == (("dbo", "Orders"),) and found.external_tables == ()


def test_a_with_query_named_like_its_table_does_not_hide_it() -> None:
    found, flows = _lineage(EngineKind.POSTGRESQL, "WITH orders AS (SELECT * FROM orders) SELECT id FROM orders")
    assert found.source_tables == (("dbo", "Orders"),) and flows == {("dbo.Orders", "Id", "id")}
    found, _ = _lineage(EngineKind.POSTGRESQL, "WITH x AS (SELECT id FROM orders) SELECT id FROM x")
    assert found.source_tables == (("dbo", "Orders"),), "x is no table"


def test_settings_reach_the_crawler() -> None:
    assert HarvestConfig(query_timeout_seconds=5).to_crawl_options().query_timeout_seconds == 5
    with pytest.raises(ConfigError, match="fetch_row_counts"):
        HarvestConfig.from_mapping({"fetch_row_counts": True})
