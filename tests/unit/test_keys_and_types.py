"""Snowflake keys, nested BigQuery fields, and the enum types and triggers of PostgreSQL in the exported SQL."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from ddl_harvester.connections.models import ConnectionTarget
from ddl_harvester.crawlers import BigQueryCrawler, CrawlOptions, SnowflakeCrawler
from ddl_harvester.crawlers.snowflake import _SHOW_LIMIT
from ddl_harvester.domain.ddl_synthesizer import DdlSynthesizer
from ddl_harvester.domain.models import (
    Column,
    DatabaseCatalog,
    DatabaseEndpoint,
    EngineKind,
    EnumType,
    ForeignKey,
    SchemaObject,
    TableObject,
    Trigger,
    UniqueConstraint,
)
from ddl_harvester.serialization import catalog_from_dict, catalog_to_dict

type Rows = list[dict[str, Any]]


def key(table: str, column: str, sequence: int, name: str) -> dict[str, Any]:
    return {"table_name": table, "column_name": column, "key_sequence": sequence, "constraint_name": name}


def reference(column: str, target: str, sequence: int, name: str, **other: Any) -> dict[str, Any]:
    return {
        "pk_database_name": "D",
        "pk_schema_name": "Other",
        "pk_table_name": "PARENT",
        "pk_column_name": target,
        "fk_database_name": "D",
        "fk_schema_name": "S",
        "fk_table_name": "CHILD",
        "fk_column_name": column,
        "key_sequence": sequence,
        "update_rule": "NO ACTION",
        "delete_rule": "CASCADE",
        "fk_name": name,
        **other,
    }


def crawl_snowflake(shown: dict[str, Rows]) -> tuple[DatabaseCatalog, list[str]]:
    asked: list[str] = []
    answers: dict[str, Rows] = {
        "INFORMATION_SCHEMA.SCHEMATA": [{"SCHEMA_NAME": "S"}],
        "INFORMATION_SCHEMA.TABLES": [{"TABLE_NAME": "CHILD", "TABLE_TYPE": "BASE TABLE"}],
        "INFORMATION_SCHEMA.COLUMNS": [
            {"TABLE_NAME": "CHILD", "COLUMN_NAME": name, "DATA_TYPE": "NUMBER"} for name in ("A", "B", "C")
        ],
        **shown,
    }

    class Cursor:
        def execute(self, sql: str, _: Any = None) -> None:
            asked.append(sql)
            self.rows = next((rows for part, rows in answers.items() if part in sql), [])
            self.description = [(name,) for name in (self.rows[0] if self.rows else ())]

        def fetchall(self) -> list[Any]:
            return [tuple(row.values()) for row in self.rows]

        def close(self) -> None: ...

    class Connection:
        cursor = Cursor

        def close(self) -> None: ...

    target = ConnectionTarget(engine=EngineKind.SNOWFLAKE, host="a", database="D")
    crawler = SnowflakeCrawler(target, connection_factory=lambda _: Connection())
    return crawler.crawl(CrawlOptions(fetch_native_ddl=False)), asked


def test_snowflake_keys_are_read_in_their_own_column_order() -> None:
    catalog, asked = crawl_snowflake(
        {
            "SHOW PRIMARY KEYS": [key("CHILD", "A", 2, "SYS_CONSTRAINT_1"), key("CHILD", "B", 1, "SYS_CONSTRAINT_1")],
            "SHOW UNIQUE KEYS": [key("CHILD", "C", 1, "ONLY_ONE")],
            "SHOW IMPORTED KEYS": [reference("B", "Y", 2, "FK"), reference("A", "X", 1, "FK")],
        }
    )
    [child] = catalog.all_tables()
    assert 'SHOW PRIMARY KEYS IN SCHEMA "D"."S"' in asked
    assert child.primary_key == ("B", "A")
    assert [(c.name, c.primary_key, c.unique) for c in child.columns] == [
        ("A", True, False),
        ("B", True, False),
        ("C", False, True),
    ]
    assert child.unique_constraints == (UniqueConstraint("ONLY_ONE", ("C",)),)
    assert child.foreign_keys == (ForeignKey("FK", ("A", "B"), "Other", "PARENT", ("X", "Y"), on_delete="CASCADE"),)
    assert child.unread == () and not catalog.diagnostics


def test_snowflake_keys_that_may_be_missing_are_said_to_be() -> None:
    catalog, _ = crawl_snowflake(
        {
            "SHOW UNIQUE KEYS": [key("OTHER", "C", 1, f"U{i}") for i in range(_SHOW_LIMIT)],
            "SHOW IMPORTED KEYS": [reference("A", "X", 1, "FK", pk_database_name="E")],
        }
    )
    [child] = catalog.all_tables()
    assert child.foreign_keys == () and child.unread == ("foreign keys", "unique constraints")
    assert ["10000 rows" in d.message or "CHILD refer to another" in d.message for d in catalog.diagnostics] == [
        True
    ] * 2


def test_bigquery_types_hold_the_nested_fields() -> None:
    def field(name: str, kind: str, mode: str = "NULLABLE", *fields: Any) -> Any:
        return SimpleNamespace(name=name, field_type=kind, mode=mode, fields=fields)

    place = field("place", "RECORD", "NULLABLE", field("city", "STRING", "REQUIRED"), field("lat", "FLOAT"))
    lines = field("lines", "RECORD", "REPEATED", field("order", "INTEGER"), field("tags", "STRING", "REPEATED"), place)
    full = {
        "t": SimpleNamespace(table_type="TABLE", schema=[place, lines, field("score", "FLOAT")]),
        "v": SimpleNamespace(table_type="VIEW", schema=[], view_query="SELECT place.city AS c FROM ds.t"),
    }
    client = SimpleNamespace(
        list_datasets=lambda: [SimpleNamespace(dataset_id="ds")],
        list_tables=lambda _: [SimpleNamespace(table_id=name, reference=name) for name in full],
        get_table=full.__getitem__,
    )
    target = ConnectionTarget(engine=EngineKind.BIGQUERY, host="p")
    catalog = BigQueryCrawler(target, client_factory=lambda _: client).crawl(CrawlOptions())
    found = catalog.find_table("ds.t")
    assert found is not None
    nested = "STRUCT<city STRING NOT NULL, lat FLOAT64>"
    assert [c.data_type for c in found.columns] == [
        nested,
        f"ARRAY<STRUCT<`order` INTEGER, tags ARRAY<STRING>, place {nested}>>",
        "FLOAT64",
    ]
    [lineage] = catalog.view_lineages
    assert {(f.source_column, f.target_column) for f in lineage.column_flows} == {("place", "c")}


def test_enums_and_triggers_are_in_the_sql_and_the_json() -> None:
    function = "CREATE OR REPLACE FUNCTION s.f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$"
    triggers = tuple(
        Trigger(name, definition=f"CREATE TRIGGER {name} BEFORE INSERT ON s.t EXECUTE FUNCTION s.f()",
                function_ddl=function, enabled=name == "one")
        for name in ("one", "two")
    )  # fmt: skip
    table = TableObject("s", "t", columns=(Column("m", "s.mood"),), triggers=triggers)
    schema = SchemaObject("s", tables=(table,), enums=(EnumType("s", "mood", ("ok", "it's")),))
    catalog = DatabaseCatalog(DatabaseEndpoint(EngineKind.POSTGRESQL), (schema,))
    assert catalog_from_dict(catalog_to_dict(catalog)).schemas == catalog.schemas

    sql = DdlSynthesizer().synthesize_catalog(catalog)
    order = ["CREATE TYPE \"s\".\"mood\" AS ENUM ('ok', 'it''s');", "CREATE TABLE", function, "CREATE TRIGGER one"]
    order += ["CREATE TRIGGER two", 'ALTER TABLE "s"."t" DISABLE TRIGGER "two";']
    positions = [sql.index(part) for part in order]
    assert positions == sorted(positions) and sql.count("CREATE OR REPLACE FUNCTION") == 1

    other = DdlSynthesizer().synthesize_catalog(catalog, target_dialect="mysql")
    assert "Left out: enum types and triggers" in other and "TRIGGER one" not in other
