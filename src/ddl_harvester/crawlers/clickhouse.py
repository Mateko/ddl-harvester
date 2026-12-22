"""ClickHouse DDL & metadata crawler using ``system.databases``, ``system.tables``, and ``system.columns``."""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Final

from ddl_harvester.crawlers.base import (
    CrawlOptions,
    DbConnection,
    SchemaFilter,
    SqlCrawler,
    extract_view_select,
    wants_tls,
)
from ddl_harvester.domain.models import (
    Column,
    Diagnostic,
    EngineKind,
    ObjectKind,
    PartitionInfo,
    SchemaObject,
    TableObject,
)

_CH_SYSTEM_SCHEMAS: Final = frozenset({"system", "information_schema", "INFORMATION_SCHEMA"})


class ClickHouseCrawler(SqlCrawler):
    """Crawls ClickHouse databases via ``clickhouse-connect`` DB-API interface."""

    engine = EngineKind.CLICKHOUSE
    aliases = ("ch",)
    display_name = "ClickHouse"
    driver_package = "clickhouse_connect"
    driver_extra = "clickhouse"
    default_port = 8123
    system_schemas = _CH_SYSTEM_SCHEMAS

    def _open_connection(self) -> DbConnection:
        ch_dbapi = self._import_driver("clickhouse_connect.dbapi", extra="clickhouse")
        kwargs: dict[str, Any] = {
            "host": self.target.host or "localhost",
            "port": self.target.port or 8123,
            "database": self.target.database or "default",
        }
        if self.target.username:
            kwargs["username"] = self.target.username
        if pwd := self.target.password_value():
            kwargs["password"] = pwd
        if wants_tls(self.target.ssl_mode):  # the driver checks the certificate
            kwargs["secure"] = True
        kwargs["send_receive_timeout"] = max(1, round(self.query_timeout_seconds))
        return ch_dbapi.connect(**kwargs)

    def fetch_server_version(self) -> str:
        ver = self._scalar("SELECT version()")
        return f"ClickHouse {ver}" if ver else "ClickHouse"

    def list_schemas(self) -> list[str]:
        rows = self._query("SELECT name FROM system.databases ORDER BY name")
        return [str(r[0]) for r in rows if r and r[0]]

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        tbl_rows = self._query_dicts(
            "SELECT name, engine, create_table_query, partition_key, comment, total_rows "
            "FROM system.tables WHERE database = %s ORDER BY name",
            (schema_name,),
        )
        col_rows = self._query_dicts(
            "SELECT table, name, type, position, default_expression, comment, is_in_primary_key "
            "FROM system.columns WHERE database = %s ORDER BY table, position",
            (schema_name,),
        )

        cols_by_tbl: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in col_rows:
            cols_by_tbl[str(row["table"])].append(row)

        tables: list[TableObject] = []
        for row in tbl_rows:
            tname = str(row["name"])
            if tname.startswith((".inner_id.", ".inner.")):  # where a materialized view keeps its rows
                continue
            if not schema_filter.allow_table(tname):
                continue
            eng = str(row.get("engine") or "")
            kind = (
                ObjectKind.MATERIALIZED_VIEW
                if eng == "MaterializedView"
                else ObjectKind.VIEW
                if eng == "View"
                else ObjectKind.TABLE
            )
            if kind.is_view and not options.include_views:
                continue
            crows = cols_by_tbl.get(tname, ())
            pk_cols = tuple(str(c["name"]) for c in crows if bool(c.get("is_in_primary_key")))
            columns = tuple(
                Column(
                    name=str(c["name"]),
                    data_type=str(c.get("type") or ""),
                    ordinal_position=int(c.get("position") or 0),
                    nullable=str(c.get("type") or "").startswith(("Nullable(", "LowCardinality(Nullable(")),
                    primary_key=bool(c.get("is_in_primary_key")),
                    default=str(c.get("default_expression") or ""),
                    comment=str(c.get("comment") or ""),
                )
                for c in crows
            )
            ddl = str(row.get("create_table_query") or "").strip()
            part_expr = str(row.get("partition_key") or "").strip()
            partitioning = PartitionInfo(strategy="EXPRESSION", expression=part_expr) if part_expr else None
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=kind,
                    columns=columns,
                    primary_key=pk_cols,
                    partitioning=partitioning,
                    comment=str(row.get("comment") or ""),
                    ddl=ddl,
                    view_sql=extract_view_select(ddl) if kind.is_view and ddl else "",
                    storage_format=eng,
                    row_count_estimate=int(row["total_rows"]) if row.get("total_rows") is not None else None,
                )
            )
        return SchemaObject(name=schema_name, tables=tuple(tables))
