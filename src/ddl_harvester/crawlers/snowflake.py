"""Snowflake DDL & metadata crawler."""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Final

from ddl_harvester.crawlers.base import CrawlOptions, DbConnection, SchemaFilter, SqlCrawler
from ddl_harvester.domain.ddl_synthesizer import quote_identifier
from ddl_harvester.domain.models import (
    KEYS,
    REFERENCES,
    UNIQUES,
    Column,
    Diagnostic,
    EngineKind,
    ForeignKey,
    ObjectKind,
    SchemaObject,
    Sequence,
    Severity,
    TableObject,
    UniqueConstraint,
)
from ddl_harvester.domain.redaction import safe_error_message

_SNOWFLAKE_SYSTEM_SCHEMAS: Final = frozenset({"INFORMATION_SCHEMA"})
_SHOW_LIMIT: Final = 10_000
"""``SHOW`` gives no more rows than this, and does not say that there are more."""


class SnowflakeCrawler(SqlCrawler):
    """Crawls Snowflake databases via ``INFORMATION_SCHEMA`` and ``GET_DDL()``."""

    engine = EngineKind.SNOWFLAKE
    aliases = ("sf",)
    display_name = "Snowflake"
    driver_package = "snowflake.connector"
    driver_extra = "snowflake"
    system_schemas = _SNOWFLAKE_SYSTEM_SCHEMAS

    def _open_connection(self) -> DbConnection:
        sf = self._import_driver("snowflake.connector", extra="snowflake")
        kwargs: dict[str, Any] = {
            "account": self.target.host or "",
            "database": self.target.database or "",
        }
        if self.target.username:
            kwargs["user"] = self.target.username
        if pwd := self.target.password_value():
            kwargs["password"] = pwd
        for opt in ("warehouse", "role", "authenticator"):
            if val := self.target.options.get(opt):
                kwargs[opt] = str(val)
        kwargs["session_parameters"] = {"STATEMENT_TIMEOUT_IN_SECONDS": max(1, round(self.query_timeout_seconds))}
        return sf.connect(**kwargs)

    def fetch_server_version(self) -> str:
        ver = self._scalar("SELECT CURRENT_VERSION()")
        return f"Snowflake {ver}" if ver else "Snowflake"

    def list_schemas(self) -> list[str]:
        rows = self._query("SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY SCHEMA_NAME")
        return [str(r[0]) for r in rows if r and r[0]]

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        tbl_rows = self._query_dicts(
            "SELECT TABLE_NAME, TABLE_TYPE, COMMENT, ROW_COUNT "
            "FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME",
            (schema_name,),
        )
        col_rows = self._query_dicts(
            "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, ORDINAL_POSITION, IS_NULLABLE, COLUMN_DEFAULT, COMMENT "
            "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION",
            (schema_name,),
        )
        view_rows = (
            self._optional_query(
                "SELECT TABLE_NAME, VIEW_DEFINITION FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_SCHEMA = %s",
                (schema_name,),
                diagnostics,
                schema=schema_name,
                reads=("view definitions",),
            )
            if options.include_views
            else []
        )
        seq_rows = (
            self._optional_query(
                "SELECT SEQUENCE_NAME, DATA_TYPE, START_VALUE, INCREMENT "
                "FROM INFORMATION_SCHEMA.SEQUENCES WHERE SEQUENCE_SCHEMA = %s ORDER BY SEQUENCE_NAME",
                (schema_name,),
                diagnostics,
                schema=schema_name,
                reads=("sequences",),
            )
            if options.include_sequences
            else []
        )

        pks = _constraints(self._show_keys("PRIMARY KEYS", KEYS, schema_name, diagnostics))
        uniques = _constraints(self._show_keys("UNIQUE KEYS", UNIQUES, schema_name, diagnostics))
        fks = self._foreign_keys(schema_name, diagnostics)

        cols_by_tbl: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in col_rows:
            cols_by_tbl[str(row["table_name"])].append(row)
        views_sql = {str(r["table_name"]): str(r.get("view_definition") or "").strip() for r in view_rows}

        tables: list[TableObject] = []
        for row in tbl_rows:
            tname = str(row["table_name"])
            if not schema_filter.allow_table(tname):
                continue
            ttype = str(row.get("table_type") or "BASE TABLE").upper()
            is_view = "VIEW" in ttype
            if is_view and not options.include_views:
                continue
            kind = (
                ObjectKind.MATERIALIZED_VIEW
                if "MATERIALIZED" in ttype
                else ObjectKind.VIEW
                if is_view
                else ObjectKind.EXTERNAL_TABLE
                if "EXTERNAL" in ttype
                else ObjectKind.TABLE
            )
            pk_cols = next((cols for _, cols in pks.get(tname, ())), ())
            uq_list = tuple(UniqueConstraint(name=name, columns=cols) for name, cols in uniques.get(tname, ()))
            single_uq = {u.columns[0] for u in uq_list if len(u.columns) == 1}
            columns = tuple(
                Column(
                    name=str(c["column_name"]),
                    data_type=str(c.get("data_type") or ""),
                    ordinal_position=int(c.get("ordinal_position") or 0),
                    nullable=str(c.get("is_nullable") or "YES").upper() == "YES",
                    primary_key=str(c["column_name"]) in pk_cols,
                    unique=str(c["column_name"]) in single_uq,
                    default="" if c.get("column_default") is None else str(c["column_default"]),
                    comment=str(c.get("comment") or ""),
                )
                for c in cols_by_tbl.get(tname, ())
            )
            ddl = ""
            if options.fetch_native_ddl:
                ddl = self._fetch_get_ddl("VIEW" if is_view else "TABLE", schema_name, tname, diagnostics=diagnostics)
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=kind,
                    columns=columns,
                    primary_key=pk_cols,
                    foreign_keys=tuple(fks.get(tname, ())),
                    unique_constraints=uq_list,
                    comment=str(row.get("comment") or ""),
                    ddl=ddl,
                    view_sql=views_sql.get(tname, ""),
                    row_count_estimate=int(row["row_count"]) if row.get("row_count") is not None else None,
                )
            )

        sequences = tuple(
            Sequence(
                schema=schema_name,
                name=str(s["sequence_name"]),
                data_type=str(s.get("data_type") or ""),
                start_value=int(s["start_value"]) if s.get("start_value") is not None else None,
                increment_by=int(s["increment"]) if s.get("increment") is not None else None,
            )
            for s in seq_rows
        )
        return SchemaObject(name=schema_name, tables=tuple(tables), sequences=sequences)

    def _show_keys(
        self, what: str, reads: str, schema_name: str, diagnostics: list[Diagnostic]
    ) -> list[dict[str, Any]]:
        """The rows of ``SHOW ... KEYS`` for a schema, one for each column of a key."""
        parts = [self.target.database, schema_name] if self.target.database else [schema_name]
        scope = ".".join(quote_identifier(part, self.engine) for part in parts)
        rows = self._optional_query(
            f"SHOW {what} IN SCHEMA {scope}", None, diagnostics, schema=schema_name, reads=(reads,)
        )
        if len(rows) >= _SHOW_LIMIT:
            self._partly_read(reads, f"Snowflake lists no more than {_SHOW_LIMIT} rows", schema_name, diagnostics)
        return rows

    def _foreign_keys(self, schema_name: str, diagnostics: list[Diagnostic]) -> dict[str, list[ForeignKey]]:
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        elsewhere: set[str] = set()
        for row in self._show_keys("IMPORTED KEYS", REFERENCES, schema_name, diagnostics):
            table = str(row["fk_table_name"])
            if row.get("pk_database_name") != row.get("fk_database_name"):
                elsewhere.add(table)
                continue
            grouped[table, str(row["fk_name"])].append(row)
        if elsewhere:
            reason = f"those of {', '.join(sorted(elsewhere))} refer to another database"
            self._partly_read(REFERENCES, reason, schema_name, diagnostics)
        result: dict[str, list[ForeignKey]] = defaultdict(list)
        for (table, name), unordered in grouped.items():
            rows = sorted(unordered, key=lambda r: int(r["key_sequence"]))
            result[table].append(
                ForeignKey(
                    name=_given_name(name),
                    columns=tuple(str(r["fk_column_name"]) for r in rows),
                    referenced_schema=str(rows[0]["pk_schema_name"]),
                    referenced_table=str(rows[0]["pk_table_name"]),
                    referenced_columns=tuple(str(r["pk_column_name"]) for r in rows),
                    on_delete=_rule(rows[0].get("delete_rule")),
                    on_update=_rule(rows[0].get("update_rule")),
                )
            )
        return result

    def _partly_read(self, reads: str, reason: str, schema_name: str, diagnostics: list[Diagnostic]) -> None:
        self._unread.add(reads)
        diagnostics.append(
            Diagnostic(
                target=schema_name,
                message=f"Not all {reads} could be read: {reason}",
                severity=Severity.WARNING,
                source=self.engine.value,
            )
        )

    def _fetch_get_ddl(self, obj_type: str, schema_name: str, table_name: str, *, diagnostics: list[Diagnostic]) -> str:
        try:
            fqn = f"{schema_name}.{table_name}"
            val = self._scalar("SELECT GET_DDL(%s, %s)", (obj_type, fqn))
            return str(val or "").strip()
        except Exception as err:  # noqa: BLE001
            diagnostics.append(
                Diagnostic(
                    target=f"{schema_name}.{table_name}",
                    message=f"GET_DDL unavailable: {safe_error_message(err)}",
                    severity=Severity.INFO,
                    source="snowflake",
                )
            )
            return ""


def _constraints(rows: list[dict[str, Any]]) -> dict[str, list[tuple[str, tuple[str, ...]]]]:
    """The name and columns of each key, by table."""
    grouped: dict[tuple[str, str], list[tuple[int, str]]] = defaultdict(list)
    for row in rows:
        key = (str(row["table_name"]), str(row["constraint_name"]))
        grouped[key].append((int(row["key_sequence"]), str(row["column_name"])))
    result: dict[str, list[tuple[str, tuple[str, ...]]]] = defaultdict(list)
    for (table, name), columns in grouped.items():
        result[table].append((_given_name(name), tuple(column for _, column in sorted(columns))))
    return result


def _given_name(name: str) -> str:
    """The name of a constraint, or nothing where Snowflake made one up, which differs in every copy."""
    return "" if name.upper().startswith("SYS_CONSTRAINT_") else name


def _rule(value: Any) -> str:
    rule = str(value or "").upper()
    return "" if rule == "NO ACTION" else rule
