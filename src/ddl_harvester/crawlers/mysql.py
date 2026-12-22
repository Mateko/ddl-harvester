"""MySQL and MariaDB DDL & metadata crawler."""

from __future__ import annotations

import re
import ssl
from collections import defaultdict
from typing import Any, Final

from ddl_harvester.crawlers.base import (
    CrawlOptions,
    DbConnection,
    SchemaFilter,
    SqlCrawler,
    verifies_certificate,
    wants_tls,
)
from ddl_harvester.domain.ddl_synthesizer import quote_identifier
from ddl_harvester.domain.models import (
    CHECKS,
    INDEXES,
    REFERENCES,
    UNIQUES,
    CheckConstraint,
    Column,
    Diagnostic,
    EngineKind,
    ForeignKey,
    Index,
    ObjectKind,
    PartitionInfo,
    SchemaObject,
    Severity,
    TableObject,
    Trigger,
    UniqueConstraint,
)
from ddl_harvester.domain.redaction import safe_error_message

_MYSQL_SYSTEM_SCHEMAS: Final = frozenset({"information_schema", "mysql", "performance_schema", "sys"})


_GENERATED_RE: Final = re.compile(r"\b(?:virtual|stored|persistent)(?: generated)?\b", re.IGNORECASE)


def tls_context(mode: str | None, *, ca_file: Any = None) -> ssl.SSLContext | None:
    """TLS as an SSL mode of MySQL or PostgreSQL asks for it; ``None`` when it asks for none."""
    if not wants_tls(mode):
        return None
    context = ssl.create_default_context(cafile=str(ca_file) if ca_file else None)
    if str(mode).lower().replace("_", "-") not in ("verify-full", "verify-identity"):
        context.check_hostname = False
    if not verifies_certificate(mode):
        context.verify_mode = ssl.CERT_NONE
    return context


class MysqlCrawler(SqlCrawler):
    """Crawls MySQL and MariaDB schemas via ``information_schema`` and ``SHOW CREATE``."""

    engine = EngineKind.MYSQL
    aliases = ("mariadb",)
    display_name = "MySQL / MariaDB"
    driver_package = "pymysql"
    driver_extra = "mysql"
    default_port = 3306
    system_schemas = _MYSQL_SYSTEM_SCHEMAS

    def _open_connection(self) -> DbConnection:
        pymysql = self._import_driver("pymysql", extra="mysql")
        kwargs: dict[str, Any] = {
            "host": self.target.host or "localhost",
            "port": self.target.port or 3306,
            "charset": "utf8mb4",
            "autocommit": True,
        }
        if self.target.database:
            kwargs["database"] = self.target.database
        if self.target.username:
            kwargs["user"] = self.target.username
        if pwd := self.target.password_value():
            kwargs["password"] = pwd
        if context := tls_context(self.target.ssl_mode, ca_file=self.target.options.get("ssl_ca")):
            kwargs["ssl"] = context
        kwargs["read_timeout"] = max(1, round(self.query_timeout_seconds))
        return pymysql.connect(**kwargs)

    def fetch_server_version(self) -> str:
        ver = self._scalar("SELECT VERSION()")
        return f"MySQL {ver}" if ver else "MySQL"

    def list_schemas(self) -> list[str]:
        if self.target.database:
            return [self.target.database]
        rows = self._query("SELECT SCHEMA_NAME FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME")
        return [str(r[0]) for r in rows if r and r[0]]

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        tbl_rows = self._query_dicts(
            "SELECT TABLE_NAME, TABLE_TYPE, TABLE_COMMENT, TABLE_ROWS "
            "FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME",
            (schema_name,),
        )
        col_rows = self._query_dicts(
            "SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, ORDINAL_POSITION, IS_NULLABLE, "
            "COLUMN_KEY, COLUMN_DEFAULT, EXTRA, COLUMN_COMMENT, GENERATION_EXPRESSION "
            "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION",
            (schema_name,),
        )
        fk_rows = self._optional_query(
            "SELECT kcu.TABLE_NAME, kcu.CONSTRAINT_NAME, kcu.COLUMN_NAME, "
            "kcu.REFERENCED_TABLE_SCHEMA, kcu.REFERENCED_TABLE_NAME, kcu.REFERENCED_COLUMN_NAME, "
            "rc.DELETE_RULE, rc.UPDATE_RULE "
            "FROM information_schema.KEY_COLUMN_USAGE kcu "
            "JOIN information_schema.REFERENTIAL_CONSTRAINTS rc "
            "  ON rc.CONSTRAINT_SCHEMA = kcu.TABLE_SCHEMA AND rc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME "
            "WHERE kcu.TABLE_SCHEMA = %s AND kcu.REFERENCED_TABLE_NAME IS NOT NULL "
            "ORDER BY kcu.TABLE_NAME, kcu.CONSTRAINT_NAME, kcu.ORDINAL_POSITION",
            (schema_name,),
            diagnostics,
            schema=schema_name,
            reads=(REFERENCES,),
        )
        stat_rows = self._optional_query(
            "SELECT * "  # MySQL has EXPRESSION, MariaDB does not
            "FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = %s "
            "ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX",
            (schema_name,),
            diagnostics,
            schema=schema_name,
            reads=(
                INDEXES,
                UNIQUES,
            ),
        )
        view_rows = (
            self._optional_query(
                "SELECT TABLE_NAME, VIEW_DEFINITION FROM information_schema.VIEWS WHERE TABLE_SCHEMA = %s",
                (schema_name,),
                diagnostics,
                schema=schema_name,
                reads=("view definitions",),
            )
            if options.include_views
            else []
        )
        chk_rows = self._optional_query(
            "SELECT tc.TABLE_NAME, cc.* "  # MariaDB: names are unique per table only, and cc says which
            "FROM information_schema.CHECK_CONSTRAINTS cc "
            "JOIN information_schema.TABLE_CONSTRAINTS tc "
            "  ON tc.CONSTRAINT_SCHEMA = cc.CONSTRAINT_SCHEMA AND tc.CONSTRAINT_NAME = cc.CONSTRAINT_NAME "
            "WHERE cc.CONSTRAINT_SCHEMA = %s",
            (schema_name,),
            diagnostics,
            schema=schema_name,
            reads=(CHECKS,),
        )
        part_rows = self._optional_query(
            "SELECT TABLE_NAME, PARTITION_METHOD, PARTITION_EXPRESSION, COUNT(*) AS part_count "
            "FROM information_schema.PARTITIONS "
            "WHERE TABLE_SCHEMA = %s AND PARTITION_NAME IS NOT NULL "
            "GROUP BY TABLE_NAME, PARTITION_METHOD, PARTITION_EXPRESSION",
            (schema_name,),
            diagnostics,
            schema=schema_name,
            reads=("partitions",),
        )
        trig_rows = (
            self._optional_query(
                "SELECT EVENT_OBJECT_TABLE AS TABLE_NAME, TRIGGER_NAME, ACTION_TIMING, "
                "EVENT_MANIPULATION, ACTION_STATEMENT "
                "FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = %s "
                "ORDER BY EVENT_OBJECT_TABLE, TRIGGER_NAME",
                (schema_name,),
                diagnostics,
                schema=schema_name,
                reads=("triggers",),
            )
            if options.include_triggers
            else []
        )

        cols_by_tbl: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in col_rows:
            cols_by_tbl[str(row["table_name"])].append(row)

        views_sql = {str(r["table_name"]): str(r.get("view_definition") or "").strip() for r in view_rows}
        fks_by_tbl = _group_mysql_fks(fk_rows)
        idxs_by_tbl, uqs_by_tbl = _group_mysql_indexes(stat_rows)
        pks_by_tbl: dict[str, tuple[str, ...]] = {}
        for row in stat_rows:
            if str(row["index_name"]).upper() == "PRIMARY":
                key = str(row["table_name"])
                pks_by_tbl[key] = (*pks_by_tbl.get(key, ()), str(row["column_name"]))
        chks_by_tbl: dict[str, list[CheckConstraint]] = defaultdict(list)
        for row in chk_rows:
            check = CheckConstraint(name=str(row["constraint_name"]), expression=str(row.get("check_clause") or ""))
            if check not in chks_by_tbl[str(row["table_name"])]:
                chks_by_tbl[str(row["table_name"])].append(check)
        parts_by_tbl = {
            str(r["table_name"]): PartitionInfo(
                strategy=str(r.get("partition_method") or "RANGE").upper(),
                partition_count=int(r.get("part_count") or 0),
                expression=str(r.get("partition_expression") or ""),
            )
            for r in part_rows
        }
        trigs_by_tbl: dict[str, list[Trigger]] = defaultdict(list)
        for row in trig_rows:
            trigs_by_tbl[str(row["table_name"])].append(
                Trigger(
                    name=str(row["trigger_name"]),
                    timing=str(row.get("action_timing") or ""),
                    events=(str(row.get("event_manipulation") or ""),),
                    definition=str(row.get("action_statement") or ""),
                )
            )

        schema_q = quote_identifier(schema_name, EngineKind.MYSQL)
        tables: list[TableObject] = []
        for row in tbl_rows:
            tname = str(row["table_name"])
            if not schema_filter.allow_table(tname):
                continue
            is_view = "VIEW" in str(row.get("table_type") or "").upper()
            if is_view and not options.include_views:
                continue
            crows = cols_by_tbl.get(tname, ())
            pk_cols = pks_by_tbl.get(tname) or tuple(
                str(c["column_name"]) for c in crows if str(c.get("column_key") or "").upper() == "PRI"
            )
            columns = tuple(
                Column(
                    name=str(c["column_name"]),
                    data_type=str(c.get("column_type") or ""),
                    ordinal_position=int(c.get("ordinal_position") or 0),
                    nullable=str(c.get("is_nullable") or "YES").upper() == "YES",
                    primary_key=str(c.get("column_key") or "").upper() == "PRI",
                    unique=any(u.columns == (str(c["column_name"]),) for u in uqs_by_tbl.get(tname, ())),
                    default="" if c.get("column_default") is None else str(c["column_default"]),
                    comment=str(c.get("column_comment") or ""),
                    is_identity="auto_increment" in str(c.get("extra") or "").lower(),
                    # "DEFAULT_GENERATED" only says that the default is an expression.
                    is_generated=bool(_GENERATED_RE.search(str(c.get("extra") or ""))),
                    generation_expression=str(c.get("generation_expression") or ""),
                )
                for c in crows
            )
            ddl = ""
            if options.fetch_native_ddl:
                ddl = self._fetch_show_create(
                    schema_q, tname, is_view=is_view, schema_name=schema_name, diagnostics=diagnostics
                )
            part = parts_by_tbl.get(tname)
            kind = ObjectKind.VIEW if is_view else (ObjectKind.PARTITIONED_TABLE if part else ObjectKind.TABLE)
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=kind,
                    columns=columns,
                    primary_key=pk_cols,
                    foreign_keys=tuple(fks_by_tbl.get(tname, ())),
                    unique_constraints=tuple(uqs_by_tbl.get(tname, ())),
                    check_constraints=tuple(chks_by_tbl.get(tname, ())),
                    indexes=tuple(idxs_by_tbl.get(tname, ())) if options.include_indexes else (),
                    triggers=tuple(trigs_by_tbl.get(tname, ())),
                    partitioning=part,
                    comment=str(row.get("table_comment") or ""),
                    ddl=ddl,
                    view_sql=views_sql.get(tname, ""),
                    row_count_estimate=int(row["table_rows"]) if row.get("table_rows") is not None else None,
                )
            )
        return SchemaObject(name=schema_name, tables=tuple(tables))

    def _fetch_show_create(
        self, schema_q: str, table_name: str, *, is_view: bool, schema_name: str, diagnostics: list[Diagnostic]
    ) -> str:
        tbl_q = f"{schema_q}.{quote_identifier(table_name, EngineKind.MYSQL)}"
        stmt = f"SHOW CREATE VIEW {tbl_q}" if is_view else f"SHOW CREATE TABLE {tbl_q}"
        try:
            rows = self._query(stmt)
            if rows and len(rows[0]) >= 2 and rows[0][1]:
                return str(rows[0][1]).strip()
        except Exception as err:  # noqa: BLE001
            diagnostics.append(
                Diagnostic(
                    target=f"{schema_name}.{table_name}",
                    message=f"SHOW CREATE failed: {safe_error_message(err)}",
                    severity=Severity.INFO,
                    source="mysql",
                )
            )
        return ""


def _group_mysql_fks(rows: list[dict[str, Any]]) -> dict[str, list[ForeignKey]]:
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[(str(row["table_name"]), str(row["constraint_name"]))].append(row)
    result: dict[str, list[ForeignKey]] = defaultdict(list)
    for (tname, cname), items in grouped.items():
        first = items[0]
        del_rule = str(first.get("delete_rule") or "")
        upd_rule = str(first.get("update_rule") or "")
        result[tname].append(
            ForeignKey(
                name=cname,
                columns=tuple(str(i["column_name"]) for i in items),
                referenced_schema=str(first.get("referenced_table_schema") or ""),
                referenced_table=str(first.get("referenced_table_name") or ""),
                referenced_columns=tuple(str(i["referenced_column_name"]) for i in items),
                on_delete="" if del_rule.upper() == "NO ACTION" else del_rule,
                on_update="" if upd_rule.upper() == "NO ACTION" else upd_rule,
            )
        )
    return result


def _group_mysql_indexes(
    rows: list[dict[str, Any]],
) -> tuple[dict[str, list[Index]], dict[str, list[UniqueConstraint]]]:
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if str(row["index_name"]).upper() == "PRIMARY":
            continue
        grouped[(str(row["table_name"]), str(row["index_name"]))].append(row)
    indexes: dict[str, list[Index]] = defaultdict(list)
    uniques: dict[str, list[UniqueConstraint]] = defaultdict(list)
    for (tname, iname), items in grouped.items():
        cols = tuple(str(i.get("column_name") or i.get("expression") or "<expression>") for i in items)
        has_expressions = any(not i.get("column_name") for i in items)
        is_unique = not bool(items[0].get("non_unique", 1))
        indexes[tname].append(
            Index(
                name=iname,
                columns=cols,
                unique=is_unique,
                index_type=str(items[0].get("index_type") or ""),
                has_expressions=has_expressions,
            )
        )
        # Unique on an expression or on the first characters of a column says nothing about the columns.
        if is_unique and not has_expressions and not any(i.get("sub_part") for i in items):
            uniques[tname].append(UniqueConstraint(name=iname, columns=cols))
    return indexes, uniques
