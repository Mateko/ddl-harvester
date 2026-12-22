"""DuckDB metadata & DDL crawler using native ``duckdb_*()`` catalog functions."""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any, Final

from ddl_harvester.crawlers.base import CrawlOptions, DbConnection, SchemaFilter, SqlCrawler, extract_view_select
from ddl_harvester.domain.models import (
    CHECKS,
    INDEXES,
    KEYS,
    REFERENCES,
    UNIQUES,
    CheckConstraint,
    Column,
    Diagnostic,
    EngineKind,
    ForeignKey,
    Index,
    ObjectKind,
    SchemaObject,
    Sequence,
    TableObject,
    UniqueConstraint,
)

_DUCKDB_SYSTEM_SCHEMAS: Final = frozenset({"information_schema", "pg_catalog", "main_temp"})


class DuckDbCrawler(SqlCrawler):
    """Crawls DuckDB databases in read-only mode using built-in catalog table functions."""

    engine = EngineKind.DUCKDB
    aliases = ("duck",)
    display_name = "DuckDB"
    driver_package = "duckdb"
    driver_extra = "duckdb"
    system_schemas = _DUCKDB_SYSTEM_SCHEMAS

    def _open_connection(self) -> DbConnection:
        duckdb = self._import_driver("duckdb", extra="duckdb")
        db = self.target.database or ":memory:"
        return duckdb.connect(db, read_only=db != ":memory:")

    def fetch_server_version(self) -> str:
        ver = self._scalar("SELECT version()")
        return f"DuckDB {ver}" if ver else "DuckDB"

    def list_schemas(self) -> list[str]:
        rows = self._query(
            "SELECT DISTINCT schema_name FROM duckdb_schemas() "
            "WHERE database_name = current_database() ORDER BY schema_name"
        )
        return [str(r[0]) for r in rows if r and r[0]]

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        tbl_rows = self._query_dicts(
            "SELECT table_name, sql, comment, estimated_size "
            "FROM duckdb_tables() WHERE database_name = current_database() AND NOT internal AND schema_name = ? "
            "ORDER BY table_name",
            (schema_name,),
        )
        view_rows = (
            self._query_dicts(
                "SELECT view_name, sql, comment FROM duckdb_views() "
                "WHERE database_name = current_database() AND NOT internal AND schema_name = ? ORDER BY view_name",
                (schema_name,),
            )
            if options.include_views
            else []
        )
        col_rows = self._query_dicts(
            "SELECT table_name, column_name, data_type, column_index, is_nullable, column_default, comment "
            "FROM duckdb_columns() WHERE database_name = current_database() AND NOT internal AND schema_name = ? "
            "ORDER BY table_name, column_index",
            (schema_name,),
        )
        con_rows = self._optional_query(
            "SELECT * FROM duckdb_constraints() WHERE database_name = current_database() AND schema_name = ? "
            "ORDER BY table_name, constraint_index",
            (schema_name,),
            diagnostics,
            schema=schema_name,
            reads=(
                KEYS,
                REFERENCES,
                UNIQUES,
                CHECKS,
            ),
        )
        idx_rows = (
            self._optional_query(
                "SELECT table_name, index_name, is_unique, expressions, sql FROM duckdb_indexes() "
                "WHERE database_name = current_database() AND schema_name = ? ORDER BY table_name, index_name",
                (schema_name,),
                diagnostics,
                schema=schema_name,
                reads=(INDEXES,),
            )
            if options.include_indexes
            else []
        )
        seq_rows = (
            self._optional_query(
                "SELECT sequence_name, start_value, increment_by, min_value, max_value, cycle "
                "FROM duckdb_sequences() WHERE database_name = current_database() AND schema_name = ? "
                "ORDER BY sequence_name",
                (schema_name,),
                diagnostics,
                schema=schema_name,
                reads=("sequences",),
            )
            if options.include_sequences
            else []
        )

        cols_by_tbl: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in col_rows:
            cols_by_tbl[str(row["table_name"])].append(row)

        pks: dict[str, tuple[str, ...]] = {}
        fks: dict[str, list[ForeignKey]] = defaultdict(list)
        uniques: dict[str, list[UniqueConstraint]] = defaultdict(list)
        checks: dict[str, list[CheckConstraint]] = defaultdict(list)
        for row in con_rows:
            tname = str(row["table_name"])
            kind = str(row.get("constraint_type") or "").upper()
            name = str(row.get("constraint_name") or "")
            con_cols = tuple(str(c) for c in (row.get("constraint_column_names") or ()))
            if kind == "PRIMARY KEY":
                pks[tname] = con_cols
            elif kind == "UNIQUE":
                uniques[tname].append(UniqueConstraint(name=name, columns=con_cols))
            elif kind == "CHECK":
                checks[tname].append(CheckConstraint(name=name, expression=str(row.get("expression") or "")))
            elif kind == "FOREIGN KEY":
                fks[tname].append(
                    ForeignKey(
                        name=name,
                        columns=con_cols,
                        referenced_schema=schema_name,
                        referenced_table=str(row.get("referenced_table") or ""),
                        referenced_columns=tuple(str(c) for c in (row.get("referenced_column_names") or ())),
                    )
                )

        idxs_by_tbl: dict[str, list[Index]] = defaultdict(list)
        for row in idx_rows:
            tname = str(row["table_name"])
            idx_cols = _index_columns(row.get("expressions"))
            idxs_by_tbl[tname].append(
                Index(
                    name=str(row["index_name"]),
                    columns=idx_cols,
                    unique=bool(row.get("is_unique")),
                    has_expressions=not set(idx_cols) <= {str(c["column_name"]) for c in cols_by_tbl.get(tname, ())},
                    definition=str(row.get("sql") or "").strip(),
                )
            )

        tables: list[TableObject] = []
        for row in tbl_rows:
            tname = str(row["table_name"])
            if not schema_filter.allow_table(tname):
                continue
            pk_cols = pks.get(tname, ())
            pk_set = set(pk_cols)
            uq_list = tuple(uniques.get(tname, ()))
            single_uq = {u.columns[0] for u in uq_list if len(u.columns) == 1}
            columns = tuple(
                Column(
                    name=str(c["column_name"]),
                    data_type=str(c.get("data_type") or ""),
                    ordinal_position=int(c.get("column_index") or 0),
                    nullable=bool(c.get("is_nullable", True)),
                    primary_key=str(c["column_name"]) in pk_set,
                    unique=str(c["column_name"]) in single_uq,
                    default="" if c.get("column_default") is None else str(c["column_default"]),
                    comment=str(c.get("comment") or ""),
                )
                for c in cols_by_tbl.get(tname, ())
            )
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=ObjectKind.TABLE,
                    columns=columns,
                    primary_key=pk_cols,
                    foreign_keys=tuple(fks.get(tname, ())),
                    unique_constraints=uq_list,
                    check_constraints=tuple(checks.get(tname, ())),
                    indexes=tuple(idxs_by_tbl.get(tname, ())),
                    comment=str(row.get("comment") or ""),
                    ddl=str(row.get("sql") or "").strip(),
                    row_count_estimate=int(row["estimated_size"]) if row.get("estimated_size") is not None else None,
                )
            )

        for row in view_rows:
            vname = str(row["view_name"])
            if not schema_filter.allow_table(vname):
                continue
            ddl = str(row.get("sql") or "").strip()
            columns = tuple(
                Column(
                    name=str(c["column_name"]),
                    data_type=str(c.get("data_type") or ""),
                    ordinal_position=int(c.get("column_index") or 0),
                    nullable=bool(c.get("is_nullable", True)),
                    comment=str(c.get("comment") or ""),
                )
                for c in cols_by_tbl.get(vname, ())
            )
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=vname,
                    kind=ObjectKind.VIEW,
                    columns=columns,
                    comment=str(row.get("comment") or ""),
                    ddl=ddl,
                    view_sql=extract_view_select(ddl) if ddl else "",
                )
            )

        sequences = tuple(
            Sequence(
                schema=schema_name,
                name=str(s["sequence_name"]),
                start_value=s.get("start_value"),
                increment_by=s.get("increment_by"),
                min_value=s.get("min_value"),
                max_value=s.get("max_value"),
                cycle=bool(s.get("cycle")),
            )
            for s in seq_rows
        )
        return SchemaObject(name=schema_name, tables=tuple(tables), sequences=sequences)


def _index_columns(expressions: Any) -> tuple[str, ...]:
    """The columns of an index as DuckDB prints them: ``[a, '"my col"']``."""
    inner = str(expressions or "").strip().removeprefix("[").removesuffix("]")
    parts = re.findall(r"'(?:[^']|'')*'|(?:[^,()]|\([^()]*\))+", inner)
    names = (part.strip().strip("'").replace("''", "'") for part in parts)
    return tuple(n[1:-1].replace('""', '"') if n[:1] == n[-1:] == '"' else n for n in names if n)
