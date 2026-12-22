"""SQLite metadata crawler using Python's built-in ``sqlite3`` module (zero external dependencies)."""

from __future__ import annotations

import re
import sqlite3
from pathlib import Path
from typing import Any

from ddl_harvester.crawlers.base import (
    CrawlOptions,
    DbConnection,
    SchemaFilter,
    SqlCrawler,
    extract_view_select,
)
from ddl_harvester.domain.ddl_synthesizer import quote_identifier
from ddl_harvester.domain.models import (
    Column,
    Diagnostic,
    EngineKind,
    ForeignKey,
    Index,
    ObjectKind,
    SchemaObject,
    TableObject,
    Trigger,
    UniqueConstraint,
)


class SqliteCrawler(SqlCrawler):
    """Crawls SQLite databases in read-only mode using ``sqlite_master`` and ``PRAGMA`` introspection."""

    engine = EngineKind.SQLITE
    aliases = ("sqlite3",)
    display_name = "SQLite"
    driver_package = "sqlite3"
    driver_extra = ""
    system_schemas = frozenset({"temp"})

    def _open_connection(self) -> DbConnection:
        db = self.target.database or ":memory:"
        if db == ":memory:":
            return sqlite3.connect(db)
        path = Path(db)
        if not path.is_file():  # SQLite would create it
            raise FileNotFoundError(f"no such file: {db}")
        return sqlite3.connect(
            f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=float(self.target.options.get("timeout", 30.0))
        )

    def fetch_server_version(self) -> str:
        ver = self._scalar("SELECT sqlite_version()")
        return f"SQLite {ver}" if ver else "SQLite"

    def list_schemas(self) -> list[str]:
        rows = self._query("PRAGMA database_list")
        return [str(row[1]) for row in rows if len(row) >= 2 and row[1]]

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        schema_q = quote_identifier(schema_name, EngineKind.SQLITE)
        master = f"{schema_q}.sqlite_master"
        obj_types = ("table", "view") if options.include_views else ("table",)
        placeholders = ", ".join("?" for _ in obj_types)
        rows = self._query(
            f"SELECT name, type, sql FROM {master} "  # noqa: S608 - schema_q is strictly quoted from PRAGMA database_list
            f"WHERE type IN ({placeholders}) AND name NOT LIKE 'sqlite_%' ORDER BY type, name",
            obj_types,
        )

        triggers_by_table = self._fetch_triggers(master) if options.include_triggers else {}
        tables: list[TableObject] = []
        for name, obj_type, ddl_sql in rows:
            tname = str(name)
            if not schema_filter.allow_table(tname):
                continue
            ddl = str(ddl_sql or "").strip()
            is_view = str(obj_type).lower() == "view"
            table_q = quote_identifier(tname, EngineKind.SQLITE)

            columns, pk_cols = self._fetch_columns(schema_q, table_q)
            fks = () if is_view else self._fetch_foreign_keys(schema_q, table_q, schema_name)
            indexes, unique_constraints, unique_single = (
                ((), (), set()) if is_view else self._fetch_indexes(schema_q, table_q, master)
            )
            columns = tuple(
                Column(
                    name=c.name,
                    data_type=c.data_type,
                    ordinal_position=c.ordinal_position,
                    nullable=c.nullable,
                    primary_key=c.primary_key,
                    unique=c.unique or (c.name in unique_single),
                    default=c.default,
                    is_generated=c.is_generated,
                )
                for c in columns
            )
            view_sql = extract_view_select(ddl) if is_view and ddl else ""
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=ObjectKind.VIEW if is_view else ObjectKind.TABLE,
                    columns=columns,
                    primary_key=pk_cols,
                    foreign_keys=fks,
                    unique_constraints=unique_constraints,
                    indexes=indexes if options.include_indexes else (),
                    triggers=tuple(triggers_by_table.get(tname, ())),
                    ddl=ddl,
                    view_sql=view_sql,
                )
            )
        return SchemaObject(name=schema_name, tables=tuple(tables))

    def _fetch_columns(self, schema_q: str, table_q: str) -> tuple[tuple[Column, ...], tuple[str, ...]]:
        rows = self._query(f"PRAGMA {schema_q}.table_xinfo({table_q})")
        columns: list[Column] = []
        pk_pairs: list[tuple[int, str]] = []
        for row in rows:
            cid, name, col_type, notnull, dflt, pk, hidden = row[:7]
            if int(hidden) == 1:
                continue  # internal hidden rowid column
            is_pk = int(pk) > 0
            if is_pk:
                pk_pairs.append((int(pk), str(name)))
            columns.append(
                Column(
                    name=str(name),
                    data_type=str(col_type or "ANY"),
                    ordinal_position=int(cid) + 1,
                    nullable=not bool(notnull) and not is_pk,
                    primary_key=is_pk,
                    default="" if dflt is None else str(dflt),
                    is_generated=int(hidden) in (2, 3),
                )
            )
        pk_pairs.sort(key=lambda item: item[0])
        return tuple(columns), tuple(name for _, name in pk_pairs)

    def _fetch_foreign_keys(self, schema_q: str, table_q: str, schema_name: str) -> tuple[ForeignKey, ...]:
        rows = self._query(f"PRAGMA {schema_q}.foreign_key_list({table_q})")
        grouped: dict[int, list[tuple[Any, ...]]] = {}
        for row in rows:
            grouped.setdefault(int(row[0]), []).append(row)
        fks: list[ForeignKey] = []
        for fk_id, members in sorted(grouped.items()):
            members.sort(key=lambda r: int(r[1]))
            ref_table = str(members[0][2])
            src_cols = tuple(str(r[3]) for r in members)
            if members[0][4] is None:  # "REFERENCES parent" means its primary key
                ref_cols = self._fetch_columns(schema_q, quote_identifier(ref_table, EngineKind.SQLITE))[1]
            else:
                ref_cols = tuple(str(r[4]) for r in members)
            on_update = str(members[0][5] or "")
            on_delete = str(members[0][6] or "")
            fks.append(
                ForeignKey(
                    name=f"fk_{fk_id}_{ref_table}",
                    columns=src_cols,
                    referenced_schema=schema_name,
                    referenced_table=ref_table,
                    referenced_columns=ref_cols,
                    on_delete="" if on_delete.upper() == "NO ACTION" else on_delete,
                    on_update="" if on_update.upper() == "NO ACTION" else on_update,
                )
            )
        return tuple(fks)

    def _fetch_indexes(
        self, schema_q: str, table_q: str, master: str
    ) -> tuple[tuple[Index, ...], tuple[UniqueConstraint, ...], set[str]]:
        rows = self._query(f"PRAGMA {schema_q}.index_list({table_q})")
        indexes: list[Index] = []
        uniques: list[UniqueConstraint] = []
        unique_single: set[str] = set()
        for row in rows:
            idx_name = str(row[1])
            is_unique = bool(row[2])
            origin = str(row[3]) if len(row) > 3 else ""
            idx_q = quote_identifier(idx_name, EngineKind.SQLITE)
            info_rows = self._query(f"PRAGMA {schema_q}.index_info({idx_q})")
            if origin == "pk":
                continue
            has_expressions = any(r[2] is None for r in info_rows)
            cols = tuple(str(r[2] or "<expression>") for r in sorted(info_rows, key=lambda r: int(r[0])))
            if origin == "u":
                uniques.append(UniqueConstraint(name=idx_name, columns=cols))
                if len(cols) == 1:
                    unique_single.add(cols[0])
                continue
            partial = bool(row[4]) if len(row) > 4 else False
            sql = str(self._scalar(f"SELECT sql FROM {master} WHERE type = 'index' AND name = ?", (idx_name,)) or "")  # noqa: S608
            condition = re.search(r"\bWHERE\b(.*)$", sql, re.IGNORECASE | re.DOTALL) if partial else None
            indexes.append(
                Index(
                    name=idx_name,
                    columns=cols,
                    unique=is_unique,
                    index_type="BTREE",
                    filter_condition=condition[1].strip() if condition else "",
                    has_expressions=has_expressions,
                    definition=sql,
                )
            )
            if is_unique and len(cols) == 1 and not partial and not has_expressions:
                unique_single.add(cols[0])
        return tuple(indexes), tuple(uniques), unique_single

    def _fetch_triggers(self, master: str) -> dict[str, list[Trigger]]:
        rows = self._query(
            f"SELECT tbl_name, name, sql FROM {master} WHERE type = 'trigger' ORDER BY tbl_name, name"  # noqa: S608
        )
        by_table: dict[str, list[Trigger]] = {}
        for tbl_name, trig_name, sql in rows:
            by_table.setdefault(str(tbl_name), []).append(
                Trigger(name=str(trig_name), definition=str(sql or "").strip())
            )
        return by_table
