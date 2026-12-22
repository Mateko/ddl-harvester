"""PostgreSQL DDL & metadata crawler (``pg_catalog`` introspection, read-only session).

Supports ``psycopg`` (v3) with automatic fallback to ``psycopg2``. Also compatible
with extensions of PostgreSQL (TimescaleDB, Citus). Needs PostgreSQL 12 or newer.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Final

from ddl_harvester.crawlers.base import CrawlOptions, DbConnection, MissingDriverError, SchemaFilter, SqlCrawler
from ddl_harvester.domain.models import (
    CheckConstraint,
    Column,
    Diagnostic,
    EngineKind,
    EnumType,
    ForeignKey,
    Index,
    ObjectKind,
    PartitionInfo,
    SchemaObject,
    Sequence,
    TableObject,
    Trigger,
    UniqueConstraint,
)

_PG_SYSTEM_SCHEMAS: Final = frozenset({"pg_catalog", "information_schema", "pg_toast*", "pg_temp_*"})
_RELKIND_MAP: Final[dict[str, ObjectKind]] = {
    "r": ObjectKind.TABLE,
    "p": ObjectKind.PARTITIONED_TABLE,
    "v": ObjectKind.VIEW,
    "m": ObjectKind.MATERIALIZED_VIEW,
    "f": ObjectKind.FOREIGN_TABLE,
}
_PART_STRATEGIES: Final[dict[str, str]] = {"r": "RANGE", "l": "LIST", "h": "HASH"}


class PostgresCrawler(SqlCrawler):
    """Crawls PostgreSQL schemas via ``pg_catalog`` in a read-only session."""

    engine = EngineKind.POSTGRESQL
    aliases = ("postgres", "pg")
    display_name = "PostgreSQL"
    driver_package = "psycopg"
    driver_extra = "postgres"
    default_port = 5432
    system_schemas = _PG_SYSTEM_SCHEMAS

    def _open_connection(self) -> DbConnection:
        params: dict[str, Any] = {
            "host": self.target.host or "localhost",
            "port": self.target.port or 5432,
            "dbname": self.target.database or "postgres",
            "options": "-c default_transaction_read_only=on "
            f"-c statement_timeout={max(1, round(self.query_timeout_seconds * 1000))}",
        }
        for key in ("sslrootcert", "sslcert", "sslkey", "connect_timeout"):
            if value := self.target.options.get(key):
                params[key] = value
        if self.target.username:
            params["user"] = self.target.username
        if pwd := self.target.password_value():
            params["password"] = pwd
        if self.target.ssl_mode:
            params["sslmode"] = self.target.ssl_mode

        try:
            psycopg = self._import_driver("psycopg", extra="postgres")
        except MissingDriverError as missing:
            try:
                psycopg2 = self._import_driver("psycopg2", extra="postgres")
            except MissingDriverError:
                raise missing from None
            conn = psycopg2.connect(**params)
            conn.autocommit = True
            return conn
        return psycopg.connect(**params, autocommit=True)

    def fetch_server_version(self) -> str:
        ver = self._scalar("SELECT version()")
        return str(ver or "PostgreSQL")

    def list_schemas(self) -> list[str]:
        rows = self._query(
            "SELECT n.nspname, pg_catalog.pg_get_userbyid(n.nspowner) AS owner, "
            "COALESCE(pg_catalog.obj_description(n.oid, 'pg_namespace'), '') AS comment "
            "FROM pg_catalog.pg_namespace n ORDER BY n.nspname"
        )
        return [str(r[0]) for r in rows if r and r[0]]

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        relkinds = ["r", "p", "v", "m", "f"] if options.include_views else ["r", "p", "f"]
        obj_rows = self._query_dicts(
            "SELECT c.relname, c.relkind, pg_catalog.pg_get_userbyid(c.relowner) AS owner, "
            "COALESCE(pg_catalog.obj_description(c.oid, 'pg_class'), '') AS comment, "
            "CASE WHEN c.relkind IN ('v', 'm') THEN pg_catalog.pg_get_viewdef(c.oid, true) ELSE '' END AS view_sql, "
            "CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint ELSE NULL END AS reltuples, "
            "COALESCE(pt.partstrat::text, '') AS part_strategy, "
            "CASE WHEN pt.partrelid IS NOT NULL THEN pg_catalog.pg_get_partkeydef(c.oid) ELSE '' END AS part_key, "
            "(SELECT count(*) FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid) AS part_count, "
            "ARRAY(SELECT a.attname FROM unnest(pt.partattrs::int2[]) WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum ORDER BY k.ord) AS part_cols "
            "FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "LEFT JOIN pg_catalog.pg_partitioned_table pt ON pt.partrelid = c.oid "
            "WHERE n.nspname = %s AND c.relkind = ANY(%s) AND NOT c.relispartition "
            "ORDER BY c.relname",
            (schema_name, relkinds),
        )
        col_rows = self._query_dicts(
            "SELECT c.relname, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type, "
            "a.attnum, a.attnotnull AS not_null, "
            "COALESCE(pg_catalog.pg_get_expr(ad.adbin, ad.adrelid), '') AS default_expr, "
            "COALESCE(pg_catalog.col_description(c.oid, a.attnum), '') AS comment, "
            "(a.attidentity <> '') AS is_identity, (a.attgenerated <> '') AS is_generated "
            "FROM pg_catalog.pg_attribute a "
            "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum "
            "WHERE n.nspname = %s AND a.attnum > 0 AND NOT a.attisdropped "
            "ORDER BY c.relname, a.attnum",
            (schema_name,),
        )
        con_rows = self._query_dicts(
            "SELECT c.relname, con.conname, con.contype, pg_catalog.pg_get_constraintdef(con.oid) AS condef, "
            "COALESCE(pg_catalog.pg_get_expr(con.conbin, con.conrelid), '') AS check_expr, "
            "ARRAY(SELECT a.attname FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid "
            "AND a.attnum = k.attnum ORDER BY k.ord) AS cols, "
            "COALESCE(rn.nspname, '') AS ref_schema, COALESCE(rc.relname, '') AS ref_table, "
            "ARRAY(SELECT a.attname FROM unnest(con.confkey) WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid = con.confrelid "
            "AND a.attnum = k.attnum ORDER BY k.ord) AS ref_cols "
            "FROM pg_catalog.pg_constraint con "
            "JOIN pg_catalog.pg_class c ON c.oid = con.conrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "LEFT JOIN pg_catalog.pg_class rc ON rc.oid = con.confrelid "
            "LEFT JOIN pg_catalog.pg_namespace rn ON rn.oid = rc.relnamespace "
            "WHERE n.nspname = %s AND con.contype IN ('p', 'f', 'u', 'c') "
            "ORDER BY c.relname, con.conname",
            (schema_name,),
        )
        idx_rows = (
            self._query_dicts(
                "SELECT t.relname, i.relname AS idxname, ix.indisunique, am.amname, "
                "ARRAY(SELECT COALESCE(a.attname, pg_catalog.pg_get_indexdef(ix.indexrelid, k.ord::int, true)) "
                "FROM unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) "
                "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum AND k.attnum > 0 "
                "WHERE k.ord <= ix.indnkeyatts ORDER BY k.ord) AS cols, "
                "ix.indexprs IS NOT NULL AS has_expressions, pg_catalog.pg_get_indexdef(ix.indexrelid) AS definition, "
                "COALESCE(pg_catalog.pg_get_expr(ix.indpred, ix.indrelid), '') AS filter_expr "
                "FROM pg_catalog.pg_index ix "
                "JOIN pg_catalog.pg_class t ON t.oid = ix.indrelid "
                "JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid "
                "JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace "
                "JOIN pg_catalog.pg_am am ON am.oid = i.relam "
                "WHERE n.nspname = %s AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con "
                "WHERE con.conindid = ix.indexrelid AND con.contype IN ('p', 'u')) ORDER BY t.relname, i.relname",
                (schema_name,),
            )
            if options.include_indexes
            else []
        )
        seq_rows = (
            self._optional_query(
                "SELECT sequencename, data_type::text AS data_type, start_value, increment_by, "
                "min_value, max_value, cycle "
                "FROM pg_catalog.pg_sequences WHERE schemaname = %s AND NOT EXISTS ("  # those of identity columns
                "SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = 'pg_catalog.pg_class'::regclass "
                "AND d.objid = format('%%I.%%I', schemaname, sequencename)::regclass AND d.deptype = 'i') "
                "ORDER BY sequencename",
                (schema_name,),
                diagnostics,
                schema=schema_name,
                reads=("sequences",),
            )
            if options.include_sequences
            else []
        )
        trig_rows = (
            self._optional_query(
                "SELECT c.relname, tr.tgname, pg_catalog.pg_get_triggerdef(tr.oid) AS tgdef, "
                "tr.tgenabled <> 'D' AS enabled, "
                # built-in functions and those of an extension are there already
                "CASE WHEN fn.nspname = 'pg_catalog' OR EXISTS (SELECT 1 FROM pg_catalog.pg_depend d "
                "WHERE d.classid = 'pg_catalog.pg_proc'::regclass AND d.objid = tr.tgfoid AND d.deptype = 'e') "
                "THEN '' ELSE pg_catalog.pg_get_functiondef(tr.tgfoid) END AS function_ddl "
                "FROM pg_catalog.pg_trigger tr "
                "JOIN pg_catalog.pg_class c ON c.oid = tr.tgrelid "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "JOIN pg_catalog.pg_proc p ON p.oid = tr.tgfoid "
                "JOIN pg_catalog.pg_namespace fn ON fn.oid = p.pronamespace "
                "WHERE n.nspname = %s AND NOT tr.tgisinternal ORDER BY c.relname, tr.tgname",
                (schema_name,),
                diagnostics,
                schema=schema_name,
                reads=("triggers",),
            )
            if options.include_triggers
            else []
        )
        enum_rows = self._optional_query(
            "SELECT t.typname, COALESCE(pg_catalog.obj_description(t.oid, 'pg_type'), '') AS comment, "
            "ARRAY(SELECT e.enumlabel::text FROM pg_catalog.pg_enum e WHERE e.enumtypid = t.oid "
            "ORDER BY e.enumsortorder) AS labels "
            "FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace "
            "WHERE n.nspname = %s AND t.typtype = 'e' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d "
            "WHERE d.classid = 'pg_catalog.pg_type'::regclass AND d.objid = t.oid AND d.deptype = 'e') "
            "ORDER BY t.typname",
            (schema_name,),
            diagnostics,
            schema=schema_name,
            reads=("enum types",),
        )

        cols_by_tbl: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in col_rows:
            cols_by_tbl[str(row["relname"])].append(row)

        pks, fks, uniques, checks = _group_pg_constraints(con_rows)
        idxs_by_tbl = _group_pg_indexes(idx_rows)
        trigs_by_tbl: dict[str, list[Trigger]] = defaultdict(list)
        for row in trig_rows:
            trigs_by_tbl[str(row["relname"])].append(
                Trigger(
                    name=str(row["tgname"]),
                    definition=str(row.get("tgdef") or ""),
                    function_ddl=str(row.get("function_ddl") or "").strip(),
                    enabled=bool(row.get("enabled", True)),
                )
            )

        tables: list[TableObject] = []
        for row in obj_rows:
            tname = str(row["relname"])
            if not schema_filter.allow_table(tname):
                continue
            kind = _RELKIND_MAP.get(str(row.get("relkind") or "r"), ObjectKind.TABLE)
            pk_cols = tuple(pks.get(tname, ()))
            uq_list = tuple(uniques.get(tname, ()))
            single_uq = {u.columns[0] for u in uq_list if len(u.columns) == 1}
            pk_set = set(pk_cols)
            columns = tuple(
                Column(
                    name=str(c["attname"]),
                    data_type=str(c.get("data_type") or ""),
                    ordinal_position=int(c.get("attnum") or 0),
                    nullable=not bool(c.get("not_null")),
                    primary_key=str(c["attname"]) in pk_set,
                    unique=str(c["attname"]) in single_uq,
                    default="" if c.get("is_generated") else str(c.get("default_expr") or ""),
                    generation_expression=str(c.get("default_expr") or "") if c.get("is_generated") else "",
                    comment=str(c.get("comment") or ""),
                    is_identity=bool(c.get("is_identity")),
                    is_generated=bool(c.get("is_generated")),
                )
                for c in cols_by_tbl.get(tname, ())
            )
            part_strat = _PART_STRATEGIES.get(str(row.get("part_strategy") or "").lower(), "")
            partitioning = (
                PartitionInfo(
                    strategy=part_strat,
                    columns=tuple(str(c) for c in (row.get("part_cols") or ())),
                    partition_count=int(row.get("part_count") or 0),
                    expression=str(row.get("part_key") or ""),
                )
                if part_strat
                else None
            )
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=kind,
                    columns=columns,
                    primary_key=pk_cols,
                    foreign_keys=tuple(fks.get(tname, ())),
                    unique_constraints=uq_list,
                    check_constraints=tuple(checks.get(tname, ())),
                    indexes=tuple(idxs_by_tbl.get(tname, ())),
                    triggers=tuple(trigs_by_tbl.get(tname, ())),
                    partitioning=partitioning,
                    comment=str(row.get("comment") or ""),
                    view_sql=str(row.get("view_sql") or "").strip(),
                    row_count_estimate=int(row["reltuples"]) if row.get("reltuples") is not None else None,
                    owner=str(row.get("owner") or ""),
                )
            )

        sequences = tuple(
            Sequence(
                schema=schema_name,
                name=str(s["sequencename"]),
                data_type=str(s.get("data_type") or ""),
                start_value=s.get("start_value"),
                increment_by=s.get("increment_by"),
                min_value=s.get("min_value"),
                max_value=s.get("max_value"),
                cycle=bool(s.get("cycle")),
            )
            for s in seq_rows
        )
        enums = tuple(
            EnumType(
                schema=schema_name,
                name=str(e["typname"]),
                values=tuple(str(v) for v in e.get("labels") or ()),
                comment=str(e.get("comment") or ""),
            )
            for e in enum_rows
        )
        return SchemaObject(name=schema_name, tables=tuple(tables), sequences=sequences, enums=enums)


def _group_pg_constraints(
    rows: list[dict[str, Any]],
) -> tuple[
    dict[str, tuple[str, ...]],
    dict[str, list[ForeignKey]],
    dict[str, list[UniqueConstraint]],
    dict[str, list[CheckConstraint]],
]:
    pks: dict[str, tuple[str, ...]] = {}
    fks: dict[str, list[ForeignKey]] = defaultdict(list)
    uniques: dict[str, list[UniqueConstraint]] = defaultdict(list)
    checks: dict[str, list[CheckConstraint]] = defaultdict(list)
    for row in rows:
        tname = str(row["relname"])
        cname = str(row["conname"])
        ctype = str(row["contype"]).lower()
        cols = tuple(str(c) for c in (row.get("cols") or ()))
        if ctype == "p":
            pks[tname] = cols
        elif ctype == "u":
            uniques[tname].append(UniqueConstraint(name=cname, columns=cols))
        elif ctype == "f":
            ref_cols = tuple(str(c) for c in (row.get("ref_cols") or ()))
            condef = str(row.get("condef") or "")
            fks[tname].append(
                ForeignKey(
                    name=cname,
                    columns=cols,
                    referenced_schema=str(row.get("ref_schema") or ""),
                    referenced_table=str(row.get("ref_table") or ""),
                    referenced_columns=ref_cols,
                    on_delete=_parse_pg_fk_action(condef, "ON DELETE"),
                    on_update=_parse_pg_fk_action(condef, "ON UPDATE"),
                )
            )
        elif ctype == "c":
            expr = str(row.get("check_expr") or "")  # the definition may end in NOT VALID
            if not expr:
                expr = str(row.get("condef") or "").removeprefix("CHECK ").strip()
                expr = expr[1:-1] if expr.startswith("(") and expr.endswith(")") else expr
            checks[tname].append(CheckConstraint(name=cname, expression=expr))
    return pks, fks, uniques, checks


def _parse_pg_fk_action(condef: str, keyword: str) -> str:
    upper = condef.upper()
    idx = upper.find(keyword)
    if idx == -1:
        return ""
    rest = upper[idx + len(keyword) :].strip()
    for action in ("SET NULL", "SET DEFAULT", "RESTRICT", "CASCADE"):
        if rest.startswith(action):
            return action
    return ""


def _group_pg_indexes(rows: list[dict[str, Any]]) -> dict[str, list[Index]]:
    result: dict[str, list[Index]] = defaultdict(list)
    for row in rows:
        cols = tuple(str(c) for c in (row.get("cols") or ()))
        result[str(row["relname"])].append(
            Index(
                name=str(row["idxname"]),
                columns=cols,
                unique=bool(row.get("indisunique")),
                index_type=str(row.get("amname") or "").upper(),
                filter_condition=str(row.get("filter_expr") or ""),
                has_expressions=bool(row.get("has_expressions")),
                definition=str(row.get("definition") or ""),
            )
        )
    return result
