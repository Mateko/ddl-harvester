"""Oracle Database DDL & metadata crawler with full TNS, Easy Connect, and Wallet support.

Uses ``python-oracledb`` in thin mode by default (no Oracle Instant Client required).
Automatically prefers ``DBA_*`` catalog views when permitted and degrades cleanly to
``ALL_*`` views otherwise; fetches native DDL via ``DBMS_METADATA.GET_DDL`` with
graceful fallback to synthesized DDL when privileges are restricted.
"""

from __future__ import annotations

import logging
import re
from collections import defaultdict
from collections.abc import Iterable
from typing import Any, Final

from ddl_harvester.crawlers.base import CrawlOptions, DbConnection, SchemaFilter, SqlCrawler
from ddl_harvester.domain.models import (
    CheckConstraint,
    Column,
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
    Trigger,
    UniqueConstraint,
)
from ddl_harvester.domain.redaction import safe_error_message

_log = logging.getLogger(__name__)

_ORACLE_SYSTEM_SCHEMAS: Final = frozenset(
    {
        "ANONYMOUS",
        "APEX_*",
        "APPQOSSYS",
        "AUDSYS",
        "CTXSYS",
        "DBSFWUSER",
        "DBSNMP",
        "DIP",
        "DVF",
        "DVSYS",
        "FLOWS_FILES",
        "GGSYS",
        "GSMADMIN_INTERNAL",
        "GSMCATUSER",
        "GSMUSER",
        "LBACSYS",
        "MDDATA",
        "MDSYS",
        "OJVMSYS",
        "OLAPSYS",
        "ORACLE_OCM",
        "ORDDATA",
        "ORDPLUGINS",
        "ORDSYS",
        "OUTLN",
        "REMOTE_SCHEDULER_AGENT",
        "SI_INFORMTN_SCHEMA",
        "SPATIAL_CSW_ADMIN_USR",
        "SPATIAL_WFS_ADMIN_USR",
        "SYS",
        "SYS$UMF",
        "SYSBACKUP",
        "SYSDG",
        "SYSKM",
        "SYSRAC",
        "SYSTEM",
        "WMSYS",
        "XDB",
        "XS$NULL",
    }
)


_IDENTITY_DEFAULT_RE: Final = re.compile(r'"ISEQ\$\$_\d+"\.nextval', re.IGNORECASE)
_NOT_NULL_RE: Final = re.compile(r'(?:"[^"]+"|[\w$#]+)\s+IS\s+NOT\s+NULL', re.IGNORECASE)


class OracleCrawler(SqlCrawler):
    """Automated Oracle crawler supporting TNS aliases, inline descriptors, Easy Connect, and mTLS wallets."""

    engine = EngineKind.ORACLE
    aliases = ("ora", "tns")
    display_name = "Oracle Database"
    driver_package = "oracledb"
    driver_extra = "oracle"
    default_port = 1521
    system_schemas = _ORACLE_SYSTEM_SCHEMAS

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._view_prefix = "ALL"

    def _open_connection(self) -> DbConnection:
        oracledb = self._import_driver("oracledb", extra="oracle")
        if lib_dir := self.target.options.get("lib_dir"):
            oracledb.init_oracle_client(lib_dir=str(lib_dir))

        kwargs: dict[str, Any] = {}
        if self.target.username:
            kwargs["user"] = self.target.username
        if pwd := self.target.password_value():
            kwargs["password"] = pwd

        if self.target.dsn:
            kwargs["dsn"] = self.target.dsn
        elif self.target.tns_alias:
            kwargs["dsn"] = self.target.tns_alias
        elif self.target.host:
            port = self.target.port or 1521
            if self.target.service_name:
                kwargs["dsn"] = oracledb.makedsn(self.target.host, port, service_name=self.target.service_name)
            elif self.target.sid:
                kwargs["dsn"] = oracledb.makedsn(self.target.host, port, sid=self.target.sid)
            else:
                kwargs["dsn"] = f"{self.target.host}:{port}"

        if self.target.tns_admin is not None:
            kwargs["config_dir"] = str(self.target.tns_admin)
        if wallet_dir := self.target.options.get("wallet_location"):
            kwargs["wallet_location"] = str(wallet_dir)
        if wallet_pwd := self.target.options.get("wallet_password"):
            kwargs["wallet_password"] = str(wallet_pwd)
        if str(self.target.options.get("mode", "")).upper() == "SYSDBA":
            kwargs["mode"] = oracledb.AUTH_MODE_SYSDBA

        conn = oracledb.connect(**kwargs)
        conn.call_timeout = max(1, round(self.query_timeout_seconds * 1000))
        return conn

    def fetch_server_version(self) -> str:
        self._detect_dictionary_prefix()
        for query in (
            "SELECT BANNER_FULL FROM V$VERSION WHERE ROWNUM = 1",
            "SELECT BANNER FROM V$VERSION WHERE ROWNUM = 1",
            "SELECT PRODUCT || ' ' || VERSION FROM PRODUCT_COMPONENT_VERSION WHERE ROWNUM = 1",
        ):
            try:
                val = self._scalar(query)
                if val:
                    return str(val)
            except Exception:  # noqa: BLE001
                _log.debug("Oracle version query fallback: %s", query, exc_info=True)
                continue
        return "Oracle Database"

    def _detect_dictionary_prefix(self) -> None:
        try:
            self._query("SELECT 1 FROM DBA_TABLES WHERE ROWNUM = 1")
            self._view_prefix = "DBA"
        except Exception:  # noqa: BLE001
            self._view_prefix = "ALL"

    def list_schemas(self) -> list[str]:
        rows = self._query("SELECT USERNAME FROM ALL_USERS ORDER BY USERNAME")
        return [str(r[0]) for r in rows if r and r[0]]

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        p = self._view_prefix
        params = {"owner": schema_name}

        table_rows = self._query_dicts(
            f"SELECT t.TABLE_NAME, t.PARTITIONED, t.NUM_ROWS, t.TABLESPACE_NAME, c.COMMENTS "  # noqa: S608
            f"FROM {p}_TABLES t "
            f"LEFT JOIN {p}_TAB_COMMENTS c ON c.OWNER = t.OWNER AND c.TABLE_NAME = t.TABLE_NAME "
            f"WHERE t.OWNER = :owner AND t.NESTED = 'NO' ORDER BY t.TABLE_NAME",
            params,
        )
        view_rows = (
            self._query_dicts(
                f"SELECT v.VIEW_NAME, v.TEXT, c.COMMENTS "  # noqa: S608
                f"FROM {p}_VIEWS v "
                f"LEFT JOIN {p}_TAB_COMMENTS c ON c.OWNER = v.OWNER AND c.TABLE_NAME = v.VIEW_NAME "
                f"WHERE v.OWNER = :owner ORDER BY v.VIEW_NAME",
                params,
            )
            if options.include_views
            else []
        )
        mview_rows = (
            self._query_dicts(
                f"SELECT m.MVIEW_NAME, m.QUERY, c.COMMENTS "  # noqa: S608
                f"FROM {p}_MVIEWS m "
                f"LEFT JOIN {p}_MVIEW_COMMENTS c ON c.OWNER = m.OWNER AND c.MVIEW_NAME = m.MVIEW_NAME "
                f"WHERE m.OWNER = :owner ORDER BY m.MVIEW_NAME",
                params,
            )
            if options.include_views
            else []
        )
        # *_TABLES lists the table that holds a materialized view's rows under the view's own name.
        containers = {str(r["mview_name"]) for r in mview_rows}
        col_rows = self._query_dicts(
            f"SELECT col.TABLE_NAME, col.COLUMN_NAME, col.DATA_TYPE, col.DATA_LENGTH, "  # noqa: S608
            f"col.CHAR_LENGTH, col.CHAR_USED, col.DATA_PRECISION, col.DATA_SCALE, "
            f"col.NULLABLE, col.COLUMN_ID, col.DATA_DEFAULT, col.VIRTUAL_COLUMN, com.COMMENTS "
            f"FROM {p}_TAB_COLS col "
            f"LEFT JOIN {p}_COL_COMMENTS com "
            f"  ON com.OWNER = col.OWNER AND com.TABLE_NAME = col.TABLE_NAME AND com.COLUMN_NAME = col.COLUMN_NAME "
            f"WHERE col.OWNER = :owner AND col.HIDDEN_COLUMN = 'NO' ORDER BY col.TABLE_NAME, col.COLUMN_ID",
            params,
        )
        con_rows = self._query_dicts(
            f"SELECT con.TABLE_NAME, con.CONSTRAINT_NAME, con.CONSTRAINT_TYPE, "  # noqa: S608
            f"cc.COLUMN_NAME, cc.POSITION, rcon.OWNER AS R_OWNER, rcon.TABLE_NAME AS R_TABLE_NAME, "
            f"rcc.COLUMN_NAME AS R_COLUMN_NAME, con.DELETE_RULE, con.INDEX_NAME, con.SEARCH_CONDITION "
            f"FROM {p}_CONSTRAINTS con "
            f"LEFT JOIN {p}_CONS_COLUMNS cc ON cc.OWNER = con.OWNER AND cc.CONSTRAINT_NAME = con.CONSTRAINT_NAME "
            f"LEFT JOIN {p}_CONSTRAINTS rcon ON rcon.OWNER = con.R_OWNER "
            f"  AND rcon.CONSTRAINT_NAME = con.R_CONSTRAINT_NAME "
            f"LEFT JOIN {p}_CONS_COLUMNS rcc ON rcc.OWNER = rcon.OWNER "
            f"  AND rcc.CONSTRAINT_NAME = rcon.CONSTRAINT_NAME AND rcc.POSITION = cc.POSITION "
            f"WHERE con.OWNER = :owner AND con.CONSTRAINT_TYPE IN ('P', 'R', 'U', 'C') "
            f"ORDER BY con.TABLE_NAME, con.CONSTRAINT_NAME, cc.POSITION",
            params,
        )
        idx_rows = (
            self._query_dicts(
                f"SELECT i.TABLE_NAME, i.INDEX_NAME, i.UNIQUENESS, i.INDEX_TYPE, ic.COLUMN_NAME, ic.COLUMN_POSITION, "  # noqa: S608
                f"ie.COLUMN_EXPRESSION FROM {p}_INDEXES i "
                f"JOIN {p}_IND_COLUMNS ic ON ic.INDEX_OWNER = i.OWNER AND ic.INDEX_NAME = i.INDEX_NAME "
                f"LEFT JOIN {p}_IND_EXPRESSIONS ie ON ie.INDEX_OWNER = ic.INDEX_OWNER "
                f"  AND ie.INDEX_NAME = ic.INDEX_NAME AND ie.COLUMN_POSITION = ic.COLUMN_POSITION "
                f"WHERE i.TABLE_OWNER = :owner ORDER BY i.TABLE_NAME, i.INDEX_NAME, ic.COLUMN_POSITION",
                params,
            )
            if options.include_indexes
            else []
        )
        part_rows = self._optional_query(
            f"SELECT p.NAME, pt.PARTITIONING_TYPE, p.COLUMN_NAME, p.COLUMN_POSITION "  # noqa: S608
            f"FROM {p}_PART_KEY_COLUMNS p "
            f"LEFT JOIN {p}_PART_TABLES pt ON pt.OWNER = p.OWNER AND pt.TABLE_NAME = p.NAME "
            f"WHERE p.OWNER = :owner AND p.OBJECT_TYPE = 'TABLE' ORDER BY p.NAME, p.COLUMN_POSITION",
            params,
            diagnostics,
            schema=schema_name,
            reads=("partitions",),
        )
        seq_rows = (
            self._optional_query(
                f"SELECT SEQUENCE_NAME, MIN_VALUE, MAX_VALUE, INCREMENT_BY, CYCLE_FLAG "  # noqa: S608
                f"FROM {p}_SEQUENCES WHERE SEQUENCE_OWNER = :owner ORDER BY SEQUENCE_NAME",
                params,
                diagnostics,
                schema=schema_name,
                reads=("sequences",),
            )
            if options.include_sequences
            else []
        )
        trig_rows = (
            self._optional_query(
                f"SELECT TABLE_NAME, TRIGGER_NAME, TRIGGER_TYPE, TRIGGERING_EVENT, TRIGGER_BODY "  # noqa: S608
                f"FROM {p}_TRIGGERS WHERE TABLE_OWNER = :owner ORDER BY TABLE_NAME, TRIGGER_NAME",
                params,
                diagnostics,
                schema=schema_name,
                reads=("triggers",),
            )
            if options.include_triggers
            else []
        )

        # Group child metadata by table name.
        cols_by_tbl: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in col_rows:
            cols_by_tbl[str(row["table_name"])].append(row)

        pks, fks, uniques, checks = _group_oracle_constraints(con_rows)
        # The index behind a key is no index of its own.
        of_keys = {str(r["index_name"]) for r in con_rows if r["constraint_type"] in ("P", "U") and r.get("index_name")}
        idxs_by_tbl = _group_oracle_indexes([r for r in idx_rows if str(r["index_name"]) not in of_keys])
        parts_by_tbl = _group_oracle_partitions(part_rows)
        trigs_by_tbl = _group_oracle_triggers(trig_rows)

        tables: list[TableObject] = []
        for row in table_rows:
            tname = str(row["table_name"])
            if tname in containers or tname.startswith("BIN$") or not schema_filter.allow_table(tname):
                continue
            pk_cols = tuple(pks.get(tname, ()))
            uq_list = tuple(uniques.get(tname, ()))
            part_info = parts_by_tbl.get(tname)
            part_cols = set(part_info.columns) if part_info else set()
            columns = _build_oracle_columns(cols_by_tbl.get(tname, ()), pk_cols, uq_list, part_cols)
            ddl = (
                self._fetch_dbms_metadata("TABLE", tname, schema_name, diagnostics) if options.fetch_native_ddl else ""
            )
            is_partitioned = str(row.get("partitioned") or "").upper() == "YES"
            props = tuple(sorted((k, str(v)) for k, v in (("tablespace", row.get("tablespace_name")),) if v))
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=ObjectKind.PARTITIONED_TABLE if is_partitioned else ObjectKind.TABLE,
                    columns=columns,
                    primary_key=pk_cols,
                    foreign_keys=tuple(fks.get(tname, ())),
                    unique_constraints=uq_list,
                    check_constraints=tuple(checks.get(tname, ())),
                    indexes=tuple(idxs_by_tbl.get(tname, ())),
                    triggers=tuple(trigs_by_tbl.get(tname, ())),
                    partitioning=part_info,
                    comment=str(row.get("comments") or ""),
                    ddl=ddl,
                    row_count_estimate=_to_int(row.get("num_rows")),
                    owner=schema_name,
                    properties=props,
                )
            )

        for row in view_rows:
            vname = str(row["view_name"])
            if not schema_filter.allow_table(vname):
                continue
            columns = _build_oracle_columns(cols_by_tbl.get(vname, ()), (), (), set())
            ddl = self._fetch_dbms_metadata("VIEW", vname, schema_name, diagnostics) if options.fetch_native_ddl else ""
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=vname,
                    kind=ObjectKind.VIEW,
                    columns=columns,
                    comment=str(row.get("comments") or ""),
                    ddl=ddl,
                    view_sql=str(row.get("text") or "").strip(),
                    owner=schema_name,
                )
            )

        for row in mview_rows:
            mvname = str(row["mview_name"])
            if not schema_filter.allow_table(mvname):
                continue
            columns = _build_oracle_columns(cols_by_tbl.get(mvname, ()), (), (), set())
            ddl = (
                self._fetch_dbms_metadata("MATERIALIZED_VIEW", mvname, schema_name, diagnostics)
                if options.fetch_native_ddl
                else ""
            )
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=mvname,
                    kind=ObjectKind.MATERIALIZED_VIEW,
                    columns=columns,
                    comment=str(row.get("comments") or ""),
                    ddl=ddl,
                    view_sql=str(row.get("query") or "").strip(),
                    owner=schema_name,
                )
            )

        sequences = tuple(
            Sequence(
                schema=schema_name,
                name=str(r["sequence_name"]),
                min_value=_to_int(r.get("min_value")),
                max_value=_to_int(r.get("max_value")),
                increment_by=_to_int(r.get("increment_by")),
                cycle=str(r.get("cycle_flag") or "").upper() == "Y",
            )
            for r in seq_rows
            if not str(r["sequence_name"]).startswith("ISEQ$$_")  # of an identity column
        )
        return SchemaObject(name=schema_name, owner=schema_name, tables=tuple(tables), sequences=sequences)

    def _fetch_dbms_metadata(self, obj_type: str, obj_name: str, owner: str, diagnostics: list[Diagnostic]) -> str:
        try:
            val = self._scalar(
                "SELECT DBMS_METADATA.GET_DDL(:obj_type, :obj_name, :owner) FROM DUAL",
                {"obj_type": obj_type, "obj_name": obj_name, "owner": owner},
            )
            if val is None:
                return ""
            return str(val.read() if hasattr(val, "read") else val).strip()
        except Exception as err:  # noqa: BLE001
            diagnostics.append(
                Diagnostic(
                    target=f"{owner}.{obj_name}",
                    message=f"DBMS_METADATA.GET_DDL unavailable (using synthesized DDL): {safe_error_message(err)}",
                    severity=Severity.INFO,
                    source="oracle",
                )
            )
            return ""


def _format_oracle_type(row: dict[str, Any]) -> str:
    dtype = str(row.get("data_type") or "").upper()
    precision = _to_int(row.get("data_precision"))
    scale = _to_int(row.get("data_scale"))
    char_len = _to_int(row.get("char_length"))
    data_len = _to_int(row.get("data_length"))
    char_used = str(row.get("char_used") or "").upper()

    if dtype == "NUMBER":
        if precision is not None:
            if scale is not None and scale != 0:
                return f"NUMBER({precision},{scale})"
            return f"NUMBER({precision})"
        if scale is not None:
            return f"NUMBER(*,{scale})"
        return "NUMBER"
    if dtype in ("VARCHAR2", "CHAR", "NVARCHAR2", "NCHAR"):
        length = char_len or data_len
        if length:
            suffix = " CHAR" if char_used == "C" and dtype in ("VARCHAR2", "CHAR") else ""
            return f"{dtype}({length}{suffix})"
    if dtype == "RAW" and data_len:
        return f"RAW({data_len})"
    return dtype or "UNKNOWN"


def _build_oracle_columns(
    rows: Iterable[dict[str, Any]],
    pk_cols: tuple[str, ...],
    uniques: tuple[UniqueConstraint, ...],
    part_cols: set[str],
) -> tuple[Column, ...]:
    pk_set = set(pk_cols)
    single_uq = {u.columns[0] for u in uniques if len(u.columns) == 1}
    result: list[Column] = []
    for row in rows:
        name = str(row["column_name"])
        default = str(row.get("data_default") or "").strip()
        is_virtual = str(row.get("virtual_column") or "").upper() == "YES"
        is_identity = bool(_IDENTITY_DEFAULT_RE.search(default))
        result.append(
            Column(
                name=name,
                data_type=_format_oracle_type(row),
                ordinal_position=_to_int(row.get("column_id")) or 0,
                nullable=str(row.get("nullable") or "Y").upper() != "N",
                primary_key=name in pk_set,
                unique=name in single_uq,
                default="" if is_virtual or is_identity else default,
                is_identity=is_identity,
                is_generated=is_virtual,
                generation_expression=default if is_virtual else "",
                comment=str(row.get("comments") or "").strip(),
                is_partition_key=name in part_cols,
                character_maximum_length=_to_int(row.get("char_length")) or _to_int(row.get("data_length")),
                numeric_precision=_to_int(row.get("data_precision")),
                numeric_scale=_to_int(row.get("data_scale")),
            )
        )
    return tuple(result)


def _group_oracle_constraints(
    rows: list[dict[str, Any]],
) -> tuple[
    dict[str, list[str]],
    dict[str, list[ForeignKey]],
    dict[str, list[UniqueConstraint]],
    dict[str, list[CheckConstraint]],
]:
    pks: dict[str, list[str]] = defaultdict(list)
    uq_raw: dict[tuple[str, str], list[str]] = defaultdict(list)
    fk_raw: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    checks: dict[str, list[CheckConstraint]] = defaultdict(list)
    seen_checks: set[tuple[str, str]] = set()

    for row in rows:
        tname = str(row["table_name"])
        cname = str(row["constraint_name"])
        ctype = str(row["constraint_type"]).upper()
        col = row.get("column_name")
        if ctype == "P" and col:
            pks[tname].append(str(col))
        elif ctype == "U" and col:
            uq_raw[(tname, cname)].append(str(col))
        elif ctype == "R" and col:
            fk_raw[(tname, cname)].append(row)
        elif ctype == "C" and (tname, cname) not in seen_checks:
            cond = str(row.get("search_condition") or "").strip()
            # A NOT NULL column is a check constraint too ("COL" IS NOT NULL); the column says it already.
            if cond and not _NOT_NULL_RE.fullmatch(cond):
                seen_checks.add((tname, cname))
                checks[tname].append(CheckConstraint(name=cname, expression=cond))

    uniques: dict[str, list[UniqueConstraint]] = defaultdict(list)
    for (tname, cname), cols in uq_raw.items():
        uniques[tname].append(UniqueConstraint(name=cname, columns=tuple(cols)))

    fks: dict[str, list[ForeignKey]] = defaultdict(list)
    for (tname, cname), items in fk_raw.items():
        first = items[0]
        ref_tbl = str(first.get("r_table_name") or "")
        if not ref_tbl:
            continue
        delete_rule = str(first.get("delete_rule") or "")
        fks[tname].append(
            ForeignKey(
                name=cname,
                columns=tuple(str(i["column_name"]) for i in items),
                referenced_schema=str(first.get("r_owner") or ""),
                referenced_table=ref_tbl,
                referenced_columns=tuple(str(i.get("r_column_name") or i["column_name"]) for i in items),
                on_delete="" if delete_rule.upper() == "NO ACTION" else delete_rule,
            )
        )
    return pks, fks, uniques, checks


def _index_part(row: dict[str, Any]) -> tuple[str, bool]:
    """What an index covers at one position, and whether that is an expression."""
    expression = str(row.get("column_expression") or "").strip()
    if not expression:
        return str(row.get("column_name") or ""), False
    if plain := re.fullmatch(r'"([^"]+)"', expression):  # a descending column
        return plain[1], False
    return expression, True


def _group_oracle_indexes(rows: list[dict[str, Any]]) -> dict[str, list[Index]]:
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[(str(row["table_name"]), str(row["index_name"]))].append(row)
    result: dict[str, list[Index]] = defaultdict(list)
    for (tname, iname), items in grouped.items():
        first = items[0]
        parts = [_index_part(i) for i in items]
        result[tname].append(
            Index(
                name=iname,
                columns=tuple(name for name, _ in parts),
                has_expressions=any(is_expression for _, is_expression in parts),
                unique=str(first.get("uniqueness") or "").upper() == "UNIQUE",
                index_type=str(first.get("index_type") or ""),
            )
        )
    return result


def _group_oracle_partitions(rows: list[dict[str, Any]]) -> dict[str, PartitionInfo]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[str(row["name"])].append(row)
    result: dict[str, PartitionInfo] = {}
    for tname, items in grouped.items():
        strategy = str(items[0].get("partitioning_type") or "RANGE").upper()
        cols = tuple(str(i["column_name"]) for i in items if i.get("column_name"))
        result[tname] = PartitionInfo(strategy=strategy, columns=cols)
    return result


def _group_oracle_triggers(rows: list[dict[str, Any]]) -> dict[str, list[Trigger]]:
    result: dict[str, list[Trigger]] = defaultdict(list)
    for row in rows:
        events = tuple(e.strip() for e in str(row.get("triggering_event") or "").split("OR") if e.strip())
        result[str(row["table_name"])].append(
            Trigger(
                name=str(row["trigger_name"]),
                timing=str(row.get("trigger_type") or ""),
                events=events,
                definition=str(row.get("trigger_body") or "").strip(),
            )
        )
    return result


def _to_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None
