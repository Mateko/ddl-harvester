"""Microsoft SQL Server / Azure SQL DDL & metadata crawler.

Supports both ``pymssql`` (FreeTDS) and ``pyodbc`` (ODBC Driver 17/18, Windows/Kerberos/Entra auth).
Crawls ``sys.schemas``, ``sys.objects``, ``sys.columns``, ``sys.types``, ``sys.key_constraints``,
``sys.foreign_keys``, ``sys.check_constraints``, ``sys.indexes``, ``sys.extended_properties``
(``MS_Description``), ``sys.sql_modules``, ``sys.sequences``, and ``sys.triggers``.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Final

from ddl_harvester.crawlers.base import (
    CrawlOptions,
    DbConnection,
    SchemaFilter,
    SqlCrawler,
    extract_view_select,
    verifies_certificate,
    wants_tls,
)
from ddl_harvester.domain.models import (
    CHECKS,
    INDEXES,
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
    Trigger,
    UniqueConstraint,
)

_MSSQL_SYSTEM_SCHEMAS: Final = frozenset(
    {
        "sys",
        "information_schema",
        "guest",
        "db_owner",
        "db_accessadmin",
        "db_securityadmin",
        "db_ddladmin",
        "db_backupoperator",
        "db_datareader",
        "db_datawriter",
        "db_denydatareader",
        "db_denydatawriter",
    }
)


class MssqlCrawler(SqlCrawler):
    """Crawls Microsoft SQL Server and Azure SQL catalogs via ``sys.*`` views."""

    engine = EngineKind.MSSQL
    aliases = ("sqlserver", "tsql")
    display_name = "Microsoft SQL Server"
    driver_package = "pymssql"
    driver_extra = "mssql"
    default_port = 1433
    system_schemas = _MSSQL_SYSTEM_SCHEMAS

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._placeholder = "%s"

    def _open_connection(self) -> DbConnection:
        prefer_odbc = str(self.target.options.get("driver", "")).lower() == "pyodbc" or bool(
            self.target.dsn and ";" in self.target.dsn
        )
        if prefer_odbc:
            pyodbc = self._import_driver("pyodbc", extra="mssql-odbc")
            self._placeholder = "?"
            timeout = max(1, round(self.query_timeout_seconds))
            if self.target.dsn:
                conn = pyodbc.connect(self._completed_dsn(self.target.dsn), readonly=True)
                conn.timeout = timeout
                return conn
            odbc_drv = self.target.options.get("odbc_driver", "ODBC Driver 18 for SQL Server")
            parts = [
                f"DRIVER={{{odbc_drv}}}",
                f"SERVER={self.target.host or 'localhost'},{self.target.port or 1433}",
                f"DATABASE={self.target.database or 'master'}",
            ]
            if self.target.auth_mechanism == "TRUSTED":
                parts.append("Trusted_Connection=yes")
            else:
                if self.target.username:
                    parts.append(f"UID={_odbc_value(self.target.username)}")
                if pwd := self.target.password_value():
                    parts.append(f"PWD={_odbc_value(pwd)}")
            parts.extend(self._odbc_encryption())
            conn = pyodbc.connect(";".join(parts), readonly=True)
            conn.timeout = timeout
            return conn

        encryption = {}
        if self.target.ssl_mode:
            if verifies_certificate(self.target.ssl_mode):
                raise ValueError(
                    "pymssql cannot check the certificate of the server; use ODBC for that: "
                    "mssql+pyodbc://... with ddl-harvester[mssql-odbc]"
                )
            encryption = {"encryption": "require" if wants_tls(self.target.ssl_mode) else "off"}
        pymssql = self._import_driver("pymssql", extra="mssql")
        self._placeholder = "%s"
        return pymssql.connect(
            server=self.target.host or "localhost",
            port=self.target.port or 1433,
            database=self.target.database or "master",
            user=self.target.username,
            password=self.target.password_value(),
            timeout=max(1, round(self.query_timeout_seconds)),
            **encryption,
        )

    def _completed_dsn(self, dsn: str) -> str:
        """The ODBC string of the user with what it lacks and the options (``--user``, ``--password-env``) say."""
        keys = {part.partition("=")[0].strip().lower() for part in dsn.split(";")}
        parts = [dsn.rstrip("; ")]
        if self.target.auth_mechanism != "TRUSTED":
            if self.target.username and not keys & {"uid", "user id", "user"}:
                parts.append(f"UID={_odbc_value(self.target.username)}")
            if (pwd := self.target.password_value()) and not keys & {"pwd", "password"}:
                parts.append(f"PWD={_odbc_value(pwd)}")
        if "encrypt" not in keys:
            parts.extend(self._odbc_encryption())
        return ";".join(parts)

    def _odbc_encryption(self) -> list[str]:
        if not self.target.ssl_mode:
            return []
        if not wants_tls(self.target.ssl_mode):
            return ["Encrypt=no"]
        trust = "no" if verifies_certificate(self.target.ssl_mode) else "yes"
        return ["Encrypt=yes", f"TrustServerCertificate={trust}"]

    def fetch_server_version(self) -> str:
        ver = self._scalar("SELECT @@VERSION")
        return str(ver or "Microsoft SQL Server").splitlines()[0].strip()

    def list_schemas(self) -> list[str]:
        rows = self._query("SELECT s.name, USER_NAME(s.principal_id) AS owner FROM sys.schemas s ORDER BY s.name")
        return [str(r[0]) for r in rows if r and r[0]]

    def _bind_sql(self, sql: str) -> str:
        return sql.replace("%s", self._placeholder) if self._placeholder != "%s" else sql

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        type_filter = "o.type IN ('U', 'V')" if options.include_views else "o.type = 'U'"
        obj_sql = (
            "SELECT o.name, RTRIM(o.type) AS obj_type, "
            "CAST(ep.value AS NVARCHAR(4000)) AS comment, "
            "ISNULL(m.definition, '') AS definition "
            "FROM sys.objects o "
            "JOIN sys.schemas s ON s.schema_id = o.schema_id "
            "LEFT JOIN sys.sql_modules m ON m.object_id = o.object_id "
            "LEFT JOIN sys.extended_properties ep "
            "  ON ep.class = 1 AND ep.major_id = o.object_id AND ep.minor_id = 0 AND ep.name = 'MS_Description' "
            "WHERE s.name = %s AND " + type_filter + " AND o.is_ms_shipped = 0 "
            "ORDER BY o.name"
        )
        obj_rows = self._query_dicts(self._bind_sql(obj_sql), (schema_name,))

        col_sql = (
            "SELECT o.name AS table_name, c.name AS column_name, t.name AS type_name, "
            "c.max_length, c.precision, c.scale, c.is_nullable, c.column_id, "
            "c.is_identity, c.is_computed, dc.definition AS default_definition, xc.definition AS computed_definition, "
            "CAST(ep.value AS NVARCHAR(4000)) AS comment "
            "FROM sys.columns c "
            "JOIN sys.objects o ON o.object_id = c.object_id "
            "JOIN sys.schemas s ON s.schema_id = o.schema_id "
            "JOIN sys.types t ON t.user_type_id = c.user_type_id "
            "LEFT JOIN sys.computed_columns xc ON xc.object_id = c.object_id AND xc.column_id = c.column_id "
            "LEFT JOIN sys.default_constraints dc "
            "  ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id "
            "LEFT JOIN sys.extended_properties ep "
            "  ON ep.class = 1 AND ep.major_id = c.object_id AND ep.minor_id = c.column_id "
            "  AND ep.name = 'MS_Description' "
            "WHERE s.name = %s AND " + type_filter + " "
            "ORDER BY o.name, c.column_id"
        )
        col_rows = self._query_dicts(self._bind_sql(col_sql), (schema_name,))

        kc_rows = self._query_dicts(
            self._bind_sql(
                "SELECT o.name AS table_name, kc.name AS constraint_name, RTRIM(kc.type) AS type, "
                "c.name AS column_name "
                "FROM sys.key_constraints kc "
                "JOIN sys.objects o ON o.object_id = kc.parent_object_id "
                "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                "JOIN sys.index_columns ic "
                "  ON ic.object_id = kc.parent_object_id AND ic.index_id = kc.unique_index_id "
                "JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id "
                "WHERE s.name = %s AND ic.key_ordinal > 0 ORDER BY o.name, kc.name, ic.key_ordinal"
            ),
            (schema_name,),
        )
        fk_rows = self._query_dicts(
            self._bind_sql(
                "SELECT po.name AS table_name, fk.name AS fk_name, pc.name AS col_name, "
                "rs.name AS ref_schema, ro.name AS ref_table, rc.name AS ref_col, "
                "fk.delete_referential_action_desc AS delete_action, "
                "fk.update_referential_action_desc AS update_action "
                "FROM sys.foreign_keys fk "
                "JOIN sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id "
                "JOIN sys.objects po ON po.object_id = fk.parent_object_id "
                "JOIN sys.schemas ps ON ps.schema_id = po.schema_id "
                "JOIN sys.columns pc "
                "  ON pc.object_id = fkc.parent_object_id AND pc.column_id = fkc.parent_column_id "
                "JOIN sys.objects ro ON ro.object_id = fk.referenced_object_id "
                "JOIN sys.schemas rs ON rs.schema_id = ro.schema_id "
                "JOIN sys.columns rc "
                "  ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id "
                "WHERE ps.name = %s ORDER BY po.name, fk.name, fkc.constraint_column_id"
            ),
            (schema_name,),
        )
        chk_rows = self._optional_query(
            self._bind_sql(
                "SELECT o.name AS table_name, cc.name, cc.definition "
                "FROM sys.check_constraints cc "
                "JOIN sys.objects o ON o.object_id = cc.parent_object_id "
                "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                "WHERE s.name = %s ORDER BY o.name, cc.name"
            ),
            (schema_name,),
            diagnostics,
            schema=schema_name,
            reads=(CHECKS,),
        )
        idx_rows = (
            self._optional_query(
                self._bind_sql(
                    "SELECT o.name AS table_name, i.name AS index_name, i.is_unique, i.type_desc, "
                    "c.name AS column_name, i.filter_definition "
                    "FROM sys.indexes i "
                    "JOIN sys.objects o ON o.object_id = i.object_id "
                    "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                    "JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id "
                    "JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id "
                    "WHERE s.name = %s AND i.is_primary_key = 0 AND i.is_unique_constraint = 0 AND i.name IS NOT NULL "
                    "AND ic.is_included_column = 0 AND (ic.key_ordinal > 0 OR i.type IN (5, 6)) "
                    "ORDER BY o.name, i.name, ic.key_ordinal"
                ),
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
                self._bind_sql(
                    "SELECT sq.name, t.name AS type_name, sq.precision, "
                    # sql_variant: drivers return bytes, or nothing
                    "CAST(sq.start_value AS NVARCHAR(40)) AS start_value, "
                    "CAST(sq.increment AS NVARCHAR(40)) AS increment, "
                    "CAST(sq.minimum_value AS NVARCHAR(40)) AS minimum_value, "
                    "CAST(sq.maximum_value AS NVARCHAR(40)) AS maximum_value, sq.is_cycling "
                    "FROM sys.sequences sq "
                    "JOIN sys.schemas s ON s.schema_id = sq.schema_id "
                    "JOIN sys.types t ON t.user_type_id = sq.user_type_id "
                    "WHERE s.name = %s ORDER BY sq.name"
                ),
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
                self._bind_sql(
                    "SELECT o.name AS table_name, tr.name AS trigger_name, ISNULL(m.definition, '') AS definition "
                    "FROM sys.triggers tr "
                    "JOIN sys.objects o ON o.object_id = tr.parent_id "
                    "JOIN sys.schemas s ON s.schema_id = o.schema_id "
                    "LEFT JOIN sys.sql_modules m ON m.object_id = tr.object_id "
                    "WHERE s.name = %s ORDER BY o.name, tr.name"
                ),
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

        pks, uniques = _group_mssql_key_constraints(kc_rows)
        fks = _group_mssql_foreign_keys(fk_rows)
        checks: dict[str, list[CheckConstraint]] = defaultdict(list)
        for row in chk_rows:
            checks[str(row["table_name"])].append(
                CheckConstraint(name=str(row["name"]), expression=str(row.get("definition") or ""))
            )
        idxs_by_tbl = _group_mssql_indexes(idx_rows)
        trigs_by_tbl: dict[str, list[Trigger]] = defaultdict(list)
        for row in trig_rows:
            trigs_by_tbl[str(row["table_name"])].append(
                Trigger(name=str(row["trigger_name"]), definition=str(row.get("definition") or "").strip())
            )

        tables: list[TableObject] = []
        for row in obj_rows:
            tname = str(row["name"])
            if not schema_filter.allow_table(tname):
                continue
            is_view = str(row.get("obj_type") or "U").upper() == "V"
            pk_cols = tuple(pks.get(tname, ()))
            uq_list = tuple(uniques.get(tname, ()))
            pk_set = set(pk_cols)
            single_uq = {u.columns[0] for u in uq_list if len(u.columns) == 1}
            columns = tuple(
                Column(
                    name=str(c["column_name"]),
                    data_type=_format_mssql_type(c),
                    ordinal_position=int(c.get("column_id") or 0),
                    nullable=bool(c.get("is_nullable", True)),
                    primary_key=str(c["column_name"]) in pk_set,
                    unique=str(c["column_name"]) in single_uq,
                    default=str(c.get("default_definition") or "").strip(),
                    comment=str(c.get("comment") or "").strip(),
                    is_identity=bool(c.get("is_identity")) and not is_view,
                    is_generated=bool(c.get("is_computed")) and not is_view,
                    generation_expression=str(c.get("computed_definition") or "").strip(),
                )
                for c in cols_by_tbl.get(tname, ())
            )
            raw_def = str(row.get("definition") or "").strip()
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=ObjectKind.VIEW if is_view else ObjectKind.TABLE,
                    columns=columns,
                    primary_key=pk_cols,
                    foreign_keys=tuple(fks.get(tname, ())),
                    unique_constraints=uq_list,
                    check_constraints=tuple(checks.get(tname, ())),
                    indexes=tuple(idxs_by_tbl.get(tname, ())),
                    triggers=tuple(trigs_by_tbl.get(tname, ())),
                    comment=str(row.get("comment") or "").strip(),
                    ddl=raw_def if is_view and raw_def else "",
                    view_sql=extract_view_select(raw_def) if is_view and raw_def else "",
                )
            )

        sequences = tuple(
            Sequence(
                schema=schema_name,
                name=str(s["name"]),
                data_type=_format_mssql_type({**s, "scale": 0}),
                start_value=_to_int(s.get("start_value")),
                increment_by=_to_int(s.get("increment")),
                min_value=_to_int(s.get("minimum_value")),
                max_value=_to_int(s.get("maximum_value")),
                cycle=bool(s.get("is_cycling")),
            )
            for s in seq_rows
        )
        return SchemaObject(name=schema_name, tables=tuple(tables), sequences=sequences)


def _odbc_value(value: str) -> str:
    """A value in braces, where it may hold any character."""
    return "{" + value.replace("}", "}}") + "}"


def _format_mssql_type(row: dict[str, Any]) -> str:
    tname = str(row.get("type_name") or "").lower()
    max_len = int(row.get("max_length") or 0)
    precision = int(row.get("precision") or 0)
    scale = int(row.get("scale") or 0)

    if tname in ("nvarchar", "nchar"):
        return f"{tname}(max)" if max_len == -1 else f"{tname}({max_len // 2})"
    if tname in ("varchar", "char", "varbinary", "binary"):
        return f"{tname}(max)" if max_len == -1 else f"{tname}({max_len})"
    if tname in ("decimal", "numeric"):
        return f"{tname}({precision},{scale})"
    if tname in ("datetime2", "datetimeoffset", "time"):
        return f"{tname}({scale})"
    return tname or "unknown"


def _to_int(value: Any) -> int | None:
    return int(value) if value not in (None, "") else None


def _group_mssql_key_constraints(
    rows: list[dict[str, Any]],
) -> tuple[dict[str, list[str]], dict[str, list[UniqueConstraint]]]:
    pks: dict[str, list[str]] = defaultdict(list)
    uq_raw: dict[tuple[str, str], list[str]] = defaultdict(list)
    for row in rows:
        tname = str(row["table_name"])
        cname = str(row["constraint_name"])
        ctype = str(row["type"]).upper()
        col = str(row["column_name"])
        if ctype == "PK":
            pks[tname].append(col)
        elif ctype == "UQ":
            uq_raw[(tname, cname)].append(col)
    uniques: dict[str, list[UniqueConstraint]] = defaultdict(list)
    for (tname, cname), cols in uq_raw.items():
        uniques[tname].append(UniqueConstraint(name=cname, columns=tuple(cols)))
    return pks, uniques


def _group_mssql_foreign_keys(rows: list[dict[str, Any]]) -> dict[str, list[ForeignKey]]:
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[(str(row["table_name"]), str(row["fk_name"]))].append(row)
    result: dict[str, list[ForeignKey]] = defaultdict(list)
    for (tname, fk_name), items in grouped.items():
        first = items[0]
        del_act = str(first.get("delete_action") or "").replace("_", " ")
        upd_act = str(first.get("update_action") or "").replace("_", " ")
        result[tname].append(
            ForeignKey(
                name=fk_name,
                columns=tuple(str(i["col_name"]) for i in items),
                referenced_schema=str(first.get("ref_schema") or ""),
                referenced_table=str(first.get("ref_table") or ""),
                referenced_columns=tuple(str(i["ref_col"]) for i in items),
                on_delete="" if del_act == "NO ACTION" else del_act,
                on_update="" if upd_act == "NO ACTION" else upd_act,
            )
        )
    return result


def _group_mssql_indexes(rows: list[dict[str, Any]]) -> dict[str, list[Index]]:
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[(str(row["table_name"]), str(row["index_name"]))].append(row)
    result: dict[str, list[Index]] = defaultdict(list)
    for (tname, iname), items in grouped.items():
        first = items[0]
        result[tname].append(
            Index(
                name=iname,
                columns=tuple(str(i["column_name"]) for i in items),
                unique=bool(first.get("is_unique")),
                index_type=str(first.get("type_desc") or ""),
                filter_condition=str(first.get("filter_definition") or ""),
            )
        )
    return result
