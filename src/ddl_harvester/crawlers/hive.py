"""Apache Hive / Spark Thrift Server / Cloudera Impala DDL & metadata crawler.

Uses ``impyla`` (``impala.dbapi``), with Kerberos (``GSSAPI``), LDAP, ``PLAIN``, ``NOSASL``, SSL, and HTTP transport.
Parses ``DESCRIBE FORMATTED`` (columns, partition keys, table type MANAGED/EXTERNAL/VIRTUAL_VIEW,
storage location ``hdfs://``/``s3a://``, SerDe/InputFormat storage format inference, table properties)
and verbatim ``SHOW CREATE TABLE``.
"""

from __future__ import annotations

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
from ddl_harvester.domain.ddl_synthesizer import quote_identifier
from ddl_harvester.domain.models import (
    Column,
    Diagnostic,
    EngineKind,
    ObjectKind,
    PartitionInfo,
    SchemaObject,
    Severity,
    TableObject,
)
from ddl_harvester.domain.redaction import safe_error_message

_HIVE_SYSTEM_SCHEMAS: Final = frozenset({"information_schema", "sys"})

_FORMAT_HINTS: Final[tuple[tuple[str, str], ...]] = (
    ("iceberg", "ICEBERG"),
    ("delta", "DELTA"),
    ("hudi", "HUDI"),
    ("parquet", "PARQUET"),
    ("orc", "ORC"),
    ("avro", "AVRO"),
    ("json", "JSON"),
    ("opencsv", "CSV"),
    ("lazySimpleSerDe".lower(), "TEXTFILE"),
    ("textinputformat", "TEXTFILE"),
    ("sequencefile", "SEQUENCEFILE"),
)


class HiveCrawler(SqlCrawler):
    """Crawls Apache Hive / HiveServer2 / Spark Thrift / Impala catalogs."""

    engine = EngineKind.HIVE
    aliases = ("hiveserver2", "impala")
    display_name = "Apache Hive"
    driver_package = "impala"
    driver_extra = "hive"
    default_port = 10000
    system_schemas = _HIVE_SYSTEM_SCHEMAS

    def _open_connection(self) -> DbConnection:
        auth = (self.target.auth_mechanism or ("PLAIN" if self.target.password_value() else "NOSASL")).upper()
        if auth == "KERBEROS":
            auth = "GSSAPI"
        kwargs: dict[str, Any] = {
            "host": self.target.host or "localhost",
            "port": self.target.port or 10000,
            "database": self.target.database or "default",
            "auth_mechanism": auth,
            "timeout": max(1, round(self.query_timeout_seconds)),
        }
        if self.target.username:
            kwargs["user"] = self.target.username
        if pwd := self.target.password_value():
            kwargs["password"] = pwd
        if auth == "GSSAPI":  # the default of the driver is "impala"
            kwargs["kerberos_service_name"] = str(self.target.options.get("kerberos_service_name") or "hive")
        is_http = str(self.target.options.get("driver", "")).lower() == "http" or bool(
            self.target.options.get("use_http_transport")
        )
        if is_http:
            kwargs["use_http_transport"] = True
            if http_path := self.target.options.get("http_path"):
                kwargs["http_path"] = str(http_path)
        if wants_tls(self.target.ssl_mode):
            kwargs["use_ssl"] = True
            if ca_cert := self.target.options.get("ca_cert"):
                kwargs["ca_cert"] = str(ca_cert)
            elif verifies_certificate(self.target.ssl_mode):
                raise ValueError(f"--ssl-mode {self.target.ssl_mode} needs the CA certificate: add ?ca_cert=<file>")

        impyla = self._import_driver("impala.dbapi", extra="hive")
        return impyla.connect(**kwargs)

    def fetch_server_version(self) -> str:
        try:
            ver = self._scalar("SELECT version()")
            return f"Apache Hive {ver}" if ver else "Apache Hive"
        except Exception:  # noqa: BLE001
            return "Apache Hive"

    def list_schemas(self) -> list[str]:
        rows = self._query("SHOW DATABASES")
        return [str(r[0]).strip() for r in rows if r and r[0]]

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        db_q = quote_identifier(schema_name, EngineKind.HIVE)
        table_rows = self._query(f"SHOW TABLES IN {db_q}")
        names: list[str] = []
        for row in table_rows:
            # Hive returns (tab_name,), Spark Thrift returns (namespace, tableName, isTemporary)
            tname = str(row[1] if len(row) >= 2 and str(row[0]).lower() == schema_name.lower() else row[0]).strip()
            if tname and tname not in names:
                names.append(tname)

        tables: list[TableObject] = []
        complete = True
        for tname in sorted(names):
            if not schema_filter.allow_table(tname):
                continue
            tbl_q = f"{db_q}.{quote_identifier(tname, EngineKind.HIVE)}"
            try:
                desc_rows = self._query(f"DESCRIBE FORMATTED {tbl_q}")
            except Exception as err:  # noqa: BLE001
                diagnostics.append(
                    Diagnostic(
                        target=f"{schema_name}.{tname}",
                        message=f"DESCRIBE FORMATTED failed: {safe_error_message(err)}",
                        severity=Severity.WARNING,
                        source="hive",
                    )
                )
                complete = False
                continue

            parsed = parse_hive_describe_formatted(desc_rows)
            if parsed["kind"].is_view and not options.include_views:
                continue

            ddl = ""
            if options.fetch_native_ddl:
                try:
                    ddl_rows = self._query(f"SHOW CREATE TABLE {tbl_q}")
                    ddl = "\n".join(str(r[0]) for r in ddl_rows if r and r[0] is not None).strip()
                except Exception as err:  # noqa: BLE001
                    diagnostics.append(
                        Diagnostic(
                            target=f"{schema_name}.{tname}",
                            message=f"SHOW CREATE TABLE unavailable: {safe_error_message(err)}",
                            severity=Severity.INFO,
                            source="hive",
                        )
                    )

            view_sql = parsed["view_sql"] or (extract_view_select(ddl) if parsed["kind"].is_view and ddl else "")
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=parsed["kind"],
                    columns=parsed["columns"],
                    partitioning=parsed["partitioning"],
                    comment=parsed["comment"],
                    ddl=ddl,
                    view_sql=view_sql,
                    storage_location=parsed["location"],
                    storage_format=parsed["storage_format"],
                    owner=parsed["owner"],
                    properties=parsed["properties"],
                )
            )
        return SchemaObject(name=schema_name, tables=tuple(tables), complete=complete)


def parse_hive_describe_formatted(rows: list[tuple[Any, ...]]) -> dict[str, Any]:
    """Parse Hive / Spark / Impala ``DESCRIBE FORMATTED`` output into structured table metadata."""
    section = "columns"
    columns: list[Column] = []
    part_cols: list[str] = []
    ordinal = 0
    owner = ""
    location = ""
    table_type = ""
    comment = ""
    view_sql = ""
    serde_hints: list[str] = []
    properties: dict[str, str] = {}
    in_tbl_props = False

    for raw in rows:
        c0 = str(raw[0] or "").strip() if len(raw) > 0 else ""
        c1 = str(raw[1] or "").strip() if len(raw) > 1 else ""
        c2 = str(raw[2] or "").strip() if len(raw) > 2 else ""

        if not c0 and not c1 and not c2:
            in_tbl_props = False
            continue
        if c0.startswith("#"):
            header = c0.lower()
            in_tbl_props = False
            if "partition information" in header:
                section = "partitions"
            elif "detailed table information" in header:
                section = "details"
            elif "storage information" in header:
                section = "storage"
            elif "view information" in header:
                section = "view"
            continue

        if section == "columns":
            if c0 and c1:
                ordinal += 1
                columns.append(Column(name=c0, data_type=c1, ordinal_position=ordinal, comment=c2))
        elif section == "partitions":
            if c0 and c1:
                ordinal += 1
                part_cols.append(c0)
                columns.append(
                    Column(name=c0, data_type=c1, ordinal_position=ordinal, comment=c2, is_partition_key=True)
                )
        elif section == "details":
            key = c0.rstrip(":").lower()
            if key == "owner":
                owner = c1
                in_tbl_props = False
            elif key == "location":
                location = c1
                in_tbl_props = False
            elif key == "table type":
                table_type = c1.upper()
                in_tbl_props = False
            elif key == "table parameters":
                in_tbl_props = True
            elif in_tbl_props and c1:
                properties[c1] = c2
                if c1.lower() == "comment" and not comment:
                    comment = c2
        elif section == "storage":
            key = c0.rstrip(":").lower()
            if key in ("serde library", "inputformat", "outputformat") and c1:
                serde_hints.append(c1)
            elif key == "location" and c1 and not location:
                location = c1
        elif section == "view":
            key = c0.rstrip(":").lower()
            if key in ("view original text", "view expanded text") and c1 and not view_sql:
                view_sql = c1

    kind = ObjectKind.TABLE
    if "VIEW" in table_type:
        kind = ObjectKind.MATERIALIZED_VIEW if "MATERIALIZED" in table_type else ObjectKind.VIEW
    elif "EXTERNAL" in table_type:
        kind = ObjectKind.EXTERNAL_TABLE
    elif part_cols:
        kind = ObjectKind.PARTITIONED_TABLE

    storage_format = _infer_hive_format(serde_hints, properties)
    partitioning = PartitionInfo(strategy="HIVE_PARTITION", columns=tuple(part_cols)) if part_cols else None
    return {
        "kind": kind,
        "columns": tuple(columns),
        "partitioning": partitioning,
        "owner": owner,
        "location": location,
        "comment": comment,
        "view_sql": view_sql,
        "storage_format": storage_format,
        "properties": tuple(sorted(properties.items())),
    }


def _infer_hive_format(hints: list[str], properties: dict[str, str]) -> str:
    combined = " ".join([*hints, properties.get("table_type", ""), properties.get("provider", "")]).lower()
    for needle, label in _FORMAT_HINTS:
        if needle in combined:
            return label
    return ""
