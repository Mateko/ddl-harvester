"""Google BigQuery DDL & metadata crawler using ``google-cloud-bigquery``."""

from __future__ import annotations

import importlib
import re
from collections.abc import Callable
from typing import Any, Final

from sqlglot.dialects.bigquery import BigQuery

from ddl_harvester.connections.models import ConnectionTarget
from ddl_harvester.crawlers.base import (
    CrawlerConnectionError,
    CrawlOptions,
    DatabaseCrawler,
    MissingDriverError,
    SchemaFilter,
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

_BQ_SQL_TYPES: Final = {"RECORD": "STRUCT", "FLOAT": "FLOAT64"}
"""Names of the API that SQL does not know."""
_PLAIN_NAME: Final = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class BigQueryCrawler(DatabaseCrawler):
    """Crawls Google BigQuery datasets, tables, views, materialized views, and external tables."""

    engine = EngineKind.BIGQUERY
    aliases = ("bq",)
    display_name = "Google BigQuery"
    driver_package = "google.cloud.bigquery"
    driver_extra = "bigquery"

    def __init__(
        self, target: ConnectionTarget, *, client_factory: Callable[[ConnectionTarget], Any] | None = None
    ) -> None:
        super().__init__(target)
        self._client_factory = client_factory
        self._client: Any = None

    def connect(self) -> None:
        if self._client is not None:
            return
        if self._client_factory is not None:
            self._client = self._client_factory(self.target)
            return
        try:
            bigquery = importlib.import_module("google.cloud.bigquery")
        except ImportError as err:
            raise MissingDriverError(engine=self.engine, driver="google-cloud-bigquery", extra="bigquery") from err
        try:
            self._client = bigquery.Client(project=self.target.host or None)
        except Exception as err:
            raise CrawlerConnectionError(f"Failed to initialize BigQuery client: {safe_error_message(err)}") from err

    def disconnect(self) -> None:
        if self._client is not None:
            close = getattr(self._client, "close", None)
            if callable(close):
                close()
            self._client = None

    def fetch_server_version(self) -> str:
        return "Google BigQuery"

    def list_schemas(self) -> list[str]:
        if self.target.database:
            return [self.target.database]
        return sorted(str(ds.dataset_id) for ds in self._client.list_datasets())

    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject:
        tables: list[TableObject] = []
        complete = True
        for item in self._client.list_tables(schema_name):
            tname = str(item.table_id)
            if not schema_filter.allow_table(tname):
                continue
            try:
                full = self._client.get_table(item.reference)
            except Exception as err:  # noqa: BLE001
                diagnostics.append(
                    Diagnostic(
                        target=f"{schema_name}.{tname}",
                        message=f"Could not inspect BigQuery table: {safe_error_message(err)}",
                        severity=Severity.WARNING,
                        source="bigquery",
                    )
                )
                complete = False
                continue

            ttype = str(getattr(full, "table_type", "TABLE")).upper()
            kind = _bq_kind(ttype)
            if kind.is_view and not options.include_views:
                continue

            part_col = _bq_partition_column(full)
            partitioning = PartitionInfo(strategy="TIME", columns=(part_col,)) if part_col else None
            columns = tuple(
                Column(
                    name=str(f.name),
                    data_type=_format_bq_type(f),
                    ordinal_position=idx,
                    nullable=str(getattr(f, "mode", "NULLABLE")).upper() != "REQUIRED",
                    comment=str(getattr(f, "description", "") or ""),
                    is_partition_key=bool(part_col and str(f.name) == part_col),
                )
                for idx, f in enumerate(getattr(full, "schema", ()) or (), start=1)
            )
            view_sql = str(getattr(full, "view_query", "") or getattr(full, "mview_query", "") or "").strip()
            ext_cfg = getattr(full, "external_data_configuration", None)
            uris = getattr(ext_cfg, "source_uris", None) if ext_cfg else None
            storage_loc = str(uris[0]) if uris else ""
            storage_fmt = str(getattr(ext_cfg, "source_format", "") or "") if ext_cfg else ""
            tables.append(
                TableObject(
                    schema=schema_name,
                    name=tname,
                    kind=kind,
                    columns=columns,
                    partitioning=partitioning,
                    comment=str(getattr(full, "description", "") or ""),
                    view_sql=view_sql,
                    storage_location=storage_loc,
                    storage_format=storage_fmt,
                    row_count_estimate=getattr(full, "num_rows", None),
                )
            )
        return SchemaObject(name=schema_name, tables=tuple(tables), complete=complete)


def _bq_kind(table_type: str) -> ObjectKind:
    if table_type == "MATERIALIZED_VIEW":
        return ObjectKind.MATERIALIZED_VIEW
    if table_type == "VIEW":
        return ObjectKind.VIEW
    if table_type == "EXTERNAL":
        return ObjectKind.EXTERNAL_TABLE
    return ObjectKind.TABLE


def _bq_partition_column(table: Any) -> str:
    tp = getattr(table, "time_partitioning", None)
    if tp is not None and getattr(tp, "field", None):
        return str(tp.field)
    rp = getattr(table, "range_partitioning", None)
    if rp is not None and getattr(rp, "field", None):
        return str(rp.field)
    return ""


def _format_bq_type(field: Any) -> str:
    """The type as SQL has it, with the fields of a record: ``ARRAY<STRUCT<sku STRING, qty INT64>>``."""
    ftype = str(getattr(field, "field_type", "STRING")).upper()
    ftype = _BQ_SQL_TYPES.get(ftype, ftype)
    if ftype == "STRUCT" and (inner := getattr(field, "fields", None)):
        ftype = f"STRUCT<{', '.join(_format_bq_field(f) for f in inner)}>"
    mode = str(getattr(field, "mode", "NULLABLE")).upper()
    return f"ARRAY<{ftype}>" if mode == "REPEATED" else ftype


def _format_bq_field(field: Any) -> str:
    name = str(field.name)
    if not _PLAIN_NAME.fullmatch(name) or name.lower() in BigQuery.Generator.RESERVED_KEYWORDS:
        name = quote_identifier(name, EngineKind.BIGQUERY)
    required = str(getattr(field, "mode", "NULLABLE")).upper() == "REQUIRED"
    return f"{name} {_format_bq_type(field)}" + (" NOT NULL" if required else "")
