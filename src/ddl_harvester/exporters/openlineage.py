"""OpenLineage 2.0.2 export (``ddl.ndjson``) and HTTP emitter.

A crawl observes a database, it does not run anything, so nothing here pretends to be a run: every table and view is a
``DatasetEvent`` with what the catalog says of it, every view a ``JobEvent`` with the lineage of its query. Datasets
are named as ``NAMING.md`` says. Facets are the standard ones; keys, references, nullability and defaults, which the
standard has no facet for, are in the custom facet ``ddl_constraints`` (``spec/facets``), which consumers may ignore.
"""

from __future__ import annotations

import http.client
import json
import urllib.request
from collections import defaultdict
from collections.abc import Sequence
from typing import Any, Final

from ddl_harvester import HOMEPAGE, __version__
from ddl_harvester.domain.models import (
    CONSTRAINTS,
    DATASET_LEVEL,
    DatabaseCatalog,
    DatabaseEndpoint,
    ObjectKind,
    TableObject,
    ViewLineage,
)
from ddl_harvester.exporters.base import ExportContext, Exporter

PRODUCER: Final = f"{HOMEPAGE}/ddl-harvester/{__version__}"
_SPEC: Final = "https://openlineage.io/spec"
_EVENT: Final = f"{_SPEC}/2-0-2/OpenLineage.json#/$defs"
DATASET_EVENT_SCHEMA: Final = f"{_EVENT}/DatasetEvent"
JOB_EVENT_SCHEMA: Final = f"{_EVENT}/JobEvent"
CONSTRAINTS_FACET: Final = "ddl_constraints"
_CONSTRAINTS_SCHEMA: Final = (
    "https://raw.githubusercontent.com/Mateko/ddl-harvester/v0.1.0/spec/facets/DdlConstraintsDatasetFacet.json"
    "#/$defs/DdlConstraintsDatasetFacet"
)
_FACETS: Final[dict[str, str]] = {
    "schema": "1-2-0/SchemaDatasetFacet",
    "columnLineage": "1-2-0/ColumnLineageDatasetFacet",
    "documentation": "1-1-0/DocumentationDatasetFacet",
    "datasetType": "1-0-1/DatasetTypeDatasetFacet",
    "ownership": "1-0-1/OwnershipDatasetFacet",
    "jobType": "2-0-4/JobTypeJobFacet",
    "sql": "1-1-0/SQLJobFacet",
}
"""By key: the version and name of the standard facets used."""
_DATASET_TYPES: Final[dict[ObjectKind, tuple[str, str]]] = {
    ObjectKind.TABLE: ("TABLE", ""),
    ObjectKind.PARTITIONED_TABLE: ("TABLE", "PARTITIONED"),
    ObjectKind.EXTERNAL_TABLE: ("TABLE", "EXTERNAL"),
    ObjectKind.FOREIGN_TABLE: ("TABLE", "FOREIGN"),
    ObjectKind.TEMP_TABLE: ("TABLE", "TEMPORARY"),
    ObjectKind.VIEW: ("VIEW", ""),
    ObjectKind.MATERIALIZED_VIEW: ("VIEW", "MATERIALIZED"),
    ObjectKind.SYNONYM: ("SYNONYM", ""),
    ObjectKind.DB_LINK: ("DB_LINK", ""),
}


class OpenLineageExporter(Exporter):
    name = "openlineage"
    extension = "ndjson"
    description = "OpenLineage events (tables, views, keys, view column lineage), one JSON object per line"
    imports_into_entitix = True

    def render(self, catalog: DatabaseCatalog, context: ExportContext) -> str:
        return "".join(json.dumps(ev, ensure_ascii=False) + "\n" for ev in self.events(catalog, context))

    def events(self, catalog: DatabaseCatalog, context: ExportContext) -> list[dict[str, Any]]:
        """A ``DatasetEvent`` per table and view, then a ``JobEvent`` per view whose query was understood."""
        endpoint = catalog.endpoint
        base = {"eventTime": context.generated_at, "producer": PRODUCER}
        events: list[dict[str, Any]] = [
            {
                **base,
                "schemaURL": DATASET_EVENT_SCHEMA,
                "dataset": _dataset(endpoint, obj.schema, obj.name, _table_facets(endpoint, obj)),
            }
            for obj in catalog.all_tables()
        ]
        views = {t.qualified_name.lower(): t for t in catalog.all_tables()}
        for lineage in catalog.view_lineages:
            view = views.get(lineage.view_qualified_name.lower())
            job_facets = {
                "jobType": _facet("jobType", processingType="BATCH", integration="DDL_HARVESTER", jobType="VIEW"),
            }
            if view is not None and view.view_sql:
                dialect = endpoint.engine.sqlglot_dialect
                job_facets["sql"] = _facet("sql", query=view.view_sql, **({"dialect": dialect} if dialect else {}))
            facets = _schema_facet(view) if view is not None else {}
            facets |= _column_lineage_facet(endpoint, lineage)
            events.append(
                {
                    **base,
                    "schemaURL": JOB_EVENT_SCHEMA,
                    "job": {
                        "namespace": context.project or endpoint.namespace,
                        "name": lineage.view_qualified_name,
                        "facets": job_facets,
                    },
                    "inputs": [
                        *(_dataset(endpoint, schema, table) for schema, table in lineage.source_tables),
                        *(_dataset(endpoint, s, table, database=db) for db, s, table in lineage.external_tables),
                    ],
                    "outputs": [_dataset(endpoint, lineage.view_schema, lineage.view_name, facets)],
                }
            )
        return events


def _facet(key: str, **values: Any) -> dict[str, Any]:
    version, _, name = _FACETS[key].partition("/")
    return {"_producer": PRODUCER, "_schemaURL": f"{_SPEC}/facets/{version}/{name}.json#/$defs/{name}", **values}


def _dataset(
    endpoint: DatabaseEndpoint,
    schema: str,
    table: str,
    facets: dict[str, Any] | None = None,
    *,
    database: str = "",
) -> dict[str, Any]:
    name = endpoint.dataset_name(schema, table, database=database)
    return {"namespace": endpoint.namespace, "name": name, "facets": facets or {}}


def _table_facets(endpoint: DatabaseEndpoint, table: TableObject) -> dict[str, Any]:
    dataset_type, sub_type = _DATASET_TYPES.get(table.kind, ("TABLE", ""))
    facets = _schema_facet(table)
    facets["datasetType"] = _facet(
        "datasetType", datasetType=dataset_type, **({"subType": sub_type} if sub_type else {})
    )
    if table.comment:
        facets["documentation"] = _facet("documentation", description=table.comment)
    if table.owner:
        facets["ownership"] = _facet("ownership", owners=[{"name": table.owner, "type": "DATABASE_OWNER"}])
    facets[CONSTRAINTS_FACET] = _constraints_facet(endpoint, table)
    return facets


def _schema_facet(table: TableObject) -> dict[str, Any]:
    fields = []
    for position, col in enumerate(table.columns, start=1):
        entry: dict[str, Any] = {"name": col.name, "ordinal_position": position}
        if col.data_type:
            entry["type"] = col.data_type
        if col.comment:
            entry["description"] = col.comment
        fields.append(entry)
    return {"schema": _facet("schema", fields=fields)} if fields else {}


def _constraints_facet(endpoint: DatabaseEndpoint, table: TableObject) -> dict[str, Any]:
    fields = []
    for col in table.columns:
        entry: dict[str, Any] = {"name": col.name, "nullable": col.nullable}
        if col.default:
            entry["default"] = col.default
        if col.is_identity:
            entry["identity"] = True
        if col.is_generated:
            entry["generated"] = True
        fields.append(entry)
    # A consumer takes what is missing from a complete table as gone, so what was not read must not look complete.
    complete = bool(table.columns) and not CONSTRAINTS.intersection(table.unread)
    facet: dict[str, Any] = {"_producer": PRODUCER, "_schemaURL": _CONSTRAINTS_SCHEMA, "complete": complete}
    primary_key = list(table.primary_key) or [c.name for c in table.columns if c.primary_key]
    if primary_key:
        facet["primaryKey"] = primary_key
    unique = [{"name": u.name, "fields": list(u.columns)} for u in table.unique_constraints]
    covered = {tuple(u.columns) for u in table.unique_constraints}
    unique += [{"fields": [c.name]} for c in table.columns if c.unique and (c.name,) not in covered]
    if unique:
        facet["unique"] = unique
    if table.foreign_keys:
        facet["foreignKeys"] = [
            {
                "name": fk.name,
                "fields": list(fk.columns),
                "references": {
                    "namespace": endpoint.namespace,
                    "name": endpoint.dataset_name(fk.referenced_schema or table.schema, fk.referenced_table),
                    "fields": list(fk.referenced_columns),
                },
                **({"onDelete": fk.on_delete} if fk.on_delete else {}),
                **({"onUpdate": fk.on_update} if fk.on_update else {}),
            }
            for fk in table.foreign_keys
        ]
    if table.check_constraints:
        facet["checks"] = [{"name": c.name, "expression": c.expression} for c in table.check_constraints]
    if fields:
        facet["fields"] = fields
    return facet


def _column_lineage_facet(endpoint: DatabaseEndpoint, vl: ViewLineage) -> dict[str, Any]:
    fields: dict[str, dict[tuple[str, str], list[dict[str, Any]]]] = defaultdict(dict)
    for cf in vl.column_flows:
        source_name = endpoint.dataset_name(
            cf.source_schema or vl.view_schema, cf.source_table, database=cf.source_database
        )
        source = (source_name, cf.source_column)
        transformation = {
            "type": cf.transformation.lineage_type,
            "subtype": cf.transformation.value,
            "description": "",
            "masking": False,
        }
        items = fields[cf.target_column].setdefault(source, [])
        if transformation not in items:
            items.append(transformation)
    if not fields:
        return {}
    dataset_level = fields.pop(DATASET_LEVEL, {})

    def inputs(found: dict[tuple[str, str], list[dict[str, Any]]]) -> list[dict[str, Any]]:
        return [
            {"namespace": endpoint.namespace, "name": name, "field": column, "transformations": transformations}
            for (name, column), transformations in found.items()
        ]

    facet = _facet("columnLineage", fields={name: {"inputFields": inputs(found)} for name, found in fields.items()})
    if dataset_level:
        facet["dataset"] = inputs(dataset_level)
    return {"columnLineage": facet}


class OpenLineageTransportError(RuntimeError):
    """Raised when an OpenLineage HTTP backend rejects or fails to accept events."""


def emit_events(
    events: Sequence[dict[str, Any]],
    url: str,
    *,
    api_key: str | None = None,
    timeout: float = 10.0,
    batch: bool = False,
) -> int:
    """POST OpenLineage events to an HTTP endpoint (e.g. Marquez ``/api/v1/lineage``).

    With ``batch`` all events go in one request, as a JSON array, to ``.../lineage/batch``: a consumer that has the
    endpoint sees the whole crawl at once.
    """
    base = url.rstrip("/").removesuffix("/batch")
    endpoint = base if base.endswith("/lineage") else base + "/api/v1/lineage"
    if batch:
        endpoint += "/batch"
        timeout = max(timeout, 120.0)
    if not endpoint.startswith(("http://", "https://")):
        raise OpenLineageTransportError(f"Unsupported URL scheme: {endpoint}")
    headers = {"Content-Type": "application/json", "User-Agent": f"ddl-harvester/{__version__} (+{HOMEPAGE})"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    sent = 0
    payloads: list[Any] = [list(events)] if batch else list(events)
    for payload in payloads:
        request = urllib.request.Request(  # noqa: S310 - scheme allowlisted above
            endpoint,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310
                if response.status >= 300:
                    raise OpenLineageTransportError(f"{endpoint} answered HTTP {response.status}")
        except (OSError, http.client.HTTPException) as err:  # URLError, a reset connection, no answer in time
            raise OpenLineageTransportError(f"Cannot send event to {endpoint}: {err}") from err
        sent += len(events) if batch else 1
    return sent
