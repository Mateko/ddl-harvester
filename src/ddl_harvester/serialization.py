"""Lossless JSON serialization and deserialization for :class:`DatabaseCatalog`."""

from __future__ import annotations

from dataclasses import asdict
from typing import Any, Final

from ddl_harvester import __version__
from ddl_harvester.domain.models import (
    CheckConstraint,
    Column,
    DatabaseCatalog,
    DatabaseEndpoint,
    Diagnostic,
    EngineKind,
    EnumType,
    ForeignKey,
    Index,
    ObjectKind,
    PartitionInfo,
    SchemaObject,
    Sequence,
    Severity,
    TableObject,
    TransformationType,
    Trigger,
    UniqueConstraint,
    ViewColumnFlow,
    ViewLineage,
)

SCHEMA_VERSION: Final = "1.0"


def catalog_to_dict(catalog: DatabaseCatalog, *, metadata: dict[str, Any] | None = None) -> dict[str, Any]:
    """Serialize ``catalog`` into a plain JSON-compatible dictionary."""
    stats = catalog.stats()
    return {
        "schema_version": SCHEMA_VERSION,
        "generator": f"ddl-harvester/{__version__}",
        "metadata": metadata or {},
        "endpoint": {
            "engine": catalog.endpoint.engine.value,
            "namespace": catalog.endpoint.namespace,
            "host": catalog.endpoint.host,
            "port": catalog.endpoint.port,
            "database": catalog.endpoint.database,
            "service_name": catalog.endpoint.service_name,
            "server_version": catalog.endpoint.server_version,
        },
        "stats": asdict(stats),
        "schemas": [_schema_to_dict(schema) for schema in catalog.schemas],
        "view_lineages": [_view_lineage_to_dict(vl) for vl in catalog.view_lineages],
        "diagnostics": [
            {
                "target": d.target,
                "message": d.message,
                "severity": d.severity.value,
                "source": d.source,
            }
            for d in catalog.diagnostics
        ],
    }


def catalog_from_dict(data: dict[str, Any]) -> DatabaseCatalog:
    """Reconstruct a :class:`DatabaseCatalog` from a serialized dictionary."""
    ep = data["endpoint"]
    endpoint = DatabaseEndpoint(
        engine=EngineKind(ep["engine"]),
        host=ep.get("host"),
        port=ep.get("port"),
        database=str(ep.get("database") or ""),
        service_name=str(ep.get("service_name") or ""),
        server_version=str(ep.get("server_version") or ""),
    )
    schemas = tuple(_schema_from_dict(item) for item in data.get("schemas", []))
    view_lineages = tuple(_view_lineage_from_dict(item) for item in data.get("view_lineages", []))
    diagnostics = tuple(
        Diagnostic(
            target=str(item.get("target", "")),
            message=str(item.get("message", "")),
            severity=Severity(item.get("severity", "warning")),
            source=str(item.get("source", "")),
        )
        for item in data.get("diagnostics", [])
    )
    return DatabaseCatalog(
        endpoint=endpoint,
        schemas=schemas,
        view_lineages=view_lineages,
        diagnostics=diagnostics,
    )


def _schema_to_dict(schema: SchemaObject) -> dict[str, Any]:
    return {
        "name": schema.name,
        "owner": schema.owner,
        "comment": schema.comment,
        "complete": schema.complete,
        "tables": [_table_to_dict(t) for t in schema.tables],
        "sequences": [asdict(seq) for seq in schema.sequences],
        "enums": [{**asdict(enum), "values": list(enum.values)} for enum in schema.enums],
    }


def _schema_from_dict(data: dict[str, Any]) -> SchemaObject:
    return SchemaObject(
        name=str(data["name"]),
        owner=str(data.get("owner") or ""),
        comment=str(data.get("comment") or ""),
        complete=bool(data.get("complete", True)),
        tables=tuple(_table_from_dict(t) for t in data.get("tables", [])),
        sequences=tuple(
            Sequence(
                schema=str(s.get("schema", data["name"])),
                name=str(s["name"]),
                data_type=str(s.get("data_type") or ""),
                start_value=s.get("start_value"),
                increment_by=s.get("increment_by"),
                min_value=s.get("min_value"),
                max_value=s.get("max_value"),
                cycle=bool(s.get("cycle", False)),
            )
            for s in data.get("sequences", [])
        ),
        enums=tuple(
            EnumType(
                schema=str(e.get("schema", data["name"])),
                name=str(e["name"]),
                values=tuple(str(v) for v in e.get("values", ())),
                comment=str(e.get("comment") or ""),
            )
            for e in data.get("enums", [])
        ),
    )


def _table_to_dict(table: TableObject) -> dict[str, Any]:
    return {
        "schema": table.schema,
        "name": table.name,
        "qualified_name": table.qualified_name,
        "kind": table.kind.value,
        "columns": [asdict(col) for col in table.columns],
        "primary_key": list(table.primary_key),
        "foreign_keys": [
            {
                "name": fk.name,
                "columns": list(fk.columns),
                "referenced_schema": fk.referenced_schema,
                "referenced_table": fk.referenced_table,
                "referenced_columns": list(fk.referenced_columns),
                "on_delete": fk.on_delete,
                "on_update": fk.on_update,
            }
            for fk in table.foreign_keys
        ],
        "unique_constraints": [{"name": u.name, "columns": list(u.columns)} for u in table.unique_constraints],
        "check_constraints": [{"name": c.name, "expression": c.expression} for c in table.check_constraints],
        "indexes": [
            {
                "name": idx.name,
                "columns": list(idx.columns),
                "unique": idx.unique,
                "index_type": idx.index_type,
                "filter_condition": idx.filter_condition,
                "has_expressions": idx.has_expressions,
                "definition": idx.definition,
            }
            for idx in table.indexes
        ],
        "triggers": [
            {
                "name": tr.name,
                "timing": tr.timing,
                "events": list(tr.events),
                "definition": tr.definition,
                "function_ddl": tr.function_ddl,
                "enabled": tr.enabled,
            }
            for tr in table.triggers
        ],
        "partitioning": (
            {
                "strategy": table.partitioning.strategy,
                "columns": list(table.partitioning.columns),
                "partition_count": table.partitioning.partition_count,
                "expression": table.partitioning.expression,
            }
            if table.partitioning is not None
            else None
        ),
        "comment": table.comment,
        "ddl": table.ddl,
        "view_sql": table.view_sql,
        "storage_location": table.storage_location,
        "storage_format": table.storage_format,
        "row_count_estimate": table.row_count_estimate,
        "owner": table.owner,
        "properties": dict(table.properties),
        "unread": list(table.unread),
    }


def _table_from_dict(data: dict[str, Any]) -> TableObject:
    part_raw = data.get("partitioning")
    partitioning = (
        PartitionInfo(
            strategy=str(part_raw["strategy"]),
            columns=tuple(part_raw.get("columns", ())),
            partition_count=int(part_raw.get("partition_count", 0)),
            expression=str(part_raw.get("expression") or ""),
        )
        if isinstance(part_raw, dict)
        else None
    )
    props_raw = data.get("properties") or {}
    properties = tuple(sorted((str(k), str(v)) for k, v in props_raw.items()))
    return TableObject(
        schema=str(data.get("schema") or ""),
        name=str(data["name"]),
        kind=ObjectKind(data.get("kind", "table")),
        columns=tuple(
            Column(
                name=str(c["name"]),
                data_type=str(c.get("data_type") or ""),
                ordinal_position=int(c.get("ordinal_position", 0)),
                nullable=bool(c.get("nullable", True)),
                primary_key=bool(c.get("primary_key", False)),
                unique=bool(c.get("unique", False)),
                default=str(c.get("default") or ""),
                comment=str(c.get("comment") or ""),
                is_partition_key=bool(c.get("is_partition_key", False)),
                is_identity=bool(c.get("is_identity", False)),
                is_generated=bool(c.get("is_generated", False)),
                character_maximum_length=c.get("character_maximum_length"),
                numeric_precision=c.get("numeric_precision"),
                numeric_scale=c.get("numeric_scale"),
                generation_expression=str(c.get("generation_expression") or ""),
            )
            for c in data.get("columns", [])
        ),
        primary_key=tuple(data.get("primary_key", ())),
        foreign_keys=tuple(
            ForeignKey(
                name=str(fk.get("name") or ""),
                columns=tuple(fk.get("columns", ())),
                referenced_schema=str(fk.get("referenced_schema") or ""),
                referenced_table=str(fk["referenced_table"]),
                referenced_columns=tuple(fk.get("referenced_columns", ())),
                on_delete=str(fk.get("on_delete") or ""),
                on_update=str(fk.get("on_update") or ""),
            )
            for fk in data.get("foreign_keys", [])
        ),
        unique_constraints=tuple(
            UniqueConstraint(name=str(u.get("name") or ""), columns=tuple(u.get("columns", ())))
            for u in data.get("unique_constraints", [])
        ),
        check_constraints=tuple(
            CheckConstraint(name=str(c.get("name") or ""), expression=str(c["expression"]))
            for c in data.get("check_constraints", [])
        ),
        indexes=tuple(
            Index(
                name=str(i.get("name") or ""),
                columns=tuple(i.get("columns", ())),
                unique=bool(i.get("unique", False)),
                index_type=str(i.get("index_type") or ""),
                filter_condition=str(i.get("filter_condition") or ""),
                has_expressions=bool(i.get("has_expressions", False)),
                definition=str(i.get("definition") or ""),
            )
            for i in data.get("indexes", [])
        ),
        triggers=tuple(
            Trigger(
                name=str(tr.get("name") or ""),
                timing=str(tr.get("timing") or ""),
                events=tuple(tr.get("events", ())),
                definition=str(tr.get("definition") or ""),
                function_ddl=str(tr.get("function_ddl") or ""),
                enabled=bool(tr.get("enabled", True)),
            )
            for tr in data.get("triggers", [])
        ),
        partitioning=partitioning,
        comment=str(data.get("comment") or ""),
        ddl=str(data.get("ddl") or ""),
        view_sql=str(data.get("view_sql") or ""),
        storage_location=str(data.get("storage_location") or ""),
        storage_format=str(data.get("storage_format") or ""),
        row_count_estimate=data.get("row_count_estimate"),
        owner=str(data.get("owner") or ""),
        properties=properties,
        unread=tuple(data.get("unread", ())),
    )


def _view_lineage_to_dict(vl: ViewLineage) -> dict[str, Any]:
    return {
        "view_schema": vl.view_schema,
        "view_name": vl.view_name,
        "source_tables": [{"schema": s, "table": t} for s, t in vl.source_tables],
        "external_tables": [{"database": d, "schema": s, "table": t} for d, s, t in vl.external_tables],
        "column_flows": [
            {
                "source_database": cf.source_database,
                "source_schema": cf.source_schema,
                "source_table": cf.source_table,
                "source_column": cf.source_column,
                "target_column": None if cf.is_dataset_level else cf.target_column,
                "type": cf.transformation.lineage_type,
                "transformation": cf.transformation.value,
            }
            for cf in vl.column_flows
        ],
    }


def _view_lineage_from_dict(data: dict[str, Any]) -> ViewLineage:
    return ViewLineage(
        view_schema=str(data.get("view_schema") or ""),
        view_name=str(data["view_name"]),
        source_tables=tuple((str(s.get("schema") or ""), str(s["table"])) for s in data.get("source_tables", [])),
        external_tables=tuple(
            (str(s["database"]), str(s.get("schema") or ""), str(s["table"])) for s in data.get("external_tables", [])
        ),
        column_flows=tuple(
            ViewColumnFlow(
                source_schema=str(cf.get("source_schema") or ""),
                source_database=str(cf.get("source_database") or ""),
                source_table=str(cf["source_table"]),
                source_column=str(cf["source_column"]),
                target_column=str(cf.get("target_column") or ""),
                transformation=TransformationType(cf.get("transformation", "IDENTITY")),
            )
            for cf in data.get("column_flows", [])
        ),
    )
