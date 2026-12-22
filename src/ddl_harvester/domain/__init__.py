"""Pure, framework-free domain layer for ddl-harvester."""

from __future__ import annotations

from ddl_harvester.domain.ddl_synthesizer import DdlSynthesizer
from ddl_harvester.domain.models import (
    CatalogDiff,
    CatalogStats,
    CheckConstraint,
    Column,
    ColumnDrift,
    ConstraintKind,
    DatabaseCatalog,
    DatabaseEndpoint,
    Diagnostic,
    EngineKind,
    ForeignKey,
    Index,
    ObjectKind,
    PartitionInfo,
    SchemaObject,
    Sequence,
    Severity,
    TableDrift,
    TableObject,
    TransformationType,
    Trigger,
    UniqueConstraint,
    ViewColumnFlow,
    ViewLineage,
)
from ddl_harvester.domain.redaction import redact, safe_error_message
from ddl_harvester.domain.view_lineage import ViewLineageAnalyzer

__all__ = [
    "CatalogDiff",
    "CatalogStats",
    "CheckConstraint",
    "Column",
    "ColumnDrift",
    "ConstraintKind",
    "DatabaseCatalog",
    "DatabaseEndpoint",
    "DdlSynthesizer",
    "Diagnostic",
    "EngineKind",
    "ForeignKey",
    "Index",
    "ObjectKind",
    "PartitionInfo",
    "SchemaObject",
    "Sequence",
    "Severity",
    "TableDrift",
    "TableObject",
    "TransformationType",
    "Trigger",
    "UniqueConstraint",
    "ViewColumnFlow",
    "ViewLineage",
    "ViewLineageAnalyzer",
    "redact",
    "safe_error_message",
]
