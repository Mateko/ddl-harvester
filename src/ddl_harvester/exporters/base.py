"""Exporter Strategy port, export context, and shared inventory helpers."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Final

from ddl_harvester import __version__
from ddl_harvester.domain.models import DatabaseCatalog, ObjectKind, TableObject

#: Colour-blind friendly categorical palette (Tableau 10) keyed by database object kind.
OBJECT_KIND_COLORS: Final[dict[ObjectKind, str]] = {
    ObjectKind.TABLE: "#4C78A8",
    ObjectKind.PARTITIONED_TABLE: "#2E5E8C",
    ObjectKind.EXTERNAL_TABLE: "#76B7B2",
    ObjectKind.FOREIGN_TABLE: "#59A14F",
    ObjectKind.VIEW: "#F28E2B",
    ObjectKind.MATERIALIZED_VIEW: "#E15759",
    ObjectKind.TEMP_TABLE: "#BAB0AC",
    ObjectKind.SYNONYM: "#B07AA1",
    ObjectKind.DB_LINK: "#9C755F",
}


@dataclass(frozen=True, slots=True)
class ExportContext:
    """Shared context supplied to every exporter."""

    project: str = ""
    generated_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat(timespec="seconds"))
    version: str = __version__
    max_nodes: int = 400
    prefer_native_ddl: bool = True
    target_dialect: str | None = None


class Exporter(ABC):
    """Strategy: renders a :class:`DatabaseCatalog` into one output format."""

    name: str = ""
    extension: str = ""
    description: str = ""
    imports_into_entitix: bool = False
    """``True`` when Entitix directly imports this output format."""

    @abstractmethod
    def render(self, catalog: DatabaseCatalog, context: ExportContext) -> str: ...


@dataclass(frozen=True, slots=True)
class InventoryRow:
    """Per-table/view summary shared by tabular, Markdown, and HTML exporters."""

    table: TableObject
    column_count: int
    fk_count: int
    index_count: int
    upstream: int
    downstream: int


def inventory(catalog: DatabaseCatalog) -> list[InventoryRow]:
    """Compute a sorted per-object inventory with upstream/downstream dependency degrees."""
    dep_graph = catalog.dependency_graph()
    rows = [
        InventoryRow(
            table=obj,
            column_count=len(obj.columns),
            fk_count=len(obj.foreign_keys),
            index_count=len(obj.indexes),
            upstream=dep_graph.in_degree(obj.qualified_name) if obj.qualified_name in dep_graph else 0,
            downstream=dep_graph.out_degree(obj.qualified_name) if obj.qualified_name in dep_graph else 0,
        )
        for obj in catalog.all_tables()
    ]
    return sorted(rows, key=lambda r: (r.table.schema.lower(), r.table.kind.value, r.table.name.lower()))
