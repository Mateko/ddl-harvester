"""Output format exporters (Strategy pattern) and entry-point plugin registry."""

from __future__ import annotations

import logging
from importlib.metadata import entry_points

from ddl_harvester.exporters.base import OBJECT_KIND_COLORS, ExportContext, Exporter, InventoryRow, inventory
from ddl_harvester.exporters.formats import (
    CsvExporter,
    DotExporter,
    JsonExporter,
    MarkdownExporter,
    MermaidExporter,
    SqlExporter,
)
from ddl_harvester.exporters.html import HtmlExporter
from ddl_harvester.exporters.openlineage import OpenLineageExporter, OpenLineageTransportError, emit_events

PLUGIN_GROUP = "ddl_harvester.exporters"
_log = logging.getLogger(__name__)


def available_exporters() -> dict[str, type[Exporter]]:
    """Return all built-in and plugin-registered exporters keyed by format name."""
    exporters: dict[str, type[Exporter]] = {
        cls.name: cls
        for cls in (
            JsonExporter,
            OpenLineageExporter,
            HtmlExporter,
            MermaidExporter,
            DotExporter,
            CsvExporter,
            MarkdownExporter,
            SqlExporter,
        )
    }
    for entry in entry_points(group=PLUGIN_GROUP):
        try:
            loaded = entry.load()
        except Exception:  # noqa: BLE001 - a broken exporter plugin must not break exporting
            _log.warning("Failed to load exporter plugin %s", entry.name, exc_info=True)
            continue
        if isinstance(loaded, type) and issubclass(loaded, Exporter):
            exporters[loaded.name or entry.name] = loaded
    return exporters


def get_exporter(name: str) -> Exporter:
    """Instantiate an exporter by format name."""
    exporters = available_exporters()
    try:
        return exporters[name]()
    except KeyError:
        raise ValueError(f"Unknown format {name!r}; choose from {', '.join(sorted(exporters))}") from None


__all__ = [
    "OBJECT_KIND_COLORS",
    "PLUGIN_GROUP",
    "CsvExporter",
    "DotExporter",
    "ExportContext",
    "Exporter",
    "HtmlExporter",
    "InventoryRow",
    "JsonExporter",
    "MarkdownExporter",
    "MermaidExporter",
    "OpenLineageExporter",
    "OpenLineageTransportError",
    "SqlExporter",
    "available_exporters",
    "emit_events",
    "get_exporter",
    "inventory",
]
