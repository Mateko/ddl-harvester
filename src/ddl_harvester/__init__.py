"""ddl-harvester: automated database DDL & metadata crawler, by Entitix.

Crawls Oracle (including TNS), PostgreSQL, SQL Server, Apache Hive, MySQL/MariaDB,
SQLite, Snowflake, BigQuery, DuckDB, and ClickHouse into a unified catalog and exports
to JSON, OpenLineage, interactive HTML, Mermaid, Graphviz DOT,
CSV (``information_schema`` compatible), Markdown, and SQL DDL.

Quick start::

    from ddl_harvester import harvest

    result = harvest("sqlite:///app.db")
    for table in result.catalog.all_tables():
        print(table.qualified_name, len(table.columns))
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

__version__ = "0.1.0"
HOMEPAGE = "https://entitix.tech"
"""Entitix homepage referenced by OpenLineage producers, reports, and HTTP user agents."""

if TYPE_CHECKING:
    from ddl_harvester.config import BatchConfig, HarvestConfig
    from ddl_harvester.pipeline.harvester import Harvester, HarvestResult


def harvest(target: str, config: HarvestConfig | None = None, **overrides: Any) -> HarvestResult:
    """Crawl ``target`` (URI, TNS alias/descriptor, ODBC, libpq, or DB file) and return a :class:`HarvestResult`."""
    from ddl_harvester.pipeline.harvester import harvest as _harvest  # noqa: PLC0415

    return _harvest(target, config, **overrides)


def __getattr__(name: str) -> Any:
    if name == "Harvester":
        from ddl_harvester.pipeline.harvester import Harvester  # noqa: PLC0415

        return Harvester
    if name == "HarvestResult":
        from ddl_harvester.pipeline.harvester import HarvestResult  # noqa: PLC0415

        return HarvestResult
    if name == "HarvestConfig":
        from ddl_harvester.config import HarvestConfig  # noqa: PLC0415

        return HarvestConfig
    if name == "BatchConfig":
        from ddl_harvester.config import BatchConfig  # noqa: PLC0415

        return BatchConfig
    raise AttributeError(name)


__all__ = [
    "HOMEPAGE",
    "BatchConfig",
    "HarvestConfig",
    "HarvestResult",
    "Harvester",
    "__version__",
    "harvest",
]
