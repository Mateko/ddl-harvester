"""Crawler registry with built-in adapters and entry-point plugin discovery."""

from __future__ import annotations

import logging
from importlib.metadata import entry_points

from ddl_harvester.connections.models import ConnectionTarget
from ddl_harvester.crawlers.base import CrawlerError, DatabaseCrawler
from ddl_harvester.crawlers.bigquery import BigQueryCrawler
from ddl_harvester.crawlers.clickhouse import ClickHouseCrawler
from ddl_harvester.crawlers.duckdb import DuckDbCrawler
from ddl_harvester.crawlers.hive import HiveCrawler
from ddl_harvester.crawlers.mssql import MssqlCrawler
from ddl_harvester.crawlers.mysql import MysqlCrawler
from ddl_harvester.crawlers.oracle import OracleCrawler
from ddl_harvester.crawlers.postgres import PostgresCrawler
from ddl_harvester.crawlers.snowflake import SnowflakeCrawler
from ddl_harvester.crawlers.sqlite import SqliteCrawler
from ddl_harvester.domain.models import EngineKind

PLUGIN_GROUP = "ddl_harvester.crawlers"
_log = logging.getLogger(__name__)

_BUILTIN_CRAWLERS: tuple[type[DatabaseCrawler], ...] = (
    OracleCrawler,
    PostgresCrawler,
    MssqlCrawler,
    HiveCrawler,
    MysqlCrawler,
    SqliteCrawler,
    SnowflakeCrawler,
    BigQueryCrawler,
    DuckDbCrawler,
    ClickHouseCrawler,
)


def available_crawlers() -> dict[EngineKind, type[DatabaseCrawler]]:
    """Return every built-in and entry-point-registered crawler keyed by :class:`EngineKind`."""
    crawlers: dict[EngineKind, type[DatabaseCrawler]] = {cls.engine: cls for cls in _BUILTIN_CRAWLERS}
    # MariaDB shares MysqlCrawler cleanly.
    crawlers[EngineKind.MARIADB] = MysqlCrawler

    for entry in entry_points(group=PLUGIN_GROUP):
        try:
            loaded = entry.load()
        except Exception:  # noqa: BLE001 - a broken third-party plugin must not break crawling
            _log.warning("Failed to load crawler plugin %s", entry.name, exc_info=True)
            continue
        if isinstance(loaded, type) and issubclass(loaded, DatabaseCrawler):
            crawlers[loaded.engine] = loaded
    return crawlers


def get_crawler(target: ConnectionTarget) -> DatabaseCrawler:
    """Instantiate the appropriate :class:`DatabaseCrawler` for ``target``."""
    crawlers = available_crawlers()
    crawler_cls = crawlers.get(target.engine)
    if crawler_cls is None:
        supported = ", ".join(sorted(e.value for e in crawlers))
        raise CrawlerError(f"No crawler registered for engine {target.engine.value!r}. Supported: {supported}")
    return crawler_cls(target)
