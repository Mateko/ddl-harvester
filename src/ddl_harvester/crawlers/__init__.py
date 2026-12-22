"""Database crawler adapters and plugin registry."""

from __future__ import annotations

from ddl_harvester.crawlers.base import (
    ConnectionFactory,
    CrawlerConnectionError,
    CrawlerError,
    CrawlerQueryError,
    CrawlOptions,
    DatabaseCrawler,
    DbConnection,
    DbCursor,
    MissingDriverError,
    ProgressCallback,
    SchemaFilter,
    SqlCrawler,
)
from ddl_harvester.crawlers.bigquery import BigQueryCrawler
from ddl_harvester.crawlers.clickhouse import ClickHouseCrawler
from ddl_harvester.crawlers.duckdb import DuckDbCrawler
from ddl_harvester.crawlers.hive import HiveCrawler, parse_hive_describe_formatted
from ddl_harvester.crawlers.mssql import MssqlCrawler
from ddl_harvester.crawlers.mysql import MysqlCrawler
from ddl_harvester.crawlers.oracle import OracleCrawler
from ddl_harvester.crawlers.postgres import PostgresCrawler
from ddl_harvester.crawlers.registry import PLUGIN_GROUP, available_crawlers, get_crawler
from ddl_harvester.crawlers.snowflake import SnowflakeCrawler
from ddl_harvester.crawlers.sqlite import SqliteCrawler

__all__ = [
    "PLUGIN_GROUP",
    "BigQueryCrawler",
    "ClickHouseCrawler",
    "ConnectionFactory",
    "CrawlOptions",
    "CrawlerConnectionError",
    "CrawlerError",
    "CrawlerQueryError",
    "DatabaseCrawler",
    "DbConnection",
    "DbCursor",
    "DuckDbCrawler",
    "HiveCrawler",
    "MissingDriverError",
    "MssqlCrawler",
    "MysqlCrawler",
    "OracleCrawler",
    "PostgresCrawler",
    "ProgressCallback",
    "SchemaFilter",
    "SnowflakeCrawler",
    "SqlCrawler",
    "SqliteCrawler",
    "available_crawlers",
    "get_crawler",
    "parse_hive_describe_formatted",
]
