"""Base OOP abstractions for database DDL crawlers (Template Method + Strategy + Protocol DI)."""

from __future__ import annotations

import fnmatch
import importlib
import logging
import re
from abc import ABC, abstractmethod
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from types import TracebackType
from typing import Any, Protocol, Self

from ddl_harvester.connections.models import ConnectionTarget
from ddl_harvester.domain.ddl_synthesizer import DdlSynthesizer
from ddl_harvester.domain.models import (
    DatabaseCatalog,
    Diagnostic,
    EngineKind,
    SchemaObject,
    Severity,
    TableObject,
)
from ddl_harvester.domain.redaction import redact_property, redact_sql, safe_error_message
from ddl_harvester.domain.view_lineage import ViewLineageAnalyzer

_log = logging.getLogger(__name__)


class CrawlerError(RuntimeError):
    """Base error raised by database crawlers."""


class MissingDriverError(CrawlerError):
    """Raised when the optional Python driver for a database engine is not installed."""

    def __init__(self, *, engine: EngineKind, driver: str, extra: str) -> None:
        self.engine = engine
        self.driver = driver
        self.extra = extra
        super().__init__(
            f"Database driver {driver!r} is required to crawl {engine.value}. "
            f'Install it with: uv add "ddl-harvester[{extra}]"  (or: pip install "ddl-harvester[{extra}]")'
        )


class CrawlerConnectionError(CrawlerError):
    """Raised when connecting to the target database fails (credentials redacted)."""


class CrawlerQueryError(CrawlerError):
    """Raised when a metadata query fails fatally (credentials redacted)."""


class DbCursor(Protocol):
    """Minimal DB-API 2.0 cursor protocol."""

    @property
    def description(self) -> Any: ...

    def execute(self, operation: str, parameters: Any = ..., /) -> Any: ...

    def fetchall(self) -> Sequence[Sequence[Any]]: ...

    def fetchone(self) -> Sequence[Any] | None: ...

    def close(self) -> Any: ...


class DbConnection(Protocol):
    """Minimal DB-API 2.0 connection protocol."""

    def cursor(self) -> Any: ...

    def close(self) -> Any: ...


type ConnectionFactory = Callable[[ConnectionTarget], DbConnection]
type ProgressCallback = Callable[[str], None]


@dataclass(frozen=True, slots=True)
class CrawlOptions:
    """Configuration controlling what metadata a crawler collects."""

    include_schemas: tuple[str, ...] = ()
    exclude_schemas: tuple[str, ...] = ()
    include_tables: tuple[str, ...] = ()
    exclude_tables: tuple[str, ...] = ()
    include_system_schemas: bool = False
    include_views: bool = True
    include_indexes: bool = True
    include_triggers: bool = True
    include_sequences: bool = True
    fetch_native_ddl: bool = True
    analyze_view_lineage: bool = True
    query_timeout_seconds: float = 30.0
    max_tables: int | None = None


@dataclass(frozen=True, slots=True)
class SchemaFilter:
    """Case-insensitive glob filter for schemas and tables with automatic system-schema exclusion."""

    system_schemas: frozenset[str] = frozenset()
    include_schemas: tuple[str, ...] = ()
    exclude_schemas: tuple[str, ...] = ()
    include_tables: tuple[str, ...] = ()
    exclude_tables: tuple[str, ...] = ()
    include_system_schemas: bool = False

    def allow_schema(self, name: str) -> bool:
        lowered = name.lower()
        if not self.include_system_schemas and self._is_system_schema(lowered):
            return False
        if self.include_schemas and not any(fnmatch.fnmatch(lowered, p.lower()) for p in self.include_schemas):
            return False
        return not any(fnmatch.fnmatch(lowered, p.lower()) for p in self.exclude_schemas)

    def allow_table(self, name: str) -> bool:
        lowered = name.lower()
        if self.include_tables and not any(fnmatch.fnmatch(lowered, p.lower()) for p in self.include_tables):
            return False
        return not any(fnmatch.fnmatch(lowered, p.lower()) for p in self.exclude_tables)

    def _is_system_schema(self, lowered: str) -> bool:
        return any(fnmatch.fnmatch(lowered, pattern.lower()) for pattern in self.system_schemas)


class DatabaseCrawler(ABC):
    """Template-method base class for all database metadata crawlers.

    Subclasses implement engine-specific connection lifecycle and schema introspection;
    filtering, fallback DDL synthesis, view column-level lineage analysis, and resource
    cleanup are handled uniformly here.
    """

    engine: EngineKind = EngineKind.CUSTOM
    aliases: tuple[str, ...] = ()
    display_name: str = ""
    driver_package: str = ""
    driver_extra: str = ""
    default_port: int | None = None
    system_schemas: frozenset[str] = frozenset()
    never_read: frozenset[str] = frozenset()
    """What this crawler does not read although the engine has it, see ``TableObject.unread``."""

    def __init__(self, target: ConnectionTarget) -> None:
        self.target = target
        self.query_timeout_seconds = CrawlOptions().query_timeout_seconds
        self._unread: set[str] = set()
        self._synthesizer = DdlSynthesizer()

    def __enter__(self) -> Self:
        self.connect()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.disconnect()

    def crawl(
        self, options: CrawlOptions | None = None, *, progress: ProgressCallback | None = None
    ) -> DatabaseCatalog:
        """Connect, harvest all allowed schemas/objects, enrich DDL & view lineage, and disconnect safely."""
        opts = options or CrawlOptions()
        schema_filter = SchemaFilter(
            system_schemas=self.system_schemas,
            include_schemas=opts.include_schemas,
            exclude_schemas=opts.exclude_schemas,
            include_tables=opts.include_tables,
            exclude_tables=opts.exclude_tables,
            include_system_schemas=opts.include_system_schemas,
        )
        diagnostics: list[Diagnostic] = []
        schemas: list[SchemaObject] = []
        version = ""
        self.query_timeout_seconds = opts.query_timeout_seconds
        self.connect()
        try:
            version = self._safe_server_version(diagnostics)
            try:
                discovered = self.list_schemas()
            except CrawlerError:
                raise
            except Exception as err:
                raise CrawlerQueryError(
                    f"Could not list the schemas of {self.target}: {safe_error_message(err)}"
                ) from err
            selected = [name for name in discovered if schema_filter.allow_schema(name)]
            remaining_tables = opts.max_tables
            for schema_name in selected:
                if progress is not None:
                    progress(schema_name)
                if remaining_tables is not None and remaining_tables <= 0:
                    schemas.append(SchemaObject(name=schema_name, complete=False))
                    diagnostics.append(
                        Diagnostic(
                            target=schema_name,
                            message=f"Not read: the limit of {opts.max_tables} tables (max_tables) was reached",
                            source=self.engine.value,
                        )
                    )
                    continue
                self._unread = set(self.never_read)
                try:
                    schema_obj = self.crawl_schema(schema_name, opts, schema_filter, diagnostics)
                except Exception as err:  # noqa: BLE001 - isolate per-schema errors
                    _log.warning(
                        "Failed crawling schema %s on %s: %s", schema_name, self.target, safe_error_message(err)
                    )
                    diagnostics.append(
                        Diagnostic(
                            target=schema_name,
                            message=f"Failed to crawl schema: {safe_error_message(err)}",
                            severity=Severity.ERROR,
                            source=self.engine.value,
                        )
                    )
                    schemas.append(SchemaObject(name=schema_name, complete=False))
                    continue
                if remaining_tables is not None:
                    if len(schema_obj.tables) > remaining_tables:
                        schema_obj = replace(schema_obj, tables=schema_obj.tables[:remaining_tables], complete=False)
                        diagnostics.append(
                            Diagnostic(
                                target=schema_name,
                                message=f"Not all tables are listed: the limit is {opts.max_tables} (max_tables)",
                                source=self.engine.value,
                            )
                        )
                    remaining_tables -= len(schema_obj.tables)
                schema_obj = self._finished(schema_obj)
                schemas.append(schema_obj)
        finally:
            self.disconnect()

        endpoint = self.target.safe_endpoint(server_version=version)
        catalog = DatabaseCatalog(endpoint=endpoint, schemas=tuple(schemas), diagnostics=tuple(diagnostics))
        if opts.analyze_view_lineage:
            catalog = ViewLineageAnalyzer(dialect=self.engine.sqlglot_dialect or None).enrich_catalog(catalog)
        return catalog

    @classmethod
    def is_driver_installed(cls) -> bool:
        """Return ``True`` when this crawler's runtime driver can be imported."""
        if not cls.driver_package:
            return True
        try:
            importlib.import_module(cls.driver_package)
        except ImportError:
            return False
        return True

    @abstractmethod
    def connect(self) -> None: ...

    @abstractmethod
    def disconnect(self) -> None: ...

    @abstractmethod
    def fetch_server_version(self) -> str: ...

    @abstractmethod
    def list_schemas(self) -> list[str]: ...

    @abstractmethod
    def crawl_schema(
        self,
        schema_name: str,
        options: CrawlOptions,
        schema_filter: SchemaFilter,
        diagnostics: list[Diagnostic],
    ) -> SchemaObject: ...

    def _safe_server_version(self, diagnostics: list[Diagnostic]) -> str:
        try:
            return " ".join(self.fetch_server_version().split())  # Oracle answers in two lines
        except Exception as err:  # noqa: BLE001
            diagnostics.append(
                Diagnostic(
                    target="server",
                    message=f"Could not read server version: {safe_error_message(err)}",
                    severity=Severity.INFO,
                    source=self.engine.value,
                )
            )
            return ""

    def _finished(self, schema: SchemaObject) -> SchemaObject:
        """The schema with what every engine needs: no secrets, what was not read, and DDL for each table."""
        unread = tuple(sorted(self._unread))
        updated: list[TableObject] = []
        for table in schema.tables:
            clean = replace(
                table,
                ddl=redact_sql(table.ddl),
                view_sql=redact_sql(table.view_sql),
                storage_location=redact_sql(table.storage_location),
                properties=tuple((key, redact_property(key, value)) for key, value in table.properties),
                triggers=tuple(
                    replace(t, definition=redact_sql(t.definition), function_ddl=redact_sql(t.function_ddl))
                    for t in table.triggers
                ),
                unread=unread,
            )
            if not clean.ddl.strip():
                clean = replace(clean, ddl=self._synthesizer.synthesize_table(clean, engine=self.engine))
            updated.append(clean)
        return replace(schema, tables=tuple(updated))


class SqlCrawler(DatabaseCrawler):
    """Reusable DB-API 2.0 base crawler with safe parameterized query execution and DI support."""

    def __init__(self, target: ConnectionTarget, *, connection_factory: ConnectionFactory | None = None) -> None:
        super().__init__(target)
        self._connection_factory = connection_factory
        self._conn: DbConnection | None = None

    def connect(self) -> None:
        if self._conn is not None:
            return
        try:
            if self._connection_factory is not None:
                self._conn = self._connection_factory(self.target)
            else:
                self._conn = self._open_connection()
        except MissingDriverError:
            raise
        except Exception as err:
            raise CrawlerConnectionError(f"Failed to connect to {self.target}: {safe_error_message(err)}") from err

    def disconnect(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                _log.debug("Ignoring error while closing connection to %s", self.target, exc_info=True)
            finally:
                self._conn = None

    @abstractmethod
    def _open_connection(self) -> DbConnection: ...

    def _require_connection(self) -> DbConnection:
        if self._conn is None:
            raise CrawlerConnectionError("Crawler is not connected")
        return self._conn

    def _query(self, sql: str, params: Any = None) -> list[tuple[Any, ...]]:
        conn = self._require_connection()
        cursor = conn.cursor()
        try:
            if params is None:
                cursor.execute(sql)
            else:
                cursor.execute(sql, params)
            return [tuple(row) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def _query_dicts(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        conn = self._require_connection()
        cursor = conn.cursor()
        try:
            if params is None:
                cursor.execute(sql)
            else:
                cursor.execute(sql, params)
            columns = [str(col[0]).lower() for col in (cursor.description or ())]
            return [dict(zip(columns, row, strict=False)) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def _optional_query(
        self, sql: str, params: Any, diagnostics: list[Diagnostic], *, schema: str, reads: tuple[str, ...]
    ) -> list[dict[str, Any]]:
        """The rows of a query a crawl can do without. When it fails the result says that ``reads`` are missing."""
        try:
            return self._query_dicts(sql, params)
        except Exception as err:  # noqa: BLE001
            self._unread.update(reads)
            diagnostics.append(
                Diagnostic(
                    target=schema,
                    message=f"Could not read {', '.join(reads)}: {safe_error_message(err)}",
                    severity=Severity.WARNING,
                    source=self.engine.value,
                )
            )
            return []

    def _scalar(self, sql: str, params: Any = None) -> Any:
        rows = self._query(sql, params)
        return rows[0][0] if rows and rows[0] else None

    def _import_driver(self, module_name: str, *, extra: str | None = None) -> Any:
        try:
            return importlib.import_module(module_name)
        except ImportError as err:
            raise MissingDriverError(
                engine=self.engine,
                driver=module_name,
                extra=extra or self.driver_extra or self.engine.value,
            ) from err


def wants_tls(mode: str | None) -> bool:
    """Whether an SSL mode asks for TLS at all."""
    return bool(mode) and str(mode).lower() not in ("disable", "disabled", "false", "0", "no", "off")


def verifies_certificate(mode: str | None) -> bool:
    """Whether an SSL mode asks to check the certificate of the server."""
    return str(mode or "").lower().replace("_", "-") in ("verify-ca", "verify-full", "verify-identity")


_VIEW_AS_RE = re.compile(r"\bVIEW\b.*?\bAS\b\s+", re.IGNORECASE | re.DOTALL)


def extract_view_select(ddl: str) -> str:
    """Extract the ``SELECT`` / ``WITH`` query body from a ``CREATE [MATERIALIZED] VIEW ... AS <query>`` statement."""
    match = _VIEW_AS_RE.search(ddl)
    if match is None:
        return ddl.strip().rstrip(";")
    return ddl[match.end() :].strip().rstrip(";")
