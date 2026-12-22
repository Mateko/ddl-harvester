"""Automated connection target auto-detection and resolution.

Accepts any of:
* Standard database URIs (``oracle://``, ``postgresql://``, ``mssql://``, ``hive://``,
  ``mysql://``, ``mariadb://``, ``sqlite:///``, ``duckdb:///``, ``snowflake://``,
  ``bigquery://``, ``clickhouse://``)
* Oracle inline TNS descriptors ``(DESCRIPTION=...)``
* Oracle TNS aliases (auto-resolved from ``tnsnames.ora`` via ``TNS_ADMIN`` / ``ORACLE_HOME``)
* Oracle Easy Connect strings (``[user/pass@]host[:port]/service_name``)
* ODBC connection strings (``Driver={...};Server=...;Database=...``)
* PostgreSQL libpq strings & ``pg_service.conf`` (``service=analytics_prod``, ``host=... dbname=...``)
* Local SQLite / DuckDB file paths (``./warehouse.sqlite``, ``/data/analytics.duckdb``)
"""

from __future__ import annotations

import os
import re
import shlex
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any, Final
from urllib.parse import parse_qs, unquote, urlsplit

from pydantic import SecretStr

from ddl_harvester.connections.models import ConnectionTarget
from ddl_harvester.connections.mycnf import discover_my_cnf_file, parse_my_cnf
from ddl_harvester.connections.pgservice import discover_pg_service_file, parse_pg_service
from ddl_harvester.connections.tns import (
    TnsEntry,
    TnsNamesParser,
    TnsParseError,
    discover_tns_admin,
    discover_tnsnames_file,
    parse_tns_descriptor,
)
from ddl_harvester.domain.models import EngineKind

_SCHEME_MAP: Final[dict[str, EngineKind]] = {
    "oracle": EngineKind.ORACLE,
    "ora": EngineKind.ORACLE,
    "tns": EngineKind.ORACLE,
    "postgres": EngineKind.POSTGRESQL,
    "postgresql": EngineKind.POSTGRESQL,
    "pg": EngineKind.POSTGRESQL,
    "mssql": EngineKind.MSSQL,
    "sqlserver": EngineKind.MSSQL,
    "tsql": EngineKind.MSSQL,
    "hive": EngineKind.HIVE,
    "hiveserver2": EngineKind.HIVE,
    "impala": EngineKind.HIVE,
    "mysql": EngineKind.MYSQL,
    "mariadb": EngineKind.MARIADB,
    "sqlite": EngineKind.SQLITE,
    "sqlite3": EngineKind.SQLITE,
    "snowflake": EngineKind.SNOWFLAKE,
    "bigquery": EngineKind.BIGQUERY,
    "bq": EngineKind.BIGQUERY,
    "duckdb": EngineKind.DUCKDB,
    "clickhouse": EngineKind.CLICKHOUSE,
    "databricks": EngineKind.DATABRICKS,
}

_DEFAULT_PORTS: Final[dict[EngineKind, int]] = {
    EngineKind.ORACLE: 1521,
    EngineKind.POSTGRESQL: 5432,
    EngineKind.MSSQL: 1433,
    EngineKind.HIVE: 10000,
    EngineKind.MYSQL: 3306,
    EngineKind.MARIADB: 3306,
    EngineKind.CLICKHOUSE: 8123,
}

_EZCONNECT_RE: Final = re.compile(
    r"^(?:(?P<user>[A-Za-z0-9_$.#]+)(?:/(?P<password>\S+))?@)?"
    r"(?P<host>[A-Za-z0-9_.\-]+)(?::(?P<port>\d+))?/(?P<service>[A-Za-z0-9_.\-$]+)$"
)
_TNS_LOGIN_RE: Final = re.compile(r"^(?P<user>[A-Za-z0-9_$.#]+)(?:/(?P<password>\S+))?@(?P<alias>[A-Za-z0-9_.\-$]+)$")
_PLAIN_TARGET_RE: Final = re.compile(r"[\w.\-]+")
_ODBC_HINT_RE: Final = re.compile(r"(?i)\b(?:driver|server|data\s+source|trusted_connection)\s*=")
_LIBPQ_HINT_RE: Final = re.compile(r"(?i)(?:^|\s)(?:host|dbname|service|pgservice)\s*=")
_BAD_URI: Final = (
    "The URI cannot be read. Percent-encode special characters in the user name and password "
    "(%40 for @, %2F for /, %3A for :, %23 for #, %3F for ?), or pass the password with --password-env."
)
_SQLITE_SUFFIXES: Final = frozenset({".db", ".sqlite", ".sqlite3"})
_DUCKDB_SUFFIXES: Final = frozenset({".duckdb", ".ddb"})


class ConnectionResolutionError(ValueError):
    """Raised when a connection target cannot be parsed or its database engine cannot be inferred."""


class ConnectionResolver:
    """Resolves URIs, Oracle TNS names/descriptors, ODBC, and libpq targets into :class:`ConnectionTarget`."""

    def __init__(self, tns_parser: TnsNamesParser | None = None) -> None:
        self._tns_parser = tns_parser or TnsNamesParser()

    def resolve(
        self,
        target: str,
        *,
        engine: str | EngineKind | None = None,
        username: str | None = None,
        password: str | None = None,
        password_env: str | None = None,
        tns_admin: Path | None = None,
        auth_mechanism: str | None = None,
        ssl_mode: str | None = None,
        options: Mapping[str, Any] | None = None,
    ) -> ConnectionTarget:
        """Auto-detect and normalize ``target`` with optional explicit overrides."""
        raw = target.strip()
        if not raw:
            raise ConnectionResolutionError("Connection target cannot be empty")

        explicit_engine = _coerce_engine(engine) if engine is not None else None
        resolved_password = password
        if resolved_password is None and password_env:
            resolved_password = os.environ.get(password_env)
            if resolved_password is None:
                raise ConnectionResolutionError(f"Environment variable {password_env!r} (password_env) is not set")

        base = self._detect_and_parse(raw, explicit_engine=explicit_engine, tns_admin=tns_admin, options=options or {})

        merged_options = {**base.options, **(dict(options) if options else {})}
        final_user = username if username is not None else base.username
        final_pwd = SecretStr(resolved_password) if resolved_password is not None else base.password
        final_auth = auth_mechanism if auth_mechanism is not None else base.auth_mechanism
        final_ssl = ssl_mode if ssl_mode is not None else base.ssl_mode
        final_tns_admin = tns_admin if tns_admin is not None else base.tns_admin

        return ConnectionTarget(
            engine=explicit_engine or base.engine,
            host=base.host,
            port=base.port,
            database=base.database,
            service_name=base.service_name,
            sid=base.sid,
            username=final_user,
            password=final_pwd,
            dsn=base.dsn,
            tns_alias=base.tns_alias,
            tns_admin=final_tns_admin,
            auth_mechanism=final_auth,
            ssl_mode=final_ssl,
            options=merged_options,
        )

    def _detect_and_parse(
        self,
        raw: str,
        *,
        explicit_engine: EngineKind | None,
        tns_admin: Path | None,
        options: Mapping[str, Any],
    ) -> ConnectionTarget:
        # 1. Standard URI (scheme://...)
        if "://" in raw:
            return self._parse_uri(raw, tns_admin=tns_admin)

        # 2. Inline Oracle TNS descriptor: (DESCRIPTION=...)
        if raw.startswith("(") and "DESCRIPTION" in raw.upper():
            return self._parse_inline_tns(raw)

        # 3. ODBC connection string (semicolon-delimited key=value with Driver=/Server=)
        if ";" in raw and _ODBC_HINT_RE.search(raw):
            return self._parse_odbc(raw, explicit_engine=explicit_engine)

        # 4. PostgreSQL libpq key=value or service=<name>
        if _LIBPQ_HINT_RE.search(raw):
            return self._parse_libpq(raw)

        # 5. Local SQLite / DuckDB file path or :memory:
        if raw == ":memory:":
            return ConnectionTarget(engine=explicit_engine or EngineKind.SQLITE, database=":memory:")
        path_obj = Path(raw)
        if path_obj.suffix.lower() in _SQLITE_SUFFIXES:
            return ConnectionTarget(engine=explicit_engine or EngineKind.SQLITE, database=raw)
        if path_obj.suffix.lower() in _DUCKDB_SUFFIXES:
            return ConnectionTarget(engine=explicit_engine or EngineKind.DUCKDB, database=raw)

        # 6. Oracle Easy Connect ([user/pwd@]host[:port]/service)
        ez_match = _EZCONNECT_RE.match(raw)
        if ez_match and (explicit_engine in (None, EngineKind.ORACLE)):
            return self._parse_ezconnect(ez_match)

        # 7. Oracle login with a TNS alias: user/password@ALIAS
        login = _TNS_LOGIN_RE.match(raw)
        if login and (explicit_engine is EngineKind.ORACLE or (explicit_engine is None and login.group("password"))):
            alias = login.group("alias")
            entry, admin = self._lookup_tns_alias(alias, tns_admin=tns_admin)
            if entry is None and explicit_engine is None:
                raise ConnectionResolutionError(
                    f"Oracle TNS alias {alias!r} is in no tnsnames.ora found. Set TNS_ADMIN or pass --tns-admin."
                )
            base = (
                _tns_entry_to_target(entry, tns_admin=admin)
                if entry is not None
                else ConnectionTarget(
                    engine=EngineKind.ORACLE, dsn=alias, tns_alias=alias, tns_admin=discover_tns_admin(tns_admin)
                )
            )
            return replace(base, username=login.group("user"), password=_unquoted_secret(login.group("password")))

        # 8. Oracle TNS alias lookup in discovered tnsnames.ora
        tns_entry, found_admin = self._lookup_tns_alias(raw, tns_admin=tns_admin)
        if tns_entry is not None:
            return _tns_entry_to_target(tns_entry, tns_admin=found_admin)

        # 9. MySQL option group when engine explicitly mysql/mariadb
        if explicit_engine in (EngineKind.MYSQL, EngineKind.MARIADB):
            cnf_path = discover_my_cnf_file(Path(options["defaults_file"]) if "defaults_file" in options else None)
            if cnf_path is not None:
                return self._from_my_cnf(cnf_path, group=raw, engine=explicit_engine)

        # 10. Explicit Oracle engine with unresolved alias (pass through to driver config_dir)
        if explicit_engine is EngineKind.ORACLE:
            return ConnectionTarget(
                engine=EngineKind.ORACLE,
                dsn=raw,
                tns_alias=raw,
                tns_admin=discover_tns_admin(tns_admin),
            )

        # Anything but a plain name may hold a password.
        shown = f" {raw!r}" if _PLAIN_TARGET_RE.fullmatch(raw) else ""
        raise ConnectionResolutionError(
            f"Could not determine the database engine of the target{shown}. "
            "Pass a URI (e.g. postgresql://..., oracle://..., mssql://..., hive://...), "
            "an inline TNS descriptor, a TNS alias present in tnsnames.ora, an ODBC string, "
            "or specify --engine explicitly."
        )

    def _parse_uri(self, raw: str, *, tns_admin: Path | None) -> ConnectionTarget:
        try:
            parts = urlsplit(raw)
        except ValueError:
            raise ConnectionResolutionError(_BAD_URI) from None
        scheme_full = parts.scheme.lower()
        base_scheme, _, driver_hint = scheme_full.partition("+")
        engine = _SCHEME_MAP.get(base_scheme)
        if engine is None:
            raise ConnectionResolutionError(f"Unsupported database URI scheme {parts.scheme!r}")

        query = {k: v[-1] for k, v in parse_qs(parts.query, keep_blank_values=True).items()}
        if driver_hint:
            query.setdefault("driver", driver_hint)

        username = unquote(parts.username) if parts.username is not None else None
        password = SecretStr(unquote(parts.password)) if parts.password is not None else None
        auth_mechanism = query.pop("auth", None) or query.pop("auth_mechanism", None)
        ssl_mode = query.pop("sslmode", None) or query.pop("ssl_mode", None)

        # tns://ALIAS or oracle://user:pass@ALIAS (no path & alias in tnsnames.ora)
        if base_scheme == "tns":
            alias = (parts.hostname or parts.path.lstrip("/")).strip()
            entry, admin = self._lookup_tns_alias(alias, tns_admin=tns_admin)
            if entry is not None:
                base = _tns_entry_to_target(entry, tns_admin=admin)
                return ConnectionTarget(
                    engine=EngineKind.ORACLE,
                    host=base.host,
                    port=base.port,
                    service_name=base.service_name,
                    sid=base.sid,
                    username=username,
                    password=password,
                    dsn=base.dsn,
                    tns_alias=alias,
                    tns_admin=admin,
                    ssl_mode=ssl_mode or base.ssl_mode,
                    options=query,
                )
            return ConnectionTarget(
                engine=EngineKind.ORACLE,
                username=username,
                password=password,
                dsn=alias,
                tns_alias=alias,
                tns_admin=discover_tns_admin(tns_admin),
                ssl_mode=ssl_mode,
                options=query,
            )

        if engine in (EngineKind.SQLITE, EngineKind.DUCKDB):
            # sqlite:///abs/path -> parts.path == '/abs/path'; sqlite:///:memory: -> '/:memory:'
            db_path = unquote(parts.path)
            if db_path == "/:memory:":
                db_path = ":memory:"
            elif parts.netloc and parts.netloc != "":
                db_path = f"{parts.netloc}{db_path}"
            return ConnectionTarget(engine=engine, database=db_path, options=query)

        host = parts.hostname
        try:
            port = parts.port
        except ValueError:  # its message quotes the "port", which can be the start of a password
            raise ConnectionResolutionError(_BAD_URI) from None
        rest = f"{parts.path}#{parts.fragment}" if parts.path or parts.fragment else parts.query
        if parts.username is None and "@" in rest:  # user:12/34@host reads as host "user", port 12
            raise ConnectionResolutionError(_BAD_URI)
        if port is None:
            port = _DEFAULT_PORTS.get(engine)

        database = unquote(parts.path.lstrip("/"))
        service_name = ""
        sid = ""
        if engine is EngineKind.ORACLE:
            service_name = query.pop("service_name", "") or database
            sid = query.pop("sid", "")
            database = ""

        return ConnectionTarget(
            engine=engine,
            host=host,
            port=port,
            database=database,
            service_name=service_name,
            sid=sid,
            username=username,
            password=password,
            auth_mechanism=auth_mechanism,
            ssl_mode=ssl_mode,
            options=query,
        )

    def _parse_inline_tns(self, raw: str) -> ConnectionTarget:
        try:
            entry = parse_tns_descriptor(raw, alias="INLINE")
        except TnsParseError as err:
            raise ConnectionResolutionError(f"Invalid Oracle TNS descriptor: {err}") from err
        return _tns_entry_to_target(entry, tns_admin=None)

    def _parse_ezconnect(self, match: re.Match[str]) -> ConnectionTarget:
        host = match.group("host")
        port = int(match.group("port")) if match.group("port") else 1521
        service = match.group("service")
        user = match.group("user")
        pwd = match.group("password")
        return ConnectionTarget(
            engine=EngineKind.ORACLE,
            host=host,
            port=port,
            service_name=service,
            username=user,
            password=_unquoted_secret(pwd),
            dsn=f"{host}:{port}/{service}",
        )

    def _parse_odbc(self, raw: str, *, explicit_engine: EngineKind | None) -> ConnectionTarget:
        kv: dict[str, str] = {}
        for part in raw.split(";"):
            if "=" not in part:
                continue
            k, _, v = part.partition("=")
            kv[k.strip().lower()] = v.strip().strip("{}")

        driver = kv.get("driver", "").lower()
        engine = explicit_engine
        if engine is None:
            if "sql server" in driver or "mssql" in driver or "freetds" in driver:
                engine = EngineKind.MSSQL
            elif "oracle" in driver:
                engine = EngineKind.ORACLE
            elif "postgres" in driver:
                engine = EngineKind.POSTGRESQL
            elif "mysql" in driver or "mariadb" in driver:
                engine = EngineKind.MYSQL
            elif "hive" in driver or "cloudera" in driver:
                engine = EngineKind.HIVE
            else:
                engine = EngineKind.MSSQL

        server_raw = kv.get("server") or kv.get("data source") or ""
        host, port = _split_host_port(server_raw, default_port=_DEFAULT_PORTS.get(engine))
        database = kv.get("database") or kv.get("initial catalog") or ""
        username = kv.get("uid") or kv.get("user id") or kv.get("user")
        pwd = kv.get("pwd") or kv.get("password")
        trusted = kv.get("trusted_connection", "").lower() in ("yes", "true", "1")
        return ConnectionTarget(
            engine=engine,
            host=host or None,
            port=port,
            database=database,
            username=username,
            password=SecretStr(pwd) if pwd is not None else None,
            dsn=raw,
            auth_mechanism="TRUSTED" if trusted else None,
            ssl_mode=kv.get("encrypt"),
            options={"driver": "pyodbc", "odbc_driver": kv.get("driver", "")},
        )

    def _parse_libpq(self, raw: str) -> ConnectionTarget:
        params: dict[str, str] = {}
        for token in shlex.split(raw):
            if "=" in token:
                k, _, v = token.partition("=")
                params[k.strip().lower()] = v.strip()

        service_name = params.pop("service", None) or params.pop("pgservice", None)
        if service_name:
            svc_file = discover_pg_service_file()
            if svc_file is None:
                raise ConnectionResolutionError(
                    f"PostgreSQL service {service_name!r} requested, but no pg_service.conf file was found"
                )
            services = parse_pg_service(svc_file)
            if service_name not in services:
                raise ConnectionResolutionError(f"Service {service_name!r} not found in {svc_file}")
            merged = {**services[service_name], **params}
            params = merged

        port_raw = params.get("port")
        port = int(port_raw) if port_raw and port_raw.isdigit() else 5432
        pwd = params.get("password")
        return ConnectionTarget(
            engine=EngineKind.POSTGRESQL,
            host=params.get("host") or os.environ.get("PGHOST"),
            port=port,
            database=params.get("dbname") or os.environ.get("PGDATABASE", ""),
            username=params.get("user") or os.environ.get("PGUSER"),
            password=SecretStr(pwd) if pwd is not None else None,
            ssl_mode=params.get("sslmode"),
            options={
                k: v for k, v in params.items() if k not in {"host", "port", "dbname", "user", "password", "sslmode"}
            },
        )

    def _lookup_tns_alias(self, alias: str, *, tns_admin: Path | None) -> tuple[TnsEntry | None, Path | None]:
        tns_file = discover_tnsnames_file(tns_admin)
        if tns_file is None:
            return None, None
        entries = self._tns_parser.parse_file(tns_file)
        if alias in entries:
            return entries[alias], tns_file.parent
        upper = alias.upper()
        for key, entry in entries.items():
            if key.upper() == upper:
                return entry, tns_file.parent
        return None, None

    @staticmethod
    def _from_my_cnf(path: Path, *, group: str, engine: EngineKind) -> ConnectionTarget:
        cfg = parse_my_cnf(path, group=group)
        port_raw = cfg.get("port")
        port = int(port_raw) if port_raw and port_raw.isdigit() else 3306
        pwd = cfg.get("password")
        return ConnectionTarget(
            engine=engine,
            host=cfg.get("host"),
            port=port,
            database=cfg.get("database", ""),
            username=cfg.get("user"),
            password=SecretStr(pwd) if pwd is not None else None,
            ssl_mode=cfg.get("ssl-mode"),
        )


def _unquoted_secret(password: str | None) -> SecretStr | None:
    """An Oracle password, without the quotes that let it hold any character."""
    if password is None:
        return None
    quoted = len(password) > 1 and password[0] == password[-1] == '"'
    return SecretStr(password[1:-1] if quoted else password)


def _tns_entry_to_target(entry: TnsEntry, *, tns_admin: Path | None) -> ConnectionTarget:
    return ConnectionTarget(
        engine=EngineKind.ORACLE,
        host=entry.host or None,
        port=entry.port,
        service_name=entry.service_name,
        sid=entry.sid,
        dsn=entry.descriptor,
        tns_alias=None if entry.alias == "INLINE" else entry.alias,
        tns_admin=tns_admin,
        ssl_mode="TCPS" if entry.protocol == "TCPS" else None,
    )


def _split_host_port(server: str, *, default_port: int | None) -> tuple[str, int | None]:
    cleaned = server.removeprefix("tcp:").strip()
    for sep in (",", ":"):
        if sep in cleaned:
            host, _, port_str = cleaned.rpartition(sep)
            if port_str.isdigit():
                return host.strip(), int(port_str)
    return cleaned, default_port


def _coerce_engine(value: str | EngineKind) -> EngineKind:
    if isinstance(value, EngineKind):
        return value
    lowered = value.strip().lower()
    if lowered in _SCHEME_MAP:
        return _SCHEME_MAP[lowered]
    try:
        return EngineKind(lowered)
    except ValueError as err:
        raise ConnectionResolutionError(f"Unknown database engine {value!r}") from err
