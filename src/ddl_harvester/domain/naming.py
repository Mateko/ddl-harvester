"""Dataset naming: the OpenLineage identity of a table, how names match, and the short name for people.

The rules are written down in ``NAMING.md``; ``spec/naming-cases.json`` holds the cases every implementation
(ddl-harvester, lineage-scanner, Entitix) is tested against.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Final

DEFAULT_PORTS: Final[dict[str, int]] = {
    "postgres": 5432,
    "oracle": 1521,
    "mssql": 1433,
    "mysql": 3306,
    "mariadb": 3306,
    "hive": 10000,
    "clickhouse": 8123,
}
"""By OpenLineage scheme: the port a namespace carries when the connection names none."""

DATABASE_LEVEL: Final = frozenset({"postgres", "oracle", "mssql", "snowflake", "bigquery"})
"""Schemes whose dataset names are ``database.schema.table``; the others are ``schema.table``."""

_FILE_SCHEMES: Final = frozenset({"sqlite", "duckdb"})
_IMPLICIT_SCHEMA: Final = "main"
"""The schema of a SQLite / DuckDB file nobody writes; it is left out of names."""
_UPPER_FOLDING: Final = frozenset({"oracle", "snowflake"})
"""Schemes that store unquoted identifiers in upper case."""
_SNOWFLAKE_PLAIN: Final = re.compile(r"[A-Z_][A-Z0-9_$]*")
_PART: Final = re.compile(r'"((?:[^"]|"")*)"|([^.]+)')


def scheme_of(namespace: str) -> str:
    """The scheme of a namespace: ``postgres://db:5432`` is ``postgres``, ``bigquery`` itself."""
    return namespace.partition("://")[0].lower()


def dataset_namespace(scheme: str, *, host: str | None = None, port: int | None = None, database: str = "") -> str:
    """The OpenLineage namespace: the server, never the database on it (a file database: its path)."""
    if scheme == "bigquery":
        return "bigquery"
    if scheme in _FILE_SCHEMES:
        path = database or ":memory:"
        return f"{scheme}://{path}" if path.startswith("/") else f"{scheme}:///{path}"
    if not host:
        return f"{scheme}://"
    port = port if port is not None else DEFAULT_PORTS.get(scheme)
    return f"{scheme}://{host.lower()}" + (f":{port}" if port is not None and scheme != "snowflake" else "")


def dataset_name(scheme: str, table: str, *, schema: str = "", database: str = "") -> str:
    """The OpenLineage name of a table, its parts as the database stores them."""
    parts = [schema, table]
    if scheme in _FILE_SCHEMES and schema.lower() == _IMPLICIT_SCHEMA:
        parts = [table]
    elif scheme in DATABASE_LEVEL and database:
        parts = [database, *parts]
    return ".".join(_quoted(scheme, part) for part in parts if part)


def split_name(name: str) -> list[str]:
    """The parts of a name, without quotes: ``shop."My.Table"`` is ``["shop", "My.Table"]``."""
    return [m[1].replace('""', '"') if m[1] is not None else m[2] for m in _PART.finditer(name)]


def match_key(name: str) -> tuple[str, ...]:
    """What two spellings of one name share: its parts, regardless of case and quotes."""
    return tuple(part.casefold() for part in split_name(name))


def short_name(namespace: str, name: str) -> str:
    """What people call a table: ``schema.table``, in lower case where the database only folded it to upper case."""
    scheme, parts = scheme_of(namespace), split_name(name)
    if scheme in DATABASE_LEVEL and len(parts) > 2:
        parts = parts[-2:]
    if scheme in _UPPER_FOLDING:
        parts = [p.lower() if p == p.upper() else p for p in parts]
    return ".".join(f'"{p}"' if "." in p else p for p in parts)


def resolve_name(name: str, known: Iterable[str]) -> str | None:
    """The one of ``known`` an incomplete name means: the same spelling, else the only one that ends with it
    regardless of case. ``None`` where there is none, or several."""
    names = list(dict.fromkeys(known))
    if name in names:
        return name
    key = match_key(name)
    ending = [k for k in names if key and match_key(k)[-len(key) :] == key]
    if len(ending) > 1:  # names that differ only by case: the one spelled alike
        parts = split_name(name)
        ending = [k for k in ending if split_name(k)[-len(parts) :] == parts]
    return ending[0] if len(ending) == 1 else None


def _quoted(scheme: str, part: str) -> str:
    plain = _SNOWFLAKE_PLAIN.fullmatch(part) if scheme == "snowflake" else not re.search(r'[."]', part)
    return part if plain else '"' + part.replace('"', '""') + '"'
