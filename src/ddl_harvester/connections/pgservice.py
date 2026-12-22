"""PostgreSQL ``pg_service.conf`` discovery and parser."""

from __future__ import annotations

import configparser
import os
from pathlib import Path


def discover_pg_service_file(explicit: Path | None = None) -> Path | None:
    """Locate ``pg_service.conf`` using libpq's standard lookup order."""
    candidates: list[Path] = []
    if explicit is not None:
        candidates.append(explicit)
    if env_file := os.environ.get("PGSERVICEFILE"):
        candidates.append(Path(env_file))
    candidates.append(Path.home() / ".pg_service.conf")
    if sysconfdir := os.environ.get("PGSYSCONFDIR"):
        candidates.append(Path(sysconfdir) / "pg_service.conf")
    candidates.extend([Path("/etc/postgresql-common/pg_service.conf"), Path("/etc/pg_service.conf")])
    for path in candidates:
        if path.is_file():
            return path
    return None


def parse_pg_service(path: Path) -> dict[str, dict[str, str]]:
    """Parse ``pg_service.conf`` into ``{service_name: {param: value}}``."""
    parser = configparser.ConfigParser(interpolation=None)
    parser.read(path, encoding="utf-8")
    return {section: dict(parser.items(section)) for section in parser.sections()}
