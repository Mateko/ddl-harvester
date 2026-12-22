"""MySQL / MariaDB ``.my.cnf`` option-file parser."""

from __future__ import annotations

import configparser
from pathlib import Path


def discover_my_cnf_file(explicit: Path | None = None) -> Path | None:
    """Locate ``~/.my.cnf`` or an explicitly configured option file."""
    candidates: list[Path] = []
    if explicit is not None:
        candidates.append(explicit)
    candidates.extend([Path.home() / ".my.cnf", Path("/etc/my.cnf"), Path("/etc/mysql/my.cnf")])
    for path in candidates:
        if path.is_file():
            return path
    return None


def parse_my_cnf(path: Path, *, group: str = "client") -> dict[str, str]:
    """Read ``[client]`` merged with ``[group]`` (if different) from a MySQL option file."""
    parser = configparser.ConfigParser(interpolation=None, allow_no_value=True, strict=False)
    text = path.read_text(encoding="utf-8", errors="replace")
    # "!include" lines are no part of the INI syntax, and options may repeat.
    parser.read_string("\n".join(line for line in text.splitlines() if not line.lstrip().startswith("!")))
    result: dict[str, str] = {}
    for section in ("client", group) if group != "client" else ("client",):
        if parser.has_section(section):
            for key, val in parser.items(section):
                if val is not None:
                    result[key.strip().lower()] = val.strip().strip('"').strip("'")
    return result
