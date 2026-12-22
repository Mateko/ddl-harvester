"""Pure-Python Oracle ``tnsnames.ora`` and inline TNS descriptor parser.

Supports:
* Multi-alias definitions (``PROD, PROD.CORP.LOCAL = (DESCRIPTION = ...)``)
* Nested ``DESCRIPTION_LIST``, ``ADDRESS_LIST``, multiple ``ADDRESS`` nodes
* ``PROTOCOL`` (``TCP`` / ``TCPS``), ``HOST``, ``PORT``, ``SERVICE_NAME``, ``SID``, ``INSTANCE_NAME``
* ``#`` line comments
* ``IFILE = ...`` includes with circular-include protection and bounded depth
* Automatic discovery via ``--tns-admin``, ``TNS_ADMIN``, ``ORACLE_HOME/network/admin``, and ``/etc``
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Final

_MAX_INCLUDE_DEPTH: Final = 8
_TOKEN_RE: Final = re.compile(r"\s*(?:(#[^\n]*)|([()=,])|\"([^\"]*)\"|'([^']*)'|([^\s()=,#\"']+))")


class TnsParseError(ValueError):
    """Raised when a TNS descriptor or ``tnsnames.ora`` file has invalid syntax."""


@dataclass(frozen=True, slots=True)
class TnsAddress:
    protocol: str = "TCP"
    host: str = ""
    port: int = 1521


@dataclass(frozen=True, slots=True)
class TnsEntry:
    """Parsed TNS entry from ``tnsnames.ora`` or an inline descriptor string."""

    alias: str
    descriptor: str
    addresses: tuple[TnsAddress, ...] = ()
    service_name: str = ""
    sid: str = ""
    instance_name: str = ""

    @property
    def host(self) -> str:
        return self.addresses[0].host if self.addresses else ""

    @property
    def port(self) -> int:
        return self.addresses[0].port if self.addresses else 1521

    @property
    def protocol(self) -> str:
        return self.addresses[0].protocol if self.addresses else "TCP"


type _TnsNode = tuple[str, list[_TnsNode] | str]


def discover_tns_admin(explicit: Path | None = None) -> Path | None:
    """Locate the Oracle ``TNS_ADMIN`` directory containing ``tnsnames.ora``."""
    candidates: list[Path] = []
    if explicit is not None:
        candidates.append(explicit if explicit.is_dir() else explicit.parent)
    if env_admin := os.environ.get("TNS_ADMIN"):
        candidates.append(Path(env_admin))
    if oracle_home := os.environ.get("ORACLE_HOME"):
        candidates.append(Path(oracle_home) / "network" / "admin")
    candidates.extend([Path("/etc"), Path.home()])
    for directory in candidates:
        if (directory / "tnsnames.ora").is_file():
            return directory
    return explicit if (explicit is not None and explicit.is_dir()) else None


def discover_tnsnames_file(explicit: Path | None = None) -> Path | None:
    """Locate ``tnsnames.ora`` directly or inside discovered ``TNS_ADMIN`` directories."""
    if explicit is not None and explicit.is_file():
        return explicit
    admin = discover_tns_admin(explicit)
    if admin is not None:
        candidate = admin / "tnsnames.ora"
        if candidate.is_file():
            return candidate
    return None


def parse_tns_descriptor(raw: str, *, alias: str = "INLINE") -> TnsEntry:
    """Parse a single inline TNS descriptor ``(DESCRIPTION=...)`` into a :class:`TnsEntry`."""
    tokens = _tokenize(raw)
    if not tokens or tokens[0] != "(":
        raise TnsParseError("TNS descriptor must begin with '('")
    node, pos = _parse_pair(tokens, 0)
    if pos != len(tokens):
        raise TnsParseError(f"Unexpected trailing token {tokens[pos]!r} in TNS descriptor")
    return _node_to_entry(alias, raw.strip(), node)


class TnsNamesParser:
    """Parser for Oracle ``tnsnames.ora`` files with safe ``IFILE`` resolution."""

    def parse_file(self, path: Path) -> dict[str, TnsEntry]:
        """Parse ``path`` and any referenced ``IFILE`` files into ``{ALIAS: TnsEntry}``."""
        visited: set[Path] = set()
        return self._parse_recursive(path.resolve(), visited=visited, depth=0)

    def parse_text(self, text: str, *, base_dir: Path | None = None) -> dict[str, TnsEntry]:
        """Parse raw ``tnsnames.ora`` text content."""
        return self._parse_tokens(_tokenize(text), base_dir=base_dir, visited=set(), depth=0)

    def _parse_recursive(self, path: Path, *, visited: set[Path], depth: int) -> dict[str, TnsEntry]:
        if depth > _MAX_INCLUDE_DEPTH or path in visited or not path.is_file():
            return {}
        visited.add(path)
        text = path.read_text(encoding="utf-8", errors="replace")
        return self._parse_tokens(_tokenize(text), base_dir=path.parent, visited=visited, depth=depth)

    def _parse_tokens(
        self,
        tokens: list[str],
        *,
        base_dir: Path | None,
        visited: set[Path],
        depth: int,
    ) -> dict[str, TnsEntry]:
        entries: dict[str, TnsEntry] = {}
        pos = 0
        total = len(tokens)
        while pos < total:
            # Read comma-separated alias list until '='.
            aliases: list[str] = []
            while pos < total and tokens[pos] != "=":
                tok = tokens[pos]
                if tok != ",":
                    aliases.append(tok)
                pos += 1
            if pos >= total or tokens[pos] != "=":
                break
            pos += 1  # consume '='
            if not aliases or pos >= total:
                break
            if len(aliases) == 1 and aliases[0].upper() == "IFILE":
                include_val = tokens[pos]
                pos += 1
                if base_dir is not None:
                    inc_path = Path(include_val)
                    if not inc_path.is_absolute():
                        inc_path = base_dir / inc_path
                    entries.update(self._parse_recursive(inc_path.resolve(), visited=visited, depth=depth + 1))
                continue
            if tokens[pos] != "(":
                # Scalar assignment (e.g. non-descriptor parameter); skip token.
                pos += 1
                continue
            start_pos = pos
            node, pos = _parse_pair(tokens, pos)
            descriptor = _reconstruct(tokens[start_pos:pos])
            for alias in aliases:
                clean = alias.strip()
                if clean:
                    entries[clean] = _node_to_entry(clean, descriptor, node)
        return entries


def _tokenize(text: str) -> list[str]:
    tokens: list[str] = []
    pos = 0
    length = len(text)
    while pos < length:
        match = _TOKEN_RE.match(text, pos)
        if not match:
            pos += 1
            continue
        pos = match.end()
        comment, punct, dquoted, squoted, bare = match.groups()
        if comment is not None:
            continue
        if punct is not None:
            tokens.append(punct)
        elif dquoted is not None:
            tokens.append(dquoted)
        elif squoted is not None:
            tokens.append(squoted)
        elif bare is not None:
            tokens.append(bare)
    return tokens


def _parse_pair(tokens: list[str], pos: int) -> tuple[_TnsNode, int]:
    if pos >= len(tokens) or tokens[pos] != "(":
        raise TnsParseError(f"Expected '(' at token index {pos}")
    pos += 1
    if pos >= len(tokens):
        raise TnsParseError("Unexpected end of TNS descriptor after '('")
    key = tokens[pos].upper()
    pos += 1
    if pos >= len(tokens) or tokens[pos] != "=":
        raise TnsParseError(f"Expected '=' after TNS key {key!r}")
    pos += 1
    if pos >= len(tokens):
        raise TnsParseError(f"Unexpected end of TNS descriptor after '{key}='")

    if tokens[pos] == "(":
        children: list[_TnsNode] = []
        while pos < len(tokens) and tokens[pos] == "(":
            child, pos = _parse_pair(tokens, pos)
            children.append(child)
        if pos >= len(tokens) or tokens[pos] != ")":
            raise TnsParseError(f"Unclosed '(' for TNS key {key!r}")
        return (key, children), pos + 1

    # Scalar value (may span multiple tokens before ')').
    value_parts: list[str] = []
    while pos < len(tokens) and tokens[pos] != ")":
        value_parts.append(tokens[pos])
        pos += 1
    if pos >= len(tokens) or tokens[pos] != ")":
        raise TnsParseError(f"Unclosed '(' for TNS scalar {key!r}")
    return (key, " ".join(value_parts).strip()), pos + 1


def _reconstruct(tokens: list[str]) -> str:
    return "".join(tokens)


def _node_to_entry(alias: str, descriptor: str, root: _TnsNode) -> TnsEntry:
    addresses: list[TnsAddress] = []
    service_name = ""
    sid = ""
    instance_name = ""

    def walk(node: _TnsNode) -> None:
        nonlocal service_name, sid, instance_name
        key, val = node
        if key == "ADDRESS" and isinstance(val, list):
            props = {k: v for k, v in val if isinstance(v, str)}
            host = props.get("HOST", "")
            protocol = props.get("PROTOCOL", "TCP").upper()
            raw_port = props.get("PORT", "1521")
            try:
                port = int(raw_port)
            except ValueError:
                port = 1521
            if host:
                addresses.append(TnsAddress(protocol=protocol, host=host, port=port))
            return
        if isinstance(val, str):
            if key == "SERVICE_NAME" and not service_name:
                service_name = val
            elif key == "SID" and not sid:
                sid = val
            elif key == "INSTANCE_NAME" and not instance_name:
                instance_name = val
            return
        for child in val:
            walk(child)

    walk(root)
    return TnsEntry(
        alias=alias,
        descriptor=descriptor,
        addresses=tuple(addresses),
        service_name=service_name,
        sid=sid,
        instance_name=instance_name,
    )
