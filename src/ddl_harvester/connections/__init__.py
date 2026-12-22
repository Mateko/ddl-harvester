"""Connection target models, auto-detection resolver, and native config parsers (TNS, pg_service, my.cnf)."""

from __future__ import annotations

from ddl_harvester.connections.models import ConnectionTarget
from ddl_harvester.connections.mycnf import discover_my_cnf_file, parse_my_cnf
from ddl_harvester.connections.pgservice import discover_pg_service_file, parse_pg_service
from ddl_harvester.connections.resolver import ConnectionResolutionError, ConnectionResolver
from ddl_harvester.connections.tns import (
    TnsAddress,
    TnsEntry,
    TnsNamesParser,
    TnsParseError,
    discover_tns_admin,
    discover_tnsnames_file,
    parse_tns_descriptor,
)

__all__ = [
    "ConnectionResolutionError",
    "ConnectionResolver",
    "ConnectionTarget",
    "TnsAddress",
    "TnsEntry",
    "TnsNamesParser",
    "TnsParseError",
    "discover_my_cnf_file",
    "discover_pg_service_file",
    "discover_tns_admin",
    "discover_tnsnames_file",
    "parse_my_cnf",
    "parse_pg_service",
    "parse_tns_descriptor",
]
