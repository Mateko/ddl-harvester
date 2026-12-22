"""Immutable connection target with secret-safe representation."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import SecretStr

from ddl_harvester.domain.models import DatabaseEndpoint, EngineKind


@dataclass(frozen=True, slots=True)
class ConnectionTarget:
    """Normalized connection specification passed to a :class:`~ddl_harvester.crawlers.base.DatabaseCrawler`.

    Sensitive fields (``password``, ``dsn``) are masked in ``__repr__`` and ``__str__`` so
    credentials are never leaked into logs or stack traces.
    """

    engine: EngineKind
    host: str | None = None
    port: int | None = None
    database: str = ""
    service_name: str = ""
    sid: str = ""
    username: str | None = None
    password: SecretStr | None = field(default=None, repr=False)
    dsn: str | None = field(default=None, repr=False)
    tns_alias: str | None = None
    tns_admin: Path | None = None
    auth_mechanism: str | None = None
    ssl_mode: str | None = None
    options: dict[str, Any] = field(default_factory=dict, repr=False)

    def password_value(self) -> str | None:
        """Return the raw password string only at the database driver call boundary."""
        return self.password.get_secret_value() if self.password is not None else None

    def safe_endpoint(self, *, server_version: str = "") -> DatabaseEndpoint:
        """Build a credential-free :class:`DatabaseEndpoint` suitable for reports and OpenLineage."""
        return DatabaseEndpoint(
            engine=self.engine,
            host=self.host,
            port=self.port,
            database=self.database,
            service_name=self.service_name or self.sid,
            server_version=server_version,
        )

    def __str__(self) -> str:
        return self.safe_endpoint().label
