"""Validated configuration models (Pydantic v2) for single-target and automated batch harvests.

Supports YAML (``.yml`` / ``.yaml``) and TOML (``.toml``) manifests with ``${ENV_VAR}``
and ``${ENV_VAR:-default}`` environment-variable interpolation so credentials are never
stored in version control.
"""

from __future__ import annotations

import os
import re
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final

import yaml
from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError, field_validator

from ddl_harvester.crawlers.base import CrawlOptions

DEFAULT_FORMATS: Final[tuple[str, ...]] = ("json", "html", "openlineage", "sql")
_ENV_VAR_RE: Final = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")
_SAFE_NAME_RE: Final = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


class ConfigError(ValueError):
    """Raised when a configuration file or override payload is unreadable or invalid."""


class HarvestConfig(BaseModel):
    """Configuration controlling connection overrides, schema filtering, and output formats."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    project: str | None = Field(default=None, description="Logical system/project name for reports & Entitix")
    engine: str | None = Field(default=None, description="Explicit engine override (oracle, postgresql, mssql, hive)")
    username: str | None = Field(default=None, description="Database username")
    password: SecretStr | None = Field(default=None, description="Database password (prefer password_env or ${ENV})")
    password_env: str | None = Field(default=None, description="Environment variable containing the database password")
    tns_admin: Path | None = Field(default=None, description="Directory containing Oracle tnsnames.ora / wallet files")
    auth_mechanism: str | None = Field(default=None, description="Auth mechanism (KERBEROS, LDAP, TRUSTED, PLAIN...)")
    ssl_mode: str | None = Field(default=None, description="SSL / TLS mode (require, verify-full, TCPS...)")
    options: dict[str, Any] = Field(default_factory=dict, repr=False, description="Engine-specific driver options")
    include_schemas: tuple[str, ...] = Field(default=(), description="Glob patterns of schemas to include")
    exclude_schemas: tuple[str, ...] = Field(default=(), description="Glob patterns of schemas to exclude")
    include_tables: tuple[str, ...] = Field(default=(), description="Glob patterns of tables/views to include")
    exclude_tables: tuple[str, ...] = Field(default=(), description="Glob patterns of tables/views to exclude")
    include_system_schemas: bool = Field(default=False, description="Include internal database system schemas")
    include_views: bool = Field(default=True, description="Crawl views and materialized views")
    include_indexes: bool = Field(default=True, description="Crawl index metadata")
    include_triggers: bool = Field(default=True, description="Crawl trigger metadata")
    include_sequences: bool = Field(default=True, description="Crawl sequence metadata")
    fetch_native_ddl: bool = Field(default=True, description="Fetch native DDL via DBMS_METADATA / SHOW CREATE / etc.")
    analyze_view_lineage: bool = Field(default=True, description="Parse view SQL with sqlglot for column-level lineage")
    target_dialect: str | None = Field(default=None, description="Optional sqlglot dialect for SQL DDL transpilation")
    formats: tuple[str, ...] = Field(default=DEFAULT_FORMATS, description="Output formats to render")
    max_tables: int | None = Field(default=None, ge=1, description="Optional cap on harvested tables/views")
    query_timeout_seconds: float = Field(default=30.0, gt=0.0, description="Per-query timeout in seconds")

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any]) -> HarvestConfig:
        normalized = {k.replace("-", "_"): v for k, v in data.items() if v is not None}
        try:
            return cls.model_validate(normalized)
        except ValidationError as err:
            raise ConfigError(f"Invalid harvest configuration: {_problems(err)}") from None

    def to_crawl_options(self) -> CrawlOptions:
        return CrawlOptions(
            include_schemas=self.include_schemas,
            exclude_schemas=self.exclude_schemas,
            include_tables=self.include_tables,
            exclude_tables=self.exclude_tables,
            include_system_schemas=self.include_system_schemas,
            include_views=self.include_views,
            include_indexes=self.include_indexes,
            include_triggers=self.include_triggers,
            include_sequences=self.include_sequences,
            fetch_native_ddl=self.fetch_native_ddl,
            analyze_view_lineage=self.analyze_view_lineage,
            query_timeout_seconds=self.query_timeout_seconds,
            max_tables=self.max_tables,
        )


class BatchTargetConfig(HarvestConfig):
    """Single database entry inside an automated multi-database batch manifest."""

    name: str = Field(description="Safe identifier used for the report subfolder and Entitix project name")
    target: str = Field(description="Connection URI, Oracle TNS alias/descriptor, ODBC, libpq, or DB file path")
    enabled: bool = Field(default=True, description="Skip this target when set to false")

    @field_validator("name")
    @classmethod
    def _validate_safe_name(cls, value: str) -> str:
        if not _SAFE_NAME_RE.match(value) or ".." in value:
            raise ValueError(
                f"Target name {value!r} must match {_SAFE_NAME_RE.pattern} and cannot contain path traversal segments"
            )
        return value


class BatchConfig(BaseModel):
    """Multi-database automated crawl manifest loaded from YAML or TOML."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    output_dir: Path = Field(default=Path("ddl-reports"))
    workers: int = Field(default=4, ge=1, le=32)
    defaults: HarvestConfig = Field(default_factory=HarvestConfig)
    targets: tuple[BatchTargetConfig, ...] = Field(default=())

    @classmethod
    def load(cls, path: Path) -> BatchConfig:
        """Load and validate a YAML or TOML batch manifest with ``${ENV_VAR}`` expansion."""
        raw = _read_structured_file(path)
        if isinstance(raw, dict) and isinstance(raw.get("targets"), list):  # what is switched off needs no variables
            raw["targets"] = [t for t in raw["targets"] if not (isinstance(t, dict) and t.get("enabled") is False)]
        expanded = _interpolate_env(raw)
        if not isinstance(expanded, dict):
            raise ConfigError(f"Batch config {path} must contain a top-level mapping")

        normalized = {k.replace("-", "_"): v for k, v in expanded.items()}
        defaults_raw = normalized.get("defaults") or {}
        if not isinstance(defaults_raw, dict):
            raise ConfigError("'defaults' must be a mapping")
        defaults_norm = {k.replace("-", "_"): v for k, v in defaults_raw.items()}

        merged_targets: list[dict[str, Any]] = []
        raw_targets = normalized.get("targets") or []
        if not isinstance(raw_targets, list):
            raise ConfigError("'targets' must be a list of target mappings")
        for item in raw_targets:
            if not isinstance(item, dict):
                raise ConfigError("Each entry in 'targets' must be a mapping")
            item_norm = {k.replace("-", "_"): v for k, v in item.items()}
            merged = {**defaults_norm, **item_norm}
            if "options" in defaults_norm and "options" in item_norm:
                merged["options"] = {**defaults_norm["options"], **item_norm["options"]}
            merged_targets.append(merged)

        payload = {
            "output_dir": normalized.get("output_dir", "ddl-reports"),
            "workers": normalized.get("workers", 4),
            "defaults": defaults_norm,
            "targets": merged_targets,
        }
        try:
            return cls.model_validate(payload)
        except ValidationError as err:
            raise ConfigError(f"Invalid batch configuration in {path}: {_problems(err)}") from None


def _problems(err: ValidationError) -> str:
    """What is wrong and where, without the values: they can be passwords."""
    return "; ".join(
        f"{'.'.join(str(part) for part in e['loc'])}: {e['msg']}"
        for e in err.errors(include_url=False, include_input=False, include_context=False)
    )


def _read_structured_file(path: Path) -> Any:
    try:
        if path.suffix.lower() == ".toml":
            with path.open("rb") as fh:
                return tomllib.load(fh)
        return yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except yaml.YAMLError as err:  # its message quotes the lines around the problem, and those can hold a password
        mark = getattr(err, "problem_mark", None)
        where = f" in line {mark.line + 1}" if mark is not None else ""
        raise ConfigError(f"Cannot read config file {path}: invalid YAML{where}") from None
    except (OSError, tomllib.TOMLDecodeError) as err:
        raise ConfigError(f"Cannot read config file {path}: {err}") from err


def _interpolate_env(value: Any) -> Any:
    if isinstance(value, str):
        return _ENV_VAR_RE.sub(_replace_env_match, value)
    if isinstance(value, list):
        return [_interpolate_env(v) for v in value]
    if isinstance(value, dict):
        return {k: _interpolate_env(v) for k, v in value.items()}
    return value


def _replace_env_match(match: re.Match[str]) -> str:
    var_name, default = match.group(1), match.group(2)
    env_val = os.environ.get(var_name)
    if env_val is not None:
        return env_val
    if default is not None:
        return default
    raise ConfigError(f"Environment variable {var_name!r} is not set (write ${{{var_name}:-}} for an empty default)")
