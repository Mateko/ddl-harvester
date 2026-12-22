"""High-level orchestration facade (``Harvester``, ``HarvestResult``, ``harvest()``)."""

from __future__ import annotations

import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ddl_harvester.config import BatchConfig, BatchTargetConfig, HarvestConfig
from ddl_harvester.connections.resolver import ConnectionResolver
from ddl_harvester.crawlers.base import ProgressCallback
from ddl_harvester.crawlers.registry import get_crawler
from ddl_harvester.domain.models import DatabaseCatalog, Severity
from ddl_harvester.domain.redaction import safe_error_message
from ddl_harvester.exporters import ExportContext, Exporter, available_exporters, get_exporter


@dataclass(frozen=True, slots=True)
class HarvestResult:
    """Result of crawling a single database target."""

    catalog: DatabaseCatalog
    project: str
    duration_seconds: float

    @property
    def failures(self) -> tuple[str, ...]:
        """What could not be crawled; the catalog is incomplete then."""
        return tuple(f"{d.target}: {d.message}" for d in self.catalog.diagnostics if d.severity is Severity.ERROR)

    def export(
        self,
        fmt: str,
        output_path: Path | str | None = None,
        *,
        target_dialect: str | None = None,
        prefer_native_ddl: bool = True,
    ) -> str:
        """Render the catalog into ``fmt`` and optionally write it to ``output_path``."""
        exporter = get_exporter(fmt)
        context = ExportContext(
            project=self.project,
            target_dialect=target_dialect,
            prefer_native_ddl=prefer_native_ddl,
        )
        rendered = exporter.render(self.catalog, context)
        if output_path is not None:
            dest = Path(output_path)
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(rendered, encoding="utf-8")
        return rendered

    def write_reports(
        self,
        output_dir: Path,
        formats: Sequence[str],
        *,
        target_dialect: str | None = None,
        prefer_native_ddl: bool = True,
    ) -> list[tuple[Path, Exporter]]:
        """Render and write multiple output formats into ``output_dir``."""
        exporters = available_exporters()
        unknown = [f for f in formats if f not in exporters]
        if unknown:
            raise ValueError(f"Unknown format(s): {', '.join(unknown)}. Available: {', '.join(sorted(exporters))}")
        context = ExportContext(
            project=self.project,
            target_dialect=target_dialect,
            prefer_native_ddl=prefer_native_ddl,
        )
        chosen = [exporters[fmt]() for fmt in formats]
        rendered = [exporter.render(self.catalog, context) for exporter in chosen]  # all, before any file is written
        output_dir.mkdir(parents=True, exist_ok=True)
        written: list[tuple[Path, Exporter]] = []
        for exporter, text in zip(chosen, rendered, strict=True):
            dest = output_dir / f"ddl.{exporter.extension}"
            dest.write_text(text, encoding="utf-8")
            written.append((dest, exporter))
        return written


@dataclass(frozen=True, slots=True)
class BatchTargetResult:
    """Outcome of crawling a single target within a batch run."""

    name: str
    result: HarvestResult | None = None
    written_files: tuple[Path, ...] = ()
    error: str | None = None


class Harvester:
    """Facade coordinating target resolution, database crawling, and multi-target batch execution."""

    def __init__(
        self,
        config: HarvestConfig | None = None,
        *,
        resolver: ConnectionResolver | None = None,
    ) -> None:
        self.config = config or HarvestConfig()
        self._resolver = resolver or ConnectionResolver()

    def harvest(self, target: str, *, progress: ProgressCallback | None = None) -> HarvestResult:
        """Resolve ``target``, crawl its schemas/DDL, and return a :class:`HarvestResult`."""
        cfg = self.config
        started = time.perf_counter()
        conn_target = self._resolver.resolve(
            target,
            engine=cfg.engine,
            username=cfg.username,
            password=cfg.password.get_secret_value() if cfg.password is not None else None,
            password_env=cfg.password_env,
            tns_admin=cfg.tns_admin,
            auth_mechanism=cfg.auth_mechanism,
            ssl_mode=cfg.ssl_mode,
            options=cfg.options,
        )
        crawler = get_crawler(conn_target)
        catalog = crawler.crawl(cfg.to_crawl_options(), progress=progress)
        elapsed = time.perf_counter() - started
        project = (
            cfg.project
            or conn_target.tns_alias
            or conn_target.database
            or conn_target.service_name
            or conn_target.engine.value
        )
        return HarvestResult(catalog=catalog, project=project, duration_seconds=elapsed)

    def harvest_batch(
        self,
        batch: BatchConfig,
        *,
        output_dir: Path | None = None,
        workers: int | None = None,
    ) -> list[BatchTargetResult]:
        """Crawl every enabled target in ``batch`` with fault isolation and optional concurrency."""
        root_out = (output_dir or batch.output_dir).resolve()
        enabled = [t for t in batch.targets if t.enabled]
        if not enabled:
            return []

        max_workers = min(workers or batch.workers, len(enabled))
        if max_workers <= 1:
            return [self._run_batch_target(t, root_out) for t in enabled]

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            return list(pool.map(lambda t: self._run_batch_target(t, root_out), enabled))

    def _run_batch_target(self, target_cfg: BatchTargetConfig, root_out: Path) -> BatchTargetResult:
        try:
            single_cfg = HarvestConfig.from_mapping(
                {
                    **target_cfg.model_dump(exclude={"name", "target", "enabled"}),
                    "project": target_cfg.project or target_cfg.name,
                }
            )
            result = Harvester(single_cfg, resolver=self._resolver).harvest(target_cfg.target)
            target_dir = (root_out / target_cfg.name).resolve()
            if root_out not in target_dir.parents:
                raise ValueError(f"Refusing to write outside batch output directory: {target_dir}")
            written = result.write_reports(
                target_dir,
                target_cfg.formats,
                target_dialect=target_cfg.target_dialect,
                prefer_native_ddl=target_cfg.fetch_native_ddl,
            )
            return BatchTargetResult(
                name=target_cfg.name,
                result=result,
                written_files=tuple(path for path, _ in written),
            )
        except Exception as err:  # noqa: BLE001 - isolate target failures in batch runs
            return BatchTargetResult(name=target_cfg.name, error=safe_error_message(err))


def harvest(target: str, config: HarvestConfig | None = None, **overrides: Any) -> HarvestResult:
    """One-call entry point to crawl ``target`` and return a :class:`HarvestResult`."""
    if config is not None and overrides:
        base = config.model_dump()
        base.update({k: v for k, v in overrides.items() if v is not None})
        effective = HarvestConfig.from_mapping(base)
    elif config is not None:
        effective = config
    else:
        effective = HarvestConfig.from_mapping(overrides)
    return Harvester(effective).harvest(target)
