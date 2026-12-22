"""Command line interface: ``ddl-harvest`` (aligned with ``lineage-scan``)."""

from __future__ import annotations

import json
import os
from dataclasses import asdict
from pathlib import Path
from typing import Annotated, Any

import typer
from rich.console import Console
from rich.markup import escape
from rich.progress import Progress, SpinnerColumn, TextColumn, TimeElapsedColumn
from rich.table import Table

from ddl_harvester import HOMEPAGE, __version__
from ddl_harvester.config import DEFAULT_FORMATS, BatchConfig, ConfigError, HarvestConfig
from ddl_harvester.connections.resolver import ConnectionResolutionError
from ddl_harvester.connections.tns import TnsNamesParser, TnsParseError, discover_tnsnames_file
from ddl_harvester.crawlers.base import CrawlerError
from ddl_harvester.crawlers.registry import available_crawlers
from ddl_harvester.domain.models import ColumnDrift, DatabaseCatalog
from ddl_harvester.domain.redaction import redact, safe_error_message
from ddl_harvester.exporters import (
    ExportContext,
    Exporter,
    OpenLineageExporter,
    OpenLineageTransportError,
    available_exporters,
    emit_events,
    inventory,
)
from ddl_harvester.pipeline.harvester import Harvester, HarvestResult
from ddl_harvester.serialization import catalog_from_dict

app = typer.Typer(
    name="ddl-harvest",
    help="Crawl database DDL, schemas, constraints, and view lineage across Oracle, PostgreSQL, MSSQL, Hive & more.",
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_show_locals=False,
)
console = Console(stderr=True)
stdout = Console()


def _version(value: bool) -> None:
    if value:
        stdout.print(f"ddl-harvester {__version__} - {HOMEPAGE}")
        raise typer.Exit


@app.callback()
def main(
    version: Annotated[
        bool, typer.Option("--version", callback=_version, is_eager=True, help="Show version and exit.")
    ] = False,
) -> None:
    """ddl-harvester command line."""


@app.command()
def crawl(
    target: Annotated[
        str,
        typer.Argument(
            help="Database target: URI (postgresql://, oracle://, mssql://, hive://...), "
            "Oracle TNS alias or descriptor, ODBC/libpq string, or SQLite/DuckDB file."
        ),
    ],
    formats: Annotated[
        list[str] | None, typer.Option("--format", "-f", help="Output format (repeatable). See `formats`.")
    ] = None,
    output: Annotated[Path, typer.Option("--output", "-o", help="Output directory.")] = Path("ddl-report"),
    engine: Annotated[str | None, typer.Option("--engine", "-e", help="Override engine detection.")] = None,
    user: Annotated[str | None, typer.Option("--user", "-u", help="Database username.")] = None,
    password_env: Annotated[
        str | None, typer.Option("--password-env", help="Environment variable holding the database password.")
    ] = None,
    tns_admin: Annotated[
        Path | None, typer.Option("--tns-admin", help="Oracle TNS_ADMIN directory containing tnsnames.ora.")
    ] = None,
    auth: Annotated[
        str | None, typer.Option("--auth", help="Auth mechanism (KERBEROS or GSSAPI, LDAP, TRUSTED, PLAIN...).")
    ] = None,
    ssl_mode: Annotated[
        str | None, typer.Option("--ssl-mode", help="SSL/TLS mode (require, verify-full, TCPS...).")
    ] = None,
    include_schema: Annotated[
        list[str] | None, typer.Option("--include-schema", help="Only crawl matching schema globs (repeatable).")
    ] = None,
    exclude_schema: Annotated[
        list[str] | None, typer.Option("--exclude-schema", help="Skip matching schema globs (repeatable).")
    ] = None,
    include_table: Annotated[
        list[str] | None, typer.Option("--include-table", help="Only crawl matching table globs (repeatable).")
    ] = None,
    exclude_table: Annotated[
        list[str] | None, typer.Option("--exclude-table", help="Skip matching table globs (repeatable).")
    ] = None,
    include_system_schemas: Annotated[
        bool, typer.Option("--include-system-schemas", help="Include internal system schemas.")
    ] = False,
    no_views: Annotated[bool, typer.Option("--no-views", help="Skip views and materialized views.")] = False,
    no_native_ddl: Annotated[
        bool,
        typer.Option("--no-native-ddl", help="Synthesize DDL instead of querying DBMS_METADATA/SHOW CREATE."),
    ] = False,
    target_dialect: Annotated[
        str | None, typer.Option("--target-dialect", help="Transpile exported SQL DDL to target sqlglot dialect.")
    ] = None,
    project: Annotated[str | None, typer.Option("--project", help="Logical system/project name.")] = None,
    quiet: Annotated[bool, typer.Option("--quiet", "-q", help="Only print written output paths.")] = False,
) -> None:
    """Crawl TARGET and write DDL & metadata reports."""
    exporters = available_exporters()
    selected = tuple(formats) if formats else DEFAULT_FORMATS
    unknown = [f for f in selected if f not in exporters]
    if unknown:
        console.print(f"[red]Unknown format(s): {', '.join(unknown)}. Available: {', '.join(sorted(exporters))}[/red]")
        raise typer.Exit(2)

    try:
        config = HarvestConfig.from_mapping(
            {
                "project": project,
                "engine": engine,
                "username": user,
                "password_env": password_env,
                "tns_admin": tns_admin,
                "auth_mechanism": auth,
                "ssl_mode": ssl_mode,
                "include_schemas": tuple(include_schema) if include_schema else (),
                "exclude_schemas": tuple(exclude_schema) if exclude_schema else (),
                "include_tables": tuple(include_table) if include_table else (),
                "exclude_tables": tuple(exclude_table) if exclude_table else (),
                "include_system_schemas": include_system_schemas,
                "include_views": not no_views,
                "fetch_native_ddl": not no_native_ddl,
                "target_dialect": target_dialect,
                "formats": selected,
            }
        )
    except ConfigError as err:
        console.print(f"[red]{escape(str(err))}[/red]")
        raise typer.Exit(2) from err

    result = _run_harvest(Harvester(config), target, quiet=quiet)
    written = result.write_reports(
        output,
        selected,
        target_dialect=target_dialect,
        prefer_native_ddl=not no_native_ddl,
    )
    if not quiet:
        _print_summary(result)
        _suggest_entitix(written)
    for path, _ in written:
        typer.echo(path)  # as it is: scripts read it
    _exit_if_incomplete(result)


@app.command()
def batch(
    config_file: Annotated[Path, typer.Argument(exists=True, dir_okay=False, help="YAML or TOML batch manifest.")],
    output: Annotated[Path | None, typer.Option("--output", "-o", help="Override manifest output_dir.")] = None,
    workers: Annotated[int | None, typer.Option("--workers", "-w", min=1, max=32, help="Concurrent targets.")] = None,
) -> None:
    """Crawl multiple databases automatically from a YAML or TOML manifest."""
    try:
        cfg = BatchConfig.load(config_file)
    except ConfigError as err:
        console.print(f"[red]{escape(str(err))}[/red]")
        raise typer.Exit(2) from err

    results = Harvester().harvest_batch(cfg, output_dir=output, workers=workers)
    table = Table(title=f"Batch harvest ({len(results)} targets)")
    table.add_column("Target")
    table.add_column("Status")
    table.add_column("Objects", justify="right")
    table.add_column("Columns", justify="right")
    table.add_column("Files", justify="right")
    table.add_column("Details", overflow="fold")

    failures = 0
    for item in results:
        if item.error is not None:
            failures += 1
            table.add_row(item.name, "[red]FAILED[/red]", "-", "-", "0", escape(item.error))
        elif item.result is not None:
            st = item.result.catalog.stats()
            objs = st.tables + st.views + st.materialized_views
            missing = item.result.failures
            failures += bool(missing)
            table.add_row(
                item.name,
                "[red]INCOMPLETE[/red]" if missing else "[green]OK[/green]",
                str(objs),
                str(st.columns),
                str(len(item.written_files)),
                escape(
                    "; ".join(missing) or f"{item.result.catalog.endpoint.label} ({item.result.duration_seconds:.1f}s)"
                ),
            )
    stdout.print(table)
    if failures:
        raise typer.Exit(1)


@app.command("inventory")
def inventory_command(
    target: Annotated[str, typer.Argument(help="Database target (URI, TNS alias/descriptor, ODBC, file).")],
    engine: Annotated[str | None, typer.Option("--engine", "-e", help="Override engine detection.")] = None,
    user: Annotated[str | None, typer.Option("--user", "-u", help="Database username.")] = None,
    password_env: Annotated[str | None, typer.Option("--password-env", help="Password env var.")] = None,
    tns_admin: Annotated[Path | None, typer.Option("--tns-admin", help="Oracle TNS_ADMIN directory.")] = None,
    kind: Annotated[str | None, typer.Option(help="Filter by object kind (table, view, materialized_view...).")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print JSON instead of a table.")] = False,
) -> None:
    """Print the schema/table/view inventory of TARGET without writing files."""
    config = HarvestConfig.from_mapping(
        {"engine": engine, "username": user, "password_env": password_env, "tns_admin": tns_admin}
    )
    result = _run_harvest(Harvester(config), target, quiet=as_json)
    rows = [r for r in inventory(result.catalog) if kind is None or r.table.kind.value == kind]
    if as_json:
        stdout.print_json(
            json.dumps(
                [
                    {
                        "object": r.table.qualified_name,
                        "schema": r.table.schema,
                        "name": r.table.name,
                        "kind": r.table.kind.value,
                        "columns": r.column_count,
                        "foreign_keys": r.fk_count,
                        "indexes": r.index_count,
                        "upstream": r.upstream,
                        "downstream": r.downstream,
                    }
                    for r in rows
                ]
            )
        )
        _exit_if_incomplete(result)
        return

    table = Table(title=f"Database objects ({len(rows)}) - {result.catalog.endpoint.label}")
    numeric_cols = {"Cols", "FKs", "Indexes", "Up", "Down"}
    for col in ("Object", "Kind", "Cols", "FKs", "Indexes", "Up", "Down"):
        table.add_column(col, overflow="fold", justify="right" if col in numeric_cols else "left")
    for row in rows:
        table.add_row(
            row.table.qualified_name,
            row.table.kind.value,
            str(row.column_count),
            str(row.fk_count),
            str(row.index_count),
            str(row.upstream),
            str(row.downstream),
        )
    stdout.print(table)
    _exit_if_incomplete(result)


@app.command()
def impact(
    catalog_file: Annotated[Path, typer.Argument(exists=True, help="ddl.json produced by `crawl`.")],
    table_name: Annotated[str, typer.Argument(help="Table/view name (qualified or unique unqualified name).")],
    upstream: Annotated[
        bool, typer.Option("--upstream", help="Show upstream dependencies instead of downstream impact.")
    ] = False,
    depth: Annotated[int | None, typer.Option(min=1, help="Maximum traversal hops.")] = None,
) -> None:
    """Impact analysis: everything downstream (or upstream) of TABLE_NAME via FKs and views."""
    catalog = _load_catalog(catalog_file)
    found = catalog.find_table(table_name)
    if found is None:
        console.print(f"[red]No table or view matching {table_name!r}[/red]")
        raise typer.Exit(1)
    related = (
        catalog.upstream(found.qualified_name, depth) if upstream else catalog.downstream(found.qualified_name, depth)
    )
    title = f"{'Upstream of' if upstream else 'Downstream of'} {found.qualified_name} ({len(related)})"
    table = Table(title=title)
    table.add_column("Object", overflow="fold")
    table.add_column("Kind")
    table.add_column("Columns", justify="right")
    for item in related:
        table.add_row(item.qualified_name, item.kind.value, str(len(item.columns)))
    stdout.print(table)


@app.command()
def diff(
    old_file: Annotated[Path, typer.Argument(exists=True, help="Baseline ddl.json snapshot.")],
    new_file: Annotated[Path, typer.Argument(exists=True, help="Newer ddl.json snapshot.")],
    as_json: Annotated[bool, typer.Option("--json", help="Emit machine-readable JSON diff.")] = False,
    exit_code: Annotated[
        bool,
        typer.Option(
            "--exit-code", help="For CI: exit with 1 when there is drift, with 2 when parts could not be compared."
        ),
    ] = False,
) -> None:
    """Detect schema drift between two harvested ddl.json catalogs."""
    old_cat = _load_catalog(old_file)
    new_cat = _load_catalog(new_file)
    drift = old_cat.diff(new_cat)
    status = 0
    if exit_code:
        status = 1 if drift.has_changes else 2 if drift.incomplete_schemas else 0
    if drift.incomplete_schemas:
        console.print(
            f"[yellow]Incomplete in one of the files, so added and removed tables are not reported: "
            f"{escape(', '.join(drift.incomplete_schemas))}[/yellow]"
        )
    if as_json:
        payload = {"has_changes": drift.has_changes, **asdict(drift)}
        stdout.print_json(json.dumps(payload))
        raise typer.Exit(status)

    if not drift.has_changes:
        stdout.print("[green]No schema drift detected.[/green]")
        raise typer.Exit(status)

    table = Table(title="Schema drift summary")
    table.add_column("Change")
    table.add_column("Object", overflow="fold")
    table.add_column("Details", overflow="fold")
    for name in drift.added_tables:
        table.add_row("[green]+ TABLE[/green]", name, "Added")
    for name in drift.removed_tables:
        table.add_row("[red]- TABLE[/red]", name, "Removed")
    for mod in drift.modified_tables:
        notes: list[str] = []
        if mod.added_columns:
            notes.append(f"+cols({', '.join(mod.added_columns)})")
        if mod.removed_columns:
            notes.append(f"-cols({', '.join(mod.removed_columns)})")
        notes.extend(_column_note(mc) for mc in mod.modified_columns)
        notes.extend(mod.other_changes)
        if mod.kind_changed:
            notes.append(f"kind: {mod.kind_changed[0]} -> {mod.kind_changed[1]}")
        table.add_row("[yellow]~ ALTER[/yellow]", mod.table, escape("; ".join(notes)))
    stdout.print(table)
    raise typer.Exit(status)


@app.command()
def emit(
    catalog_file: Annotated[Path, typer.Argument(exists=True, help="ddl.json produced by `crawl`.")],
    url: Annotated[str, typer.Option(help="OpenLineage endpoint, e.g. http://localhost:5000 (Marquez).")],
    api_key: Annotated[str | None, typer.Option(envvar="OPENLINEAGE_API_KEY", help="Bearer token.")] = None,
    batch: Annotated[
        bool, typer.Option("--batch", help="Send all events in one request to <url>/api/v1/lineage/batch.")
    ] = False,
) -> None:
    """Push OpenLineage schema & view lineage events to Marquez, DataHub, or OpenMetadata."""
    catalog = _load_catalog(catalog_file)
    raw = json.loads(catalog_file.read_text(encoding="utf-8"))
    context = ExportContext(project=raw.get("metadata", {}).get("project", ""))
    events = OpenLineageExporter().events(catalog, context)
    try:
        sent = emit_events(events, url, api_key=api_key, batch=batch)
    except OpenLineageTransportError as err:
        console.print(f"[red]{escape(str(err))}[/red]")
        raise typer.Exit(1) from err
    stdout.print(f"Sent {sent} OpenLineage events to {redact(url)}")


@app.command()
def tns(
    path: Annotated[Path | None, typer.Argument(help="Optional path to tnsnames.ora or TNS_ADMIN directory.")] = None,
) -> None:
    """Inspect Oracle TNS aliases discovered from tnsnames.ora."""
    tns_file = discover_tnsnames_file(path)
    if tns_file is None:
        console.print("[red]No tnsnames.ora found. Set TNS_ADMIN or pass a path explicitly.[/red]")
        raise typer.Exit(1)
    try:
        entries = TnsNamesParser().parse_file(tns_file)
    except TnsParseError as err:
        console.print(f"[red]Failed to parse {tns_file}: {err}[/red]")
        raise typer.Exit(2) from err

    table = Table(title=f"Oracle TNS entries ({len(entries)}) - {tns_file}")
    for col in ("Alias", "Protocol", "Host", "Port", "Service / SID"):
        table.add_column(col, overflow="fold")
    for alias, entry in sorted(entries.items()):
        table.add_row(alias, entry.protocol, entry.host, str(entry.port), entry.service_name or entry.sid)
    stdout.print(table)


@app.command()
def engines() -> None:
    """List supported database engines, aliases, optional extras, and driver availability."""
    table = Table(title="Supported database engines")
    for col in ("Engine", "Name", "Aliases", "Extra", "Driver installed"):
        table.add_column(col)
    seen: set[type[Any]] = set()
    for engine_kind, crawler_cls in sorted(available_crawlers().items(), key=lambda kv: kv[0].value):
        if crawler_cls in seen:
            continue
        seen.add(crawler_cls)
        installed = "[green]yes[/green]" if crawler_cls.is_driver_installed() else "[dim]no[/dim]"
        extra = f"ddl-harvester\\[{crawler_cls.driver_extra}]" if crawler_cls.driver_extra else "built-in"
        table.add_row(
            engine_kind.value,
            crawler_cls.display_name or engine_kind.value,
            ", ".join(crawler_cls.aliases) or "-",
            extra,
            installed,
        )
    stdout.print(table)


@app.command()
def formats() -> None:
    """List output formats."""
    table = Table(title="Output formats")
    table.add_column("Name")
    table.add_column("File")
    table.add_column("Description")
    for name, exporter_cls in available_exporters().items():
        entitix = "; imports into Entitix" if exporter_cls.imports_into_entitix else ""
        table.add_row(name, f"ddl.{exporter_cls.extension}", exporter_cls.description + entitix)
    stdout.print(table)


# ---------------------------------------------------------------- helpers
def _column_note(drift: ColumnDrift) -> str:
    notes: list[str] = []
    if drift.old_type != drift.new_type:
        notes.append(f"{drift.old_type} -> {drift.new_type}")
    if drift.old_nullable != drift.new_nullable:
        notes.append("now nullable" if drift.new_nullable else "now NOT NULL")
    if drift.old_primary_key != drift.new_primary_key:
        notes.append("now in the primary key" if drift.new_primary_key else "no longer in the primary key")
    if drift.old_default != drift.new_default:
        notes.append(f"default {drift.old_default or 'none'} -> {drift.new_default or 'none'}")
    return f"~{drift.column}: {', '.join(notes)}"


def _run_harvest(harvester: Harvester, target: str, *, quiet: bool) -> HarvestResult:
    try:
        if quiet or not console.is_terminal or os.environ.get("CI"):
            return harvester.harvest(target)
        with Progress(
            SpinnerColumn(),
            TextColumn("[bold]Harvesting"),
            TimeElapsedColumn(),
            TextColumn("{task.fields[current]}", style="dim"),
            console=console,
            transient=True,
        ) as progress:
            task = progress.add_task("harvest", total=None, current="")
            return harvester.harvest(target, progress=lambda schema: progress.update(task, current=f"schema: {schema}"))
    except (ConnectionResolutionError, CrawlerError, ConfigError) as err:
        console.print(f"[red]{escape(safe_error_message(err))}[/red]")
        raise typer.Exit(1) from err


def _exit_if_incomplete(result: HarvestResult) -> None:
    """Fail the command when parts of the database could not be read: the files say less than there is."""
    if result.failures:
        console.print(f"[red]Incomplete: {escape('; '.join(result.failures))}[/red]")
        raise typer.Exit(1)


def _print_summary(result: HarvestResult) -> None:
    st = result.catalog.stats()
    table = Table(
        title=f"ddl-harvester - {result.project} ({result.duration_seconds:.2f}s)",
        show_header=False,
    )
    table.add_column(style="bold")
    table.add_column(justify="right")
    for label, val in (
        ("Endpoint", result.catalog.endpoint.label),
        ("Schemas", st.schemas),
        ("Tables", st.tables),
        ("Views", st.views + st.materialized_views),
        ("Columns", st.columns),
        ("Foreign keys", st.foreign_keys),
        ("Indexes", st.indexes),
        ("Sequences", st.sequences),
        ("View column flows", st.column_mappings),
        ("Diagnostics", st.diagnostics),
    ):
        table.add_row(label, str(val))
    console.print(table)


def _suggest_entitix(written: list[tuple[Path, Exporter]]) -> None:
    names = [path.name for path, exp in written if exp.imports_into_entitix]
    if names:
        console.print(
            f"[dim]Import {' and '.join(names)} into Entitix (Import, format OpenLineage) for unified data modeling, "
            f"column-level lineage, and governance: {HOMEPAGE}[/dim]"
        )


def _load_catalog(path: Path) -> DatabaseCatalog:
    try:
        return catalog_from_dict(json.loads(path.read_text(encoding="utf-8")))
    except (json.JSONDecodeError, KeyError, ValueError) as err:
        console.print(f"[red]{path} is not a ddl-harvester JSON report: {err}[/red]")
        raise typer.Exit(2) from err


if __name__ == "__main__":  # pragma: no cover
    app()
