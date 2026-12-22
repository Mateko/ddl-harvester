# Architecture

`ddl-harvester` follows a hexagonal (**ports and adapters**) architecture mirroring its sibling project [lineage-scanner](https://github.com/Mateko/lineage-scanner). A pure, immutable **domain** sits at the center; database drivers, connection parsers, output renderers, and the CLI live behind narrow ports. Dependencies point inwards only.

```mermaid
flowchart TB
  subgraph Adapters_in["Driving adapters"]
    CLI["cli/app.py (Typer)"]
    API["ddl_harvester.harvest()"]
  end
  subgraph App["Application"]
    HV["pipeline.Harvester (Facade + ThreadPool)"]
    CFG["config.HarvestConfig / BatchConfig (Pydantic v2)"]
    RES["connections.ConnectionResolver"]
    REG["crawlers.registry / exporters registry"]
  end
  subgraph Ports["Ports (ABCs / Protocols)"]
    CR[["DatabaseCrawler / SqlCrawler"]]
    EX[["Exporter"]]
    DB[["DbConnection / DbCursor"]]
  end
  subgraph Domain["Domain (pure, immutable)"]
    MOD["models: DatabaseCatalog, SchemaObject, TableObject, Column, ForeignKey, ViewLineage"]
    RED["redaction: redact(), safe_error_message()"]
    SYN["ddl_synthesizer: DdlSynthesizer"]
    VLA["view_lineage: ViewLineageAnalyzer (sqlglot)"]
  end
  subgraph Adapters_out["Driven adapters"]
    C1["Oracle / Postgres / MSSQL / Hive / MySQL / SQLite / Snowflake / BigQuery / DuckDB / ClickHouse"]
    P1["TnsNamesParser / pg_service.conf / my.cnf"]
    O1["JSON / OpenLineage / HTML / Mermaid / DOT / CSV / Markdown / SQL"]
  end

  CLI --> HV
  API --> HV
  HV --> CFG
  HV --> RES --> P1
  HV --> REG
  REG --> CR
  REG --> EX
  C1 -.implements.-> CR
  O1 -.implements.-> EX
  CR --> DB
  CR --> Domain
  EX --> Domain
```

## Layers

| Layer | Package | Responsibility |
|---|---|---|
| **Domain** | `domain/` | Immutable value objects (`DatabaseCatalog`, `TableObject`, `Column`, `ForeignKey`, `ViewLineage`, `CatalogDiff`), credential redaction, SQL DDL synthesis & transpilation, sqlglot view column-level lineage |
| **Serialization** | `serialization.py` | Lossless JSON serialization/deserialization for `DatabaseCatalog` (`impact`, `diff`, `emit`) |
| **Connections** | `connections/` | Secret-safe `ConnectionTarget`, auto-detecting `ConnectionResolver`, pure-Python Oracle `tnsnames.ora` parser, PostgreSQL `pg_service.conf` parser, MySQL `.my.cnf` parser |
| **Crawlers** | `crawlers/` | `DatabaseCrawler` (Template Method), `SqlCrawler` (DB-API 2.0 base with Protocol DI), 10 concrete engine adapters, entry-point plugin registry |
| **Exporters** | `exporters/` | `Exporter` Strategy port, 8 concrete exporters (`json`, `openlineage`, `html`, `mermaid`, `dot`, `csv`, `markdown`, `sql`), OpenLineage HTTP emitter, entry-point plugin registry |
| **Application** | `config.py`, `pipeline/` | Validated single-target & batch manifests (`${ENV_VAR}` interpolation), `Harvester` facade, concurrent fault-isolated batch runner |
| **Presentation** | `cli/` | `ddl-harvest` Typer CLI aligned with `lineage-scan` |

## OOP Design Patterns

| Pattern | Where | Purpose |
|---|---|---|
| **Hexagonal (Ports & Adapters)** | Whole repository | Swap or add database engines and output formats without touching core domain logic |
| **Template Method** | `DatabaseCrawler.crawl()` | Uniform lifecycle: connect -> version -> filter schemas -> fault-isolated per-schema crawl -> fallback DDL synthesis -> view lineage analysis -> guaranteed disconnect |
| **Strategy** | `Exporter`, `DatabaseCrawler` | Runtime selection of database driver adapters and output renderers |
| **Dependency Inversion / Protocol DI** | `DbConnection`, `DbCursor`, `connection_factory` | Every SQL crawler accepts an injectable connection factory, enabling deterministic unit tests with lightweight in-memory fakes alongside real SQLite, DuckDB and (in Docker) server databases |
| **Facade** | `Harvester`, `ddl_harvester.harvest()` | Single clean entry point hiding target detection, driver lookup, crawling, and multi-format export |
| **Value Objects** | `domain/models.py` (`frozen=True, slots=True`) | Hashable, thread-safe, side-effect-free catalog snapshots |
| **Plugin Registry** | `crawlers/registry.py`, `exporters/__init__.py` | Zero-fork extensibility via `importlib.metadata.entry_points` |

## Security Boundaries

1. **Credentials boundary (`connections/models.py`, `domain/redaction.py`)**: Passwords live inside Pydantic `SecretStr` and are unwrapped only at the driver `.connect()` call. `repr()`, `str()`, `DatabaseEndpoint.namespace`, logs, and exception messages are scrubbed by `redact()`.
2. **Database query boundary (`crawlers/`)**: Metadata queries use DB-API bind parameters. Dialect commands that cannot accept bind variables (`SHOW CREATE TABLE`, `PRAGMA`) only quote identifiers returned by the server catalog and reject NUL bytes. Sessions open read-only where supported.
3. **Filesystem boundary (`config.py`, `pipeline/harvester.py`)**: Batch target names are restricted to safe slug characters (`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`) and resolved paths are verified to stay within `output_dir`.
4. **Presentation boundary (`exporters/html.py`, `exporters/openlineage.py`)**: HTML escapes `</` and `<!--` in embedded JSON and renders all metadata through `textContent` (preventing XSS from untrusted DB comments). `emit_events()` allowlists `http://` and `https://` URL schemes.
