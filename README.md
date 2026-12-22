# ddl-harvester

[![Python](https://img.shields.io/badge/python-3.12%2B-blue)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**Automated database DDL & metadata crawler for relational and analytical databases.**
Developed by [Entitix](https://entitix.tech) as the database-side companion to [lineage-scanner](https://github.com/Mateko/lineage-scanner) — works completely standalone or directly powers Entitix's data modeling, column-level lineage, and governance catalog.

Give `ddl-harvester` a connection URI, an Oracle TNS alias or descriptor, a `pg_service.conf` service, an ODBC connection string, or a multi-database YAML/TOML manifest. It connects in read-only mode, harvests schemas, tables, views, materialized views, typed columns, primary/foreign/unique/check constraints, indexes, partitions, triggers, sequences, native DDL, and view column-level lineage — and exports to the exact same output formats as `lineage-scanner` plus formatted SQL DDL.

```text
$ ddl-harvest crawl PROD_DW --user readonly --password-env ORACLE_PASSWORD -o ddl-report
  ddl-harvester - PROD_DW (1.42s)
  Endpoint            oracle://ora-prod-01.corp.local:2484/DWHPROD.CORP.LOCAL
  Schemas             4
  Tables              86
  Views               19
  Columns             1142
  Foreign keys        63
  Indexes             112
  View column flows   248
```

---

## Highlights

- **Zero-friction connection resolution.** Point at an Oracle TNS alias (auto-discovers `TNS_ADMIN` / `ORACLE_HOME/network/admin/tnsnames.ora`), an inline `(DESCRIPTION=...)` descriptor, Oracle Easy Connect, PostgreSQL URI / `pg_service.conf`, MSSQL URI / ODBC string, Hive Thrift / Kerberos URI, MySQL `~/.my.cnf`, or a local SQLite/DuckDB file.
- **Broad engine coverage with minimal core footprint.** Core installs with zero compiled database drivers. Install only the drivers you need via optional extras (`oracle`, `postgres`, `mssql`, `mssql-odbc`, `hive`, `mysql`, `snowflake`, `bigquery`, `duckdb`, `clickhouse`, or `all`). SQLite works out of the box.
- **View column-level lineage.** Every harvested `VIEW` and `MATERIALIZED VIEW` is parsed with [sqlglot](https://github.com/tobymao/sqlglot) against the database's own harvested table schemas so `SELECT *` expands accurately and DIRECT (`IDENTITY`, `TRANSFORMATION`, `AGGREGATION`) + INDIRECT (`FILTER`, `JOIN`, `GROUP_BY`, `SORT`, `WINDOW`, `CONDITIONAL`) column flows are extracted automatically.
- **Standards-based output.** Table names follow the [OpenLineage naming](NAMING.md), so every tool that follows it means the same table. Emits `json`, `openlineage` (`ddl.ndjson` + HTTP `emit`), `html`, `mermaid`, `dot`, `csv`, `markdown`, and `sql`.
- **Seamless pairing with `lineage-scanner`.** `lineage-scan scan ./repo --schema ddl-report/ddl.ndjson` resolves `SELECT *` against the real tables and names them as the database does (this needs `lineage-scanner` 0.6 or later; `ddl.sql` and `ddl.csv` work with older versions too, for the columns).
- **Automated multi-database batch crawling & schema drift detection.** Crawl an entire fleet of databases from one YAML/TOML manifest with `${ENV_VAR}` secret expansion, concurrent workers, and per-target fault isolation — and track schema drift between snapshots with `ddl-harvest diff`.
- **Safe by default.** Read-only connections where supported, parameterized catalog queries, `SecretStr` password handling, credential redaction in errors and in harvested DDL and table properties, and XSS-safe HTML output.
- **Clean OOP & extensible plugin architecture.** Hexagonal architecture with `DatabaseCrawler` and `Exporter` strategy ports and Python entry-point plugins (`ddl_harvester.crawlers`, `ddl_harvester.exporters`).

## Supported databases

| Engine | Extra | Driver | Automated connection inputs |
|---|---|---|---|
| **Oracle** | `ddl-harvester[oracle]` | `oracledb` (thin mode) | TNS alias (`tnsnames.ora`), inline `(DESCRIPTION=...)`, `tns://ALIAS`, Easy Connect, `oracle://`, mTLS Wallet |
| **PostgreSQL** | `ddl-harvester[postgres]` | `psycopg` (or `psycopg2`) | `postgresql://`, `postgres://`, `service=<name>` (`pg_service.conf`), libpq key=value |
| **SQL Server / Azure SQL** | `ddl-harvester[mssql]` or `[mssql-odbc]` | `pymssql` or `pyodbc` | `mssql://`, `sqlserver://`, ODBC `Driver={...};Server=...;` (Trusted/Kerberos/Entra) |
| **Apache Hive / Spark Thrift / Impala** | `ddl-harvester[hive]` | `impyla` | `hive://`, `hive+http://`, Kerberos (`GSSAPI`), LDAP, `PLAIN`, `NOSASL`, SSL |
| **MySQL / MariaDB** | `ddl-harvester[mysql]` | `pymysql` | `mysql://`, `mariadb://`, `~/.my.cnf` option groups |
| **SQLite** | *built-in* | stdlib `sqlite3` | `sqlite:///path/to/db.sqlite`, local `.db`/`.sqlite` path |
| **Snowflake** | `ddl-harvester[snowflake]` | `snowflake-connector-python` | `snowflake://user@account/DB?warehouse=...&role=...` |
| **Google BigQuery** | `ddl-harvester[bigquery]` | `google-cloud-bigquery` | `bigquery://project-id/dataset` (Application Default Credentials) |
| **DuckDB** | `ddl-harvester[duckdb]` | `duckdb` | `duckdb:///path/to/file.duckdb`, local `.duckdb` path |
| **ClickHouse** | `ddl-harvester[clickhouse]` | `clickhouse-connect` | `clickhouse://host:8123/database` |

## Install

Requires Python 3.12+ and git. The package is not on PyPI yet, so it is installed from this repository.

```bash
# Core + specific database drivers (recommended)
uv tool install "ddl-harvester[oracle,postgres,mssql,hive] @ git+https://github.com/Mateko/ddl-harvester@v0.1.0"

# Or with pip
pip install "ddl-harvester[oracle,postgres,mssql,hive] @ git+https://github.com/Mateko/ddl-harvester@v0.1.0"

# All supported database drivers
uv tool install "ddl-harvester[all] @ git+https://github.com/Mateko/ddl-harvester@v0.1.0"

# SQLite-only (zero driver dependencies)
uv tool install "ddl-harvester @ git+https://github.com/Mateko/ddl-harvester@v0.1.0"
```

## Usage

### Single database crawl

```bash
# Oracle via TNS alias (auto-discovers $TNS_ADMIN/tnsnames.ora or $ORACLE_HOME/network/admin)
ddl-harvest crawl PROD_DW --user readonly --password-env ORACLE_PASSWORD -o ddl-report

# Oracle via inline TNS descriptor
ddl-harvest crawl "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=ora.corp)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=ORCL)))" \
  --user readonly --password-env ORACLE_PASSWORD

# PostgreSQL via URI or pg_service.conf
ddl-harvest crawl "postgresql://readonly@pg.corp:5432/analytics?sslmode=require" --password-env POSTGRES_PASSWORD
ddl-harvest crawl "service=analytics_prod"

# Microsoft SQL Server via URI or ODBC string
ddl-harvest crawl "mssql://readonly@sql.corp:1433/SalesDB" --password-env MSSQL_PASSWORD
ddl-harvest crawl "Driver={ODBC Driver 18 for SQL Server};Server=sql.corp,1433;Database=SalesDB;Trusted_Connection=yes"

# Apache Hive with Kerberos
ddl-harvest crawl "hive://hive.corp:10000/analytics" --auth KERBEROS

# SQLite (works out of the box) and choose all formats + transpile SQL to PostgreSQL
ddl-harvest crawl ./app.sqlite -f json -f html -f mermaid -f openlineage -f sql --target-dialect postgres -o out/
```

### Automated multi-database batch crawl

See [examples/ddl-harvester.yml](examples/ddl-harvester.yml) for a full template using `${ENV_VAR}` secrets:

```bash
ddl-harvest batch examples/ddl-harvester.yml -o ddl-reports/ --workers 4
```

### Inventory, impact analysis, drift diff, OpenLineage emit & TNS inspection

```bash
# Quick terminal inventory (or --json for scripting)
ddl-harvest inventory ./app.sqlite
ddl-harvest inventory PROD_DW --user readonly --password-env ORACLE_PASSWORD --json

# Impact analysis: what FK child tables and views break if `sales.customers` changes?
ddl-harvest impact ddl-report/ddl.json sales.customers
ddl-harvest impact ddl-report/ddl.json analytics.v_customer_exposure --upstream

# Schema drift between two snapshots
ddl-harvest diff baseline/ddl.json current/ddl.json
ddl-harvest diff baseline/ddl.json current/ddl.json --json
ddl-harvest diff baseline/ddl.json current/ddl.json --exit-code   # for CI: 1 on drift, 2 if parts could not be compared

# Push OpenLineage events to Marquez / DataHub / OpenMetadata
ddl-harvest emit ddl-report/ddl.json --url http://localhost:5000
# ... or all events in one request, to Entitix (OPENLINEAGE_API_KEY holds the token)
ddl-harvest emit ddl-report/ddl.json --batch --url https://entitix.example/api/organizations/1/openlineage

# Inspect discovered Oracle TNS aliases
ddl-harvest tns
ddl-harvest tns /opt/oracle/network/admin/tnsnames.ora

# Inspect supported engines and output formats
ddl-harvest engines
ddl-harvest formats
```

### Python API

```python
from ddl_harvester import harvest

result = harvest(
    "PROD_DW",
    username="readonly",
    password_env="ORACLE_PASSWORD",
    include_schemas=("SALES", "FINANCE"),
)
catalog = result.catalog

for table in catalog.all_tables():
    print(table.qualified_name, table.kind.value, len(table.columns))

for impacted in catalog.downstream("SALES.CUSTOMERS"):
    print("Impacted:", impacted.qualified_name)

result.export("openlineage", "out/ddl.ndjson")
result.export("sql", "out/ddl.sql", target_dialect="postgres")
```

## Incomplete crawls

When a schema cannot be read, the reports are still written, but `crawl`, `inventory` and `batch` exit with 1 and the schema is marked `"complete": false` in `ddl.json`. `diff` does not report tables of such a schema as added or removed. When only a part could not be read, such as the foreign keys, the tables list it in `unread`, and their OpenLineage events say `complete: false`, so that a consumer does not take it as gone.

## Outputs

`ddl.sql` can be run on an empty database: tables come after those they refer to. For PostgreSQL it includes enum types, and triggers with the functions they call. Domains, composite types and extensions are left out, so create those first. With `--target-dialect` for another database, enum types and triggers are left out too.

The default formats are `json`, `html`, `openlineage` and `sql`:

| Format | File | Use |
|---|---|---|
| `json` | `ddl.json` | Full structured metadata catalog; input for `impact`, `diff`, and `emit` |
| `openlineage` | `ddl.ndjson` | OpenLineage 2.0.2 events, one per line: a `DatasetEvent` per table and view (`schema`, `datasetType`, `documentation`, `ownership`, and [`ddl_constraints`](spec/facets/DdlConstraintsDatasetFacet.json): keys, nullability, defaults), a `JobEvent` per view with its `columnLineage`. For [Entitix](https://entitix.tech) (*Import*, format OpenLineage), Marquez, DataHub, OpenMetadata |
| `html` | `ddl.html` | Single-file interactive report: ER & view lineage graph, click-for-impact, searchable tables/columns, copyable DDL |
| `mermaid` | `ddl.mmd` | Mermaid `erDiagram` (renders natively in GitHub / GitLab Markdown) |
| `dot` | `ddl.dot` | Graphviz DOT ER & lineage diagram (`dot -Tsvg ddl.dot -o ddl.svg`) |
| `csv` | `ddl.csv` | `information_schema.columns`-compatible CSV — directly consumable by `lineage-scan --schema ddl.csv` |
| `markdown` | `ddl.md` | Human-readable DDL catalog summary for pull requests and wikis |
| `sql` | `ddl.sql` | Formatted SQL DDL (native or transpiled via `--target-dialect`) — consumable by `lineage-scan --schema ddl.sql` and Entitix SQL DDL import |

### Pairing with `lineage-scanner` & Entitix

1. Harvest live database schemas:
   ```bash
   ddl-harvest crawl PROD_DW --user readonly --password-env ORACLE_PASSWORD -o ddl-report
   ```
2. Feed the exact live schemas into `lineage-scanner` so `SELECT *` in SQL, dbt, and Python resolves against production truth:
   ```bash
   lineage-scan scan ./analytics-repo --schema ddl-report/ddl.ndjson -o lineage-report
   ```
3. Import both `ddl-report/ddl.ndjson` and `lineage-report/lineage.ndjson` into [Entitix](https://entitix.tech) (*Import*, format **OpenLineage**), in either order. Both name a table by its [OpenLineage identity](NAMING.md), so the schema of the database and the lineage of the code meet on one entity. Import a later crawl again: new tables and columns are added, changed ones go on a branch to review.

## Extending with plugins

Add custom database crawlers or output exporters in any third-party package via Python entry points:

```toml
[project.entry-points."ddl_harvester.crawlers"]
teradata = "my_pkg.crawlers:TeradataCrawler"

[project.entry-points."ddl_harvester.exporters"]
avro = "my_pkg.exporters:AvroExporter"
```

## Security

- Credentials are held in Pydantic `SecretStr` values and never included in `repr()`, `str()`, logs, `DatabaseEndpoint.namespace`, or exported files.
- All error messages and diagnostics pass through `ddl_harvester.domain.redaction.redact()`.
- Connections are opened read-only where supported (SQLite `?mode=ro`, PostgreSQL `default_transaction_read_only=on`, DuckDB `read_only=True`, pyodbc `readonly=True`).
- Catalog queries use bind parameters; identifier-only DDL statements (`SHOW CREATE TABLE`, `PRAGMA`) validate and quote identifiers returned directly from the server catalog.
- `--ssl-mode require` encrypts; `verify-ca` and `verify-full` also check the certificate of the server. The CA file goes in the URI: `?sslrootcert=` (PostgreSQL), `?ssl_ca=` (MySQL), `?ca_cert=` (Hive). `pymssql` cannot check certificates, so for SQL Server use ODBC (`mssql+pyodbc://`, extra `mssql-odbc`).
- Batch target names are strictly validated against path traversal.

See [SECURITY.md](SECURITY.md) for reporting vulnerabilities.

## Development

```bash
make install     # uv sync --all-groups
make lint        # ruff check + ruff format --check
make typecheck   # ty check src
make test        # pytest with branch coverage (>=80%)
make test-databases  # crawl throwaway PostgreSQL, MySQL, MariaDB, SQL Server, Oracle and ClickHouse servers (Docker)
make audit       # pip-audit
make check       # lint + typecheck + test
make demo        # generate sample reports in ./ddl-report/
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the hexagonal design and OOP patterns, and [CONTRIBUTING.md](CONTRIBUTING.md) for contribution guidelines.

## License

MIT License — Copyright (c) 2026 Entitix. See [LICENSE](LICENSE).
