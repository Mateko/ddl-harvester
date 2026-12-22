# Dataset naming

One table has one identity, whichever tool found it: a crawl of the database, a scan of the code, a run of Airflow,
Spark or dbt. The identity is the one [OpenLineage](https://openlineage.io/docs/spec/naming/) defines. Nothing here is
specific to a product. [`spec/naming-cases.json`](spec/naming-cases.json) holds the test cases; an implementation
follows this document when it passes them.

## 1. Identity: namespace and name

| Database | Namespace | Name |
|---|---|---|
| PostgreSQL | `postgres://{host}:{port}` | `{database}.{schema}.{table}` |
| Oracle | `oracle://{host}:{port}` | `{service or SID}.{schema}.{table}` |
| SQL Server | `mssql://{host}:{port}` | `{database}.{schema}.{table}` |
| MySQL | `mysql://{host}:{port}` | `{database}.{table}` |
| Hive | `hive://{host}:{port}` | `{database}.{table}` |
| Snowflake | `snowflake://{organization}-{account}` | `{database}.{schema}.{table}` |
| BigQuery | `bigquery` | `{project}.{dataset}.{table}` |

OpenLineage's naming page does not list these, so this is our rule for them:

| Database | Namespace | Name |
|---|---|---|
| MariaDB | `mariadb://{host}:{port}` | `{database}.{table}` |
| ClickHouse | `clickhouse://{host}:{port}` | `{database}.{table}` |
| SQLite, DuckDB | `sqlite://{path}`, `duckdb://{path}` | `{schema}.{table}`, without the implicit schema `main` |

- The host is in lower case. A connection without a port has the default port of its database.
- Each part is spelled as the database stores it: `DWH.SALES.ORDERS` in Oracle, `shop.sales.orders` in PostgreSQL.
- A part is in double quotes only where it needs them: it holds a dot or a quote or, in Snowflake, could not be
  written without them.

## 2. Matching

Names match regardless of case and quotes. Where two known names differ only by case, only the exact spelling matches.

## 3. Incomplete names

Code says `orders` or `sales.orders`, not where the database is. Such a name means the known table that ends with it.
Where several do, it means none of them: it stays as it was written and is reported, never guessed.

## 4. The short name

People read `schema.table`. A part that is all upper case in a database that stores unquoted names that way (Oracle,
Snowflake) is shown in lower case; every other spelling was chosen by someone and stays. The short name is a label,
not an identity.
