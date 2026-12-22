# Changelog

## Unreleased

- Snowflake: primary, unique and foreign keys are read. Where some may be missing (more than 10 000, or a foreign key
  to another database), the tables say so in `unread`.
- BigQuery: the type of a record lists its nested fields, such as `ARRAY<STRUCT<sku STRING, qty INTEGER>>`, and `FLOAT`
  is `FLOAT64`, as in SQL. A `diff` with a snapshot of 0.1.0 reports these columns as changed once.
- PostgreSQL: `ddl.sql` creates enum types, and triggers with the functions they call.

## 0.1.0 (2026-12-22)

First release: crawlers for ten database engines, view column lineage, eight export formats including OpenLineage, batch
crawls and schema drift.
