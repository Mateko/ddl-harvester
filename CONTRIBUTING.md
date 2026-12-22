# Contributing to ddl-harvester

Thank you for contributing! `ddl-harvester` is open-source software maintained by [Entitix](https://entitix.tech).

## Local Development Setup

```bash
git clone https://github.com/Mateko/ddl-harvester.git
cd ddl-harvester
make install
make check
```

## Code Quality Standards

- **Tooling**: Managed with `uv`, formatted and linted with `ruff`, strictly type-checked with `ty`, tested with `pytest` (minimum 80% branch coverage).
- **OOP & Clean Architecture**: Keep `domain/` free of database drivers and presentation dependencies. Implement new database engines as subclasses of `DatabaseCrawler` or `SqlCrawler` in `src/ddl_harvester/crawlers/` and register them in `crawlers/registry.py`.
- **SQL & Security Hygiene**:
  - Always use parameterized queries for catalog filtering.
  - Quote dynamic identifiers with `quote_identifier()` strictly from server catalog results.
  - Open database connections in read-only mode whenever the driver supports it.
  - Never print or log passwords; wrap connection errors with `safe_error_message()`.
- **Testing**: Write unit tests using injectable fake connections (see `tests/unit/test_crawlers.py`) and, for anything a crawler queries, a check in `tests/integration/test_real_databases.py`, which runs against real servers (`make test-databases`, or `scripts/test-databases.sh mysql` for one). Run `make check` before opening a pull request.
