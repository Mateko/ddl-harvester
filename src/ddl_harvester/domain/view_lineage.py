"""SQL view & materialized view column-level lineage analyzer powered by sqlglot.

Uses the real table and column schemas already harvested into :class:`DatabaseCatalog`
so ``SELECT *`` expands cleanly across chains of views and emits both DIRECT
(``IDENTITY``, ``TRANSFORMATION``, ``AGGREGATION``) and INDIRECT
(``FILTER``, ``JOIN``, ``GROUP_BY``, ``SORT``, ``WINDOW``, ``CONDITIONAL``) flows.
"""

from __future__ import annotations

import logging
from dataclasses import replace
from pathlib import PurePath
from typing import Any, Final

import sqlglot
from sqlglot import exp
from sqlglot.lineage import lineage as sqlglot_lineage
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import build_scope, traverse_scope

from ddl_harvester.domain.models import (
    DATASET_LEVEL,
    DatabaseCatalog,
    DatabaseEndpoint,
    Diagnostic,
    EngineKind,
    Severity,
    TableObject,
    TransformationType,
    ViewColumnFlow,
    ViewLineage,
)

_log = logging.getLogger(__name__)

_NAVIGATION_WINDOWS: Final = frozenset(
    {"LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE", "ROW_NUMBER", "RANK", "DENSE_RANK"}
)


class ViewLineageAnalyzer:
    """Extracts table- and column-level lineage from views using harvested schemas."""

    def __init__(self, dialect: str | None = None) -> None:
        self._dialect = dialect or None

    def enrich_catalog(self, catalog: DatabaseCatalog) -> DatabaseCatalog:
        """Analyze every view / materialized view in ``catalog`` and attach :class:`ViewLineage` records."""
        dialect = self._dialect or catalog.endpoint.engine.sqlglot_dialect or None
        schema_map = self._build_sqlglot_schema(catalog)
        known_tables = self._known_tables(catalog)

        lineages: list[ViewLineage] = list(catalog.view_lineages)
        existing = {(vl.view_schema.lower(), vl.view_name.lower()) for vl in lineages}
        diagnostics = list(catalog.diagnostics)
        own_names = _own_database_names(catalog.endpoint)
        columns = {
            (t.schema, t.name): {c.name.lower(): c.name for c in t.columns} for t in catalog.all_tables() if t.columns
        }

        for obj in catalog.all_tables():
            if not obj.is_view or not obj.view_sql.strip():
                continue
            if (obj.schema.lower(), obj.name.lower()) in existing:
                continue
            vl, diag = self.analyze_view(
                obj, schema_map=schema_map, known_tables=known_tables, dialect=dialect, own_databases=own_names
            )
            if vl is not None:
                lineages.append(_with_stored_names(vl, columns))
            if diag is not None:
                diagnostics.append(diag)

        return replace(catalog, view_lineages=tuple(lineages), diagnostics=tuple(diagnostics))

    def analyze_view(
        self,
        view: TableObject,
        *,
        schema_map: dict[str, Any],
        known_tables: dict[str, tuple[str, str]],
        dialect: str | None = None,
        own_databases: frozenset[str] = frozenset(),
    ) -> tuple[ViewLineage | None, Diagnostic | None]:
        """Parse ``view.view_sql`` and resolve source tables and column-level flows."""
        effective_dialect = dialect or self._dialect
        parsed = self._parse_query(view.view_sql, dialect=effective_dialect)
        if parsed is None:
            return None, Diagnostic(
                target=view.qualified_name,
                message="Could not parse view SQL for lineage extraction",
                severity=Severity.INFO,
                source="view_lineage",
            )

        external = _mark_other_databases(parsed, own_databases, view.schema)
        cte_names = {cte.alias_or_name.lower() for cte in parsed.find_all(exp.CTE) if cte.alias_or_name}
        # WITH orders AS (SELECT * FROM orders): the inner one is the table.
        real_tables = _tables_by_scope(parsed) if cte_names else set()
        source_tables: list[tuple[str, str]] = []
        seen_sources: set[tuple[str, str]] = set()
        for tbl in parsed.find_all(exp.Table):
            tname = tbl.name
            if not tname or (not tbl.db and tname.lower() in cte_names and id(tbl) not in real_tables):
                continue
            resolved = self._resolve_table(tbl.db, tname, view.schema, known_tables)
            if resolved not in seen_sources and resolved != (view.schema, view.name):
                seen_sources.add(resolved)
                source_tables.append(resolved)

        qualified = self._qualify_query(parsed, schema_map=schema_map, dialect=effective_dialect)
        column_flows: list[ViewColumnFlow] = []
        if isinstance(qualified, exp.Query):
            column_flows.extend(self._direct_flows(qualified, view, schema_map, known_tables, effective_dialect))
            column_flows.extend(self._indirect_dataset_flows(qualified, view, known_tables))

        deduped_flows = tuple(dict.fromkeys(_from_other_database(flow, external) for flow in column_flows))
        elsewhere = tuple(external[s, t] for s, t in source_tables if (s, t) in external)
        source_tables = [source for source in source_tables if source not in external]
        if not source_tables and not elsewhere and not deduped_flows:
            return None, None
        return (
            ViewLineage(
                view_schema=view.schema,
                view_name=view.name,
                source_tables=tuple(source_tables),
                column_flows=deduped_flows,
                external_tables=elsewhere,
            ),
            None,
        )

    def _parse_query(self, sql: str, *, dialect: str | None) -> exp.Expr | None:
        text = sql.strip().rstrip(";")
        for candidate in (dialect, None):
            try:
                expr = sqlglot.parse_one(text, read=candidate)
                if isinstance(expr, exp.Create) and isinstance(expr.expression, exp.Query):
                    return expr.expression
                return expr
            except Exception:  # noqa: BLE001
                _log.debug("sqlglot parse failed with dialect=%s", candidate, exc_info=True)
                continue
        return None

    def _qualify_query(self, expr: exp.Expr, *, schema_map: dict[str, Any], dialect: str | None) -> exp.Expr:
        if not isinstance(expr, exp.Query):
            return expr
        for use_schema in (schema_map, None):
            try:
                return qualify(
                    expr.copy(),
                    schema=use_schema,
                    dialect=dialect,
                    validate_qualify_columns=False,
                    allow_partial_qualification=True,
                )
            except Exception:  # noqa: BLE001
                _log.debug("sqlglot qualify failed with schema=%s", bool(use_schema), exc_info=True)
                continue
        return expr

    def _direct_flows(
        self,
        query: exp.Query,
        view: TableObject,
        schema_map: dict[str, Any],
        known_tables: dict[str, tuple[str, str]],
        dialect: str | None,
    ) -> list[ViewColumnFlow]:
        """What each column of the view is made of. The columns go by position: ``CREATE VIEW v (a, b) AS ...`` renames
        them, and the branches of a ``UNION`` name them as they like."""
        flows: list[ViewColumnFlow] = []
        branches = _branches(query)
        names = [expression.alias_or_name for expression in branches[0].expressions] if branches else []
        if len(view.columns) == len(names):
            names = [column.name for column in view.columns]
        for branch in branches:
            flows.extend(self._branch_flows(branch, names, view, schema_map, known_tables, dialect))
        return flows

    def _branch_flows(
        self,
        query: exp.Select,
        names: list[str],
        view: TableObject,
        schema_map: dict[str, Any],
        known_tables: dict[str, tuple[str, str]],
        dialect: str | None,
    ) -> list[ViewColumnFlow]:
        flows: list[ViewColumnFlow] = []
        alias_map = self._alias_to_table(query, view.schema, known_tables)
        for index, select_expr in enumerate(query.expressions):
            selected = select_expr.alias_or_name
            target_col = names[index] if index < len(names) else selected
            if not target_col or target_col == "*":
                continue
            found_via_lineage = (
                self._trace_column_with_sqlglot(query, selected, view, schema_map, known_tables, dialect)
                if selected
                else []
            )
            if found_via_lineage:
                flows.extend(replace(flow, target_column=target_col) for flow in found_via_lineage)
            else:
                # Fallback: inspect column references directly inside the projection expression.
                trans = self._classify_projection(select_expr)
                for col in select_expr.find_all(exp.Column):
                    src_tbl = alias_map.get(col.table.lower()) if col.table else self._single_source(alias_map)
                    if src_tbl is not None and col.name:
                        flows.append(ViewColumnFlow(src_tbl[0], src_tbl[1], col.name, target_col, trans))
        return flows

    def _trace_column_with_sqlglot(
        self,
        query: exp.Query,
        target_col: str,
        view: TableObject,
        schema_map: dict[str, Any],
        known_tables: dict[str, tuple[str, str]],
        dialect: str | None,
    ) -> list[ViewColumnFlow]:
        try:
            node = sqlglot_lineage(target_col, query, schema=schema_map, dialect=dialect)
        except Exception:  # noqa: BLE001
            return []

        flows: list[ViewColumnFlow] = []
        root_trans = self._classify_projection(node.expression)
        for leaf in node.walk():
            if leaf.downstream:
                continue
            if not isinstance(leaf.source, exp.Table):
                continue
            col_name = _unquote(leaf.name.rsplit(".", 1)[-1])
            if not col_name or col_name == "*":
                continue
            resolved = self._resolve_table(leaf.source.db, leaf.source.name, view.schema, known_tables)
            if resolved == (view.schema, view.name):
                continue
            trans = self._classify_leaf_path(node.expression, col_name, default=root_trans)
            flows.append(ViewColumnFlow(resolved[0], resolved[1], col_name, target_col, trans))
        return flows

    def _indirect_dataset_flows(
        self, query: exp.Query, view: TableObject, known_tables: dict[str, tuple[str, str]]
    ) -> list[ViewColumnFlow]:
        flows: list[ViewColumnFlow] = []
        root_scope = build_scope(query)
        if root_scope is None:
            return flows
        for scope in root_scope.traverse():
            alias_map: dict[str, tuple[str, str]] = {}
            for alias, source in scope.sources.items():
                if isinstance(source, exp.Table) and source.name:
                    alias_map[alias.lower()] = self._resolve_table(source.db, source.name, view.schema, known_tables)
            expr = scope.expression
            clause_specs: tuple[tuple[exp.Expr | None, TransformationType], ...] = (
                (expr.args.get("where"), TransformationType.FILTER),
                (expr.args.get("having"), TransformationType.FILTER),
                (expr.args.get("qualify"), TransformationType.FILTER),
                (expr.args.get("group"), TransformationType.GROUP_BY),
                (expr.args.get("order"), TransformationType.SORT),
            )
            for clause, trans in clause_specs:
                if clause is None:
                    continue
                for col in clause.find_all(exp.Column):
                    src = alias_map.get(col.table.lower()) if col.table else self._single_source(alias_map)
                    if src is not None and col.name:
                        flows.append(ViewColumnFlow(src[0], src[1], col.name, DATASET_LEVEL, trans))
            for join in expr.args.get("joins") or ():
                on_clause = join.args.get("on")
                if on_clause is None:
                    continue
                for col in on_clause.find_all(exp.Column):
                    src = alias_map.get(col.table.lower()) if col.table else self._single_source(alias_map)
                    if src is not None and col.name:
                        flows.append(ViewColumnFlow(src[0], src[1], col.name, DATASET_LEVEL, TransformationType.JOIN))
        return flows

    @staticmethod
    def _classify_projection(expr: exp.Expr) -> TransformationType:
        inner = expr.this if isinstance(expr, exp.Alias) else expr
        if isinstance(inner, exp.Column):
            return TransformationType.IDENTITY
        for agg in inner.find_all(exp.AggFunc):
            if agg.sql_name().upper() not in _NAVIGATION_WINDOWS:
                return TransformationType.AGGREGATION
        if inner.find(exp.Window) is not None:
            return TransformationType.WINDOW
        return TransformationType.TRANSFORMATION

    @staticmethod
    def _classify_leaf_path(root_expr: exp.Expr, col_name: str, *, default: TransformationType) -> TransformationType:
        inner = root_expr.this if isinstance(root_expr, exp.Alias) else root_expr
        occurrences = [c for c in inner.find_all(exp.Column) if c.name.lower() == col_name.lower()]
        if not occurrences:
            return default
        if all(_inside_case_condition(c) for c in occurrences):
            return TransformationType.CONDITIONAL
        if all(_inside_window_spec(c) for c in occurrences):
            return TransformationType.WINDOW
        return default

    @staticmethod
    def _build_sqlglot_schema(catalog: DatabaseCatalog) -> dict[str, Any]:
        schema: dict[str, Any] = {}
        for schema_obj in catalog.schemas:
            bucket: dict[str, dict[str, str]] = {}
            for table in schema_obj.tables:
                cols = {col.name: (col.data_type or "UNKNOWN") for col in table.columns}
                if cols:
                    bucket[table.name] = cols
            if bucket:
                schema[schema_obj.name] = bucket
        return schema

    @staticmethod
    def _known_tables(catalog: DatabaseCatalog) -> dict[str, tuple[str, str]]:
        mapping: dict[str, tuple[str, str]] = {}
        counts: dict[str, int] = {}
        for obj in catalog.all_tables():
            mapping[obj.qualified_name.lower()] = (obj.schema, obj.name)
            counts[obj.name.lower()] = counts.get(obj.name.lower(), 0) + 1
        for obj in catalog.all_tables():
            if counts.get(obj.name.lower()) == 1:
                mapping.setdefault(obj.name.lower(), (obj.schema, obj.name))
        return mapping

    @staticmethod
    def _resolve_table(
        db: str, name: str, default_schema: str, known_tables: dict[str, tuple[str, str]]
    ) -> tuple[str, str]:
        if db:
            found = known_tables.get(f"{db}.{name}".lower())
            return found if found is not None else (db, name)
        if default_schema:
            found = known_tables.get(f"{default_schema}.{name}".lower())
            if found is not None:
                return found
        found = known_tables.get(name.lower())
        return found if found is not None else (default_schema, name)

    def _alias_to_table(
        self, query: exp.Query, default_schema: str, known_tables: dict[str, tuple[str, str]]
    ) -> dict[str, tuple[str, str]]:
        mapping: dict[str, tuple[str, str]] = {}
        for tbl in query.find_all(exp.Table):
            if not tbl.name:
                continue
            resolved = self._resolve_table(tbl.db, tbl.name, default_schema, known_tables)
            alias = (tbl.alias or tbl.name).lower()
            mapping[alias] = resolved
            mapping[tbl.name.lower()] = resolved
        return mapping

    @staticmethod
    def _single_source(alias_map: dict[str, tuple[str, str]]) -> tuple[str, str] | None:
        unique = set(alias_map.values())
        return next(iter(unique)) if len(unique) == 1 else None


def _branches(query: exp.Expr) -> list[exp.Select]:
    """The ``SELECT``s whose rows the query returns: each side of a ``UNION``, the first one of an ``EXCEPT``."""
    if isinstance(query, exp.Subquery):
        return _branches(query.this)
    if isinstance(query, exp.Select):
        return [query]
    if not isinstance(query, exp.SetOperation):
        return []
    found = _branches(query.this)
    if not isinstance(query, exp.Except):
        found += _branches(query.expression)
    ctes = query.args.get("with_") or query.args.get("with")
    if ctes is None:
        return found
    shared = []
    for branch in found:  # WITH stands before the whole UNION
        own = branch.copy()
        for cte in reversed(ctes.expressions):
            own = own.with_(cte.alias, as_=cte.this.copy(), append=True, copy=False)
        shared.append(own)
    return shared


def _tables_by_scope(query: exp.Expr) -> set[int]:
    """The ``id`` of every table node that is a table, and not the name of a ``WITH`` query."""
    try:
        scopes = traverse_scope(query)
    except Exception:  # noqa: BLE001
        _log.debug("sqlglot found no scopes", exc_info=True)
        return set()
    return {id(source) for scope in scopes for source in scope.sources.values() if isinstance(source, exp.Table)}


def _own_database_names(endpoint: DatabaseEndpoint) -> frozenset[str]:
    """What the crawled database is called in a three-part name; empty when that is not known."""
    if endpoint.engine is EngineKind.BIGQUERY:
        name = endpoint.host or ""
    elif endpoint.engine is EngineKind.DUCKDB:
        name = PurePath(endpoint.database).stem if endpoint.database != ":memory:" else "memory"
    else:
        name = endpoint.catalog_name
    return frozenset({name.lower()}) if name else frozenset()


def _mark_other_databases(
    query: exp.Expr, own: frozenset[str], default_schema: str
) -> dict[tuple[str, str], tuple[str, str, str]]:
    """Give tables of other databases a schema of their own, so that no table of this one is taken for them.

    Returns what the marked ``(schema, table)`` stand for: ``(database, schema, table)``.
    """
    external: dict[tuple[str, str], tuple[str, str, str]] = {}
    for table in query.find_all(exp.Table):
        database = table.catalog
        if not database:
            continue
        if own and database.lower() not in own:
            schema = table.db or default_schema
            marker = f"{database}\x1f{schema}".lower()
            table.set("db", exp.to_identifier(marker, quoted=True))
            external[marker, table.name] = (database, schema, table.name)
            external[marker, table.name.lower()] = (database, schema, table.name)
            external[marker, table.name.upper()] = (database, schema, table.name)
        table.set("catalog", None)
    return external


def _from_other_database(flow: ViewColumnFlow, external: dict[tuple[str, str], tuple[str, str, str]]) -> ViewColumnFlow:
    found = external.get((flow.source_schema, flow.source_table)) or external.get(
        (flow.source_schema.lower(), flow.source_table)
    )
    if found is None:
        return flow
    return replace(flow, source_database=found[0], source_schema=found[1], source_table=found[2])


def _with_stored_names(lineage: ViewLineage, columns: dict[tuple[str, str], dict[str, str]]) -> ViewLineage:
    """The lineage with columns spelled as the catalog has them: the parser folds their case."""

    def stored(schema: str, table: str, column: str) -> str:
        return columns.get((schema, table), {}).get(column.lower(), column)

    flows = (
        replace(
            flow,
            source_column=flow.source_column
            if flow.source_database
            else stored(flow.source_schema, flow.source_table, flow.source_column),
            target_column=stored(lineage.view_schema, lineage.view_name, flow.target_column),
        )
        for flow in lineage.column_flows
    )
    return replace(lineage, column_flows=tuple(dict.fromkeys(flows)))


def _unquote(identifier: str) -> str:
    text = identifier.strip()
    if len(text) >= 2 and (
        (text[0] == '"' and text[-1] == '"')
        or (text[0] == "`" and text[-1] == "`")
        or (text[0] == "[" and text[-1] == "]")
    ):
        return text[1:-1]
    return text


def _inside_case_condition(col: exp.Column) -> bool:
    parent = col.parent
    while parent is not None:
        if isinstance(parent, exp.If):
            return col is parent.this or any(col is node for node in parent.this.walk())
        parent = parent.parent
    return False


def _inside_window_spec(col: exp.Column) -> bool:
    parent = col.parent
    while parent is not None:
        if isinstance(parent, exp.Window):
            val = parent.this
            return val is not None and not any(col is node for node in val.walk())
        parent = parent.parent
    return False
