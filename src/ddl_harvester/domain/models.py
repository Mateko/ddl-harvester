"""Core immutable domain models for harvested database schemas, DDL, and view lineage.

Every type here is a frozen, slotted dataclass with zero dependency on any database
driver or presentation layer.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import Final

import networkx as nx

from ddl_harvester.domain.naming import dataset_name, dataset_namespace


class EngineKind(StrEnum):
    """Supported relational and analytical database engines."""

    ORACLE = "oracle"
    POSTGRESQL = "postgresql"
    MSSQL = "mssql"
    HIVE = "hive"
    MYSQL = "mysql"
    MARIADB = "mariadb"
    SQLITE = "sqlite"
    SNOWFLAKE = "snowflake"
    BIGQUERY = "bigquery"
    DUCKDB = "duckdb"
    CLICKHOUSE = "clickhouse"
    DATABRICKS = "databricks"
    CUSTOM = "custom"

    @property
    def sqlglot_dialect(self) -> str:
        """Closest sqlglot dialect identifier for parsing and transpiling DDL/views."""
        return _SQLGLOT_DIALECTS.get(self, "")

    @property
    def uri_scheme(self) -> str:
        """Canonical OpenLineage URI scheme for this engine."""
        return _URI_SCHEMES.get(self, self.value)


_SQLGLOT_DIALECTS: Final[dict[EngineKind, str]] = {
    EngineKind.ORACLE: "oracle",
    EngineKind.POSTGRESQL: "postgres",
    EngineKind.MSSQL: "tsql",
    EngineKind.HIVE: "hive",
    EngineKind.MYSQL: "mysql",
    EngineKind.MARIADB: "mysql",
    EngineKind.SQLITE: "sqlite",
    EngineKind.SNOWFLAKE: "snowflake",
    EngineKind.BIGQUERY: "bigquery",
    EngineKind.DUCKDB: "duckdb",
    EngineKind.CLICKHOUSE: "clickhouse",
    EngineKind.DATABRICKS: "databricks",
}

_URI_SCHEMES: Final[dict[EngineKind, str]] = {
    EngineKind.POSTGRESQL: "postgres",
    EngineKind.ORACLE: "oracle",
    EngineKind.MSSQL: "mssql",
    EngineKind.HIVE: "hive",
    EngineKind.MYSQL: "mysql",
    EngineKind.MARIADB: "mariadb",
    EngineKind.SQLITE: "sqlite",
    EngineKind.SNOWFLAKE: "snowflake",
    EngineKind.BIGQUERY: "bigquery",
    EngineKind.DUCKDB: "duckdb",
    EngineKind.CLICKHOUSE: "clickhouse",
    EngineKind.DATABRICKS: "databricks",
}


class ObjectKind(StrEnum):
    """Kind of database catalog object."""

    TABLE = "table"
    VIEW = "view"
    MATERIALIZED_VIEW = "materialized_view"
    EXTERNAL_TABLE = "external_table"
    FOREIGN_TABLE = "foreign_table"
    PARTITIONED_TABLE = "partitioned_table"
    TEMP_TABLE = "temp_table"
    SYNONYM = "synonym"
    DB_LINK = "db_link"

    @property
    def is_view(self) -> bool:
        return self in (ObjectKind.VIEW, ObjectKind.MATERIALIZED_VIEW)

    @property
    def is_table(self) -> bool:
        return self in (
            ObjectKind.TABLE,
            ObjectKind.EXTERNAL_TABLE,
            ObjectKind.FOREIGN_TABLE,
            ObjectKind.PARTITIONED_TABLE,
            ObjectKind.TEMP_TABLE,
        )


class ConstraintKind(StrEnum):
    PRIMARY_KEY = "primary_key"
    FOREIGN_KEY = "foreign_key"
    UNIQUE = "unique"
    CHECK = "check"
    NOT_NULL = "not_null"


class Severity(StrEnum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"


class TransformationType(StrEnum):
    """OpenLineage column lineage transformation subtypes (aligned with lineage-scanner)."""

    IDENTITY = "IDENTITY"
    TRANSFORMATION = "TRANSFORMATION"
    AGGREGATION = "AGGREGATION"
    JOIN = "JOIN"
    GROUP_BY = "GROUP_BY"
    FILTER = "FILTER"
    SORT = "SORT"
    WINDOW = "WINDOW"
    CONDITIONAL = "CONDITIONAL"

    @property
    def is_indirect(self) -> bool:
        return self not in _DIRECT_TRANSFORMATIONS

    @property
    def lineage_type(self) -> str:
        return "INDIRECT" if self.is_indirect else "DIRECT"


_DIRECT_TRANSFORMATIONS: Final = frozenset(
    {TransformationType.IDENTITY, TransformationType.TRANSFORMATION, TransformationType.AGGREGATION}
)

DATASET_LEVEL: Final = ""
"""``target_column`` value for dataset-wide INDIRECT lineage (WHERE/JOIN/GROUP BY/ORDER BY)."""


KEYS: Final = "primary keys"
REFERENCES: Final = "foreign keys"
UNIQUES: Final = "unique constraints"
CHECKS: Final = "check constraints"
INDEXES: Final = "indexes"
CONSTRAINTS: Final = frozenset({KEYS, REFERENCES, UNIQUES, CHECKS})


@dataclass(frozen=True, slots=True)
class Column:
    """Column metadata harvested from a database catalog."""

    name: str
    data_type: str
    ordinal_position: int = 0
    nullable: bool = True
    primary_key: bool = False
    unique: bool = False
    default: str = ""
    comment: str = ""
    is_partition_key: bool = False
    is_identity: bool = False
    is_generated: bool = False
    character_maximum_length: int | None = None
    numeric_precision: int | None = None
    numeric_scale: int | None = None
    generation_expression: str = ""
    """What a generated column is computed from; such a column has no default."""


@dataclass(frozen=True, slots=True)
class ForeignKey:
    """Referential integrity constraint linking columns of one table to another."""

    name: str
    columns: tuple[str, ...]
    referenced_schema: str
    referenced_table: str
    referenced_columns: tuple[str, ...]
    on_delete: str = ""
    on_update: str = ""

    @property
    def referenced_qualified_name(self) -> str:
        return f"{self.referenced_schema}.{self.referenced_table}" if self.referenced_schema else self.referenced_table


@dataclass(frozen=True, slots=True)
class UniqueConstraint:
    name: str
    columns: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CheckConstraint:
    name: str
    expression: str


@dataclass(frozen=True, slots=True)
class Index:
    name: str
    columns: tuple[str, ...]
    unique: bool = False
    index_type: str = ""
    filter_condition: str = ""
    has_expressions: bool = False
    """Some of ``columns`` are expressions, such as ``lower(email)``."""
    definition: str = ""
    """The statement that creates the index, where the database gives it."""


@dataclass(frozen=True, slots=True)
class PartitionInfo:
    strategy: str
    columns: tuple[str, ...] = ()
    partition_count: int = 0
    expression: str = ""


@dataclass(frozen=True, slots=True)
class Trigger:
    name: str
    timing: str = ""
    events: tuple[str, ...] = ()
    definition: str = ""
    function_ddl: str = ""
    """The statement that creates the function the trigger calls, where that is an object of its own."""
    enabled: bool = True


@dataclass(frozen=True, slots=True)
class EnumType:
    """A type with a fixed list of values that columns of the schema can have."""

    schema: str
    name: str
    values: tuple[str, ...] = ()
    comment: str = ""


@dataclass(frozen=True, slots=True)
class Sequence:
    schema: str
    name: str
    data_type: str = ""
    start_value: int | None = None
    increment_by: int | None = None
    min_value: int | None = None
    max_value: int | None = None
    cycle: bool = False

    @property
    def qualified_name(self) -> str:
        return f"{self.schema}.{self.name}" if self.schema else self.name


@dataclass(frozen=True, slots=True)
class TableObject:
    """A table, view, materialized view, external table, or database link."""

    schema: str
    name: str
    kind: ObjectKind = ObjectKind.TABLE
    columns: tuple[Column, ...] = ()
    primary_key: tuple[str, ...] = ()
    foreign_keys: tuple[ForeignKey, ...] = ()
    unique_constraints: tuple[UniqueConstraint, ...] = ()
    check_constraints: tuple[CheckConstraint, ...] = ()
    indexes: tuple[Index, ...] = ()
    triggers: tuple[Trigger, ...] = ()
    partitioning: PartitionInfo | None = None
    comment: str = ""
    ddl: str = ""
    view_sql: str = ""
    storage_location: str = ""
    storage_format: str = ""
    row_count_estimate: int | None = None
    owner: str = ""
    properties: tuple[tuple[str, str], ...] = ()
    unread: tuple[str, ...] = ()
    """What could not be read of the table (see ``KEYS`` and others): it may have some all the same."""

    @property
    def qualified_name(self) -> str:
        return f"{self.schema}.{self.name}" if self.schema else self.name

    @property
    def is_view(self) -> bool:
        return self.kind.is_view

    def column_map(self) -> dict[str, Column]:
        return {col.name: col for col in self.columns}

    def foreign_key_target(self, column_name: str) -> str:
        """Return ``schema.table.column`` if ``column_name`` participates in a foreign key, else ``""``."""
        for fk in self.foreign_keys:
            for src, ref in zip(fk.columns, fk.referenced_columns, strict=False):
                if src.lower() == column_name.lower():
                    return f"{fk.referenced_qualified_name}.{ref}"
        return ""


@dataclass(frozen=True, slots=True)
class SchemaObject:
    """Database schema / namespace containing tables, views, and sequences."""

    name: str
    owner: str = ""
    comment: str = ""
    tables: tuple[TableObject, ...] = ()
    sequences: tuple[Sequence, ...] = ()
    enums: tuple[EnumType, ...] = ()
    complete: bool = True
    """``False`` when tables of the schema may be missing here: reading it failed or was cut short."""


@dataclass(frozen=True, slots=True)
class ViewColumnFlow:
    """Column-level dependency inside a view or materialized view."""

    source_schema: str
    source_table: str
    source_column: str
    target_column: str = DATASET_LEVEL
    transformation: TransformationType = TransformationType.IDENTITY
    source_database: str = ""
    """Set when the source is in another database of the server."""

    @property
    def source_qualified_table(self) -> str:
        return ".".join(p for p in (self.source_database, self.source_schema, self.source_table) if p)

    @property
    def is_dataset_level(self) -> bool:
        return self.target_column == DATASET_LEVEL


@dataclass(frozen=True, slots=True)
class ViewLineage:
    """Resolved table- and column-level lineage of a single view / materialized view."""

    view_schema: str
    view_name: str
    source_tables: tuple[tuple[str, str], ...] = ()
    column_flows: tuple[ViewColumnFlow, ...] = ()
    external_tables: tuple[tuple[str, str, str], ...] = ()
    """``(database, schema, table)`` of the sources in other databases of the server."""

    @property
    def view_qualified_name(self) -> str:
        return f"{self.view_schema}.{self.view_name}" if self.view_schema else self.view_name


@dataclass(frozen=True, slots=True)
class DatabaseEndpoint:
    """Credential-free identity of a crawled database instance."""

    engine: EngineKind
    host: str | None = None
    port: int | None = None
    database: str = ""
    service_name: str = ""
    server_version: str = ""

    @property
    def namespace(self) -> str:
        """OpenLineage dataset namespace: the server (never a username or password), see ``NAMING.md``."""
        return dataset_namespace(self.engine.uri_scheme, host=self.host, port=self.port, database=self.database)

    @property
    def catalog_name(self) -> str:
        """The database the schemas are in: the first part of dataset names, where the engine has that level."""
        return self.service_name or self.database

    @property
    def label(self) -> str:
        """The database as people read it: its server and name."""
        scheme = self.engine.uri_scheme
        if self.engine in (EngineKind.SQLITE, EngineKind.DUCKDB):
            return self.namespace
        authority = self.host or ""
        if authority and self.port is not None:
            authority = f"{authority}:{self.port}"
        location = "/".join(part for part in (authority, self.catalog_name) if part)
        return f"{scheme}://{location}" if location else scheme

    def dataset_name(self, schema: str, table: str, *, database: str = "") -> str:
        """OpenLineage dataset name of a table (in another ``database`` of the server), see ``NAMING.md``."""
        return dataset_name(self.engine.uri_scheme, table, schema=schema, database=database or self.catalog_name)


@dataclass(frozen=True, slots=True)
class Diagnostic:
    """Non-fatal warning, info note, or per-object error collected during crawling."""

    target: str
    message: str
    severity: Severity = Severity.WARNING
    source: str = ""


@dataclass(frozen=True, slots=True)
class CatalogStats:
    """Summary metrics for a :class:`DatabaseCatalog`."""

    schemas: int
    tables: int
    views: int
    materialized_views: int
    external_tables: int
    columns: int
    foreign_keys: int
    indexes: int
    sequences: int
    triggers: int
    view_lineages: int
    column_mappings: int
    diagnostics: int
    objects_by_kind: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ColumnDrift:
    """Detected change on a single column between two catalog snapshots."""

    column: str
    old_type: str
    new_type: str
    old_nullable: bool
    new_nullable: bool
    old_primary_key: bool
    new_primary_key: bool
    old_default: str = ""
    new_default: str = ""


@dataclass(frozen=True, slots=True)
class TableDrift:
    """Detected structural changes on a table or view between two snapshots."""

    table: str
    added_columns: tuple[str, ...] = ()
    removed_columns: tuple[str, ...] = ()
    modified_columns: tuple[ColumnDrift, ...] = ()
    kind_changed: tuple[str, str] | None = None
    other_changes: tuple[str, ...] = ()
    """What changed besides the columns: constraints, indexes, the query of a view."""


@dataclass(frozen=True, slots=True)
class CatalogDiff:
    """Schema drift summary comparing an older catalog against a newer one."""

    added_tables: tuple[str, ...] = ()
    removed_tables: tuple[str, ...] = ()
    modified_tables: tuple[TableDrift, ...] = ()
    incomplete_schemas: tuple[str, ...] = ()
    """Schemas one of the snapshots holds only in part: a table that is missing there is not reported."""

    @property
    def has_changes(self) -> bool:
        return bool(self.added_tables or self.removed_tables or self.modified_tables)


@dataclass(frozen=True, slots=True)
class DatabaseCatalog:
    """Immutable aggregate of every schema, table, view, constraint, DDL, and view lineage crawled."""

    endpoint: DatabaseEndpoint
    schemas: tuple[SchemaObject, ...] = ()
    view_lineages: tuple[ViewLineage, ...] = ()
    diagnostics: tuple[Diagnostic, ...] = ()

    def all_tables(self) -> Iterator[TableObject]:
        for schema in self.schemas:
            yield from schema.tables

    def incomplete_schemas(self) -> frozenset[str]:
        return frozenset(s.name for s in self.schemas if not s.complete)

    def table_index(self) -> dict[str, TableObject]:
        return {table.qualified_name: table for table in self.all_tables()}

    def find_table(self, query: str) -> TableObject | None:
        """Locate a table/view by exact name, case-insensitive qualified name, or unique unqualified suffix."""
        tables = list(self.all_tables())
        for table in tables:
            if table.qualified_name == query:
                return table
        lowered = query.lower()
        for table in tables:
            if table.qualified_name.lower() == lowered:
                return table
        suffix_matches = [t for t in tables if t.name.lower() == lowered]
        if len(suffix_matches) == 1:
            return suffix_matches[0]
        return None

    def stats(self) -> CatalogStats:
        by_kind: dict[str, int] = {}
        tables = views = matviews = ext_tables = columns = fks = indexes = triggers = 0
        sequences = sum(len(s.sequences) for s in self.schemas)
        for obj in self.all_tables():
            by_kind[obj.kind.value] = by_kind.get(obj.kind.value, 0) + 1
            if obj.kind is ObjectKind.VIEW:
                views += 1
            elif obj.kind is ObjectKind.MATERIALIZED_VIEW:
                matviews += 1
            elif obj.kind is ObjectKind.EXTERNAL_TABLE:
                ext_tables += 1
                tables += 1
            elif obj.kind.is_table:
                tables += 1
            columns += len(obj.columns)
            fks += len(obj.foreign_keys)
            indexes += len(obj.indexes)
            triggers += len(obj.triggers)
        col_mappings = sum(len(vl.column_flows) for vl in self.view_lineages)
        return CatalogStats(
            schemas=len(self.schemas),
            tables=tables,
            views=views,
            materialized_views=matviews,
            external_tables=ext_tables,
            columns=columns,
            foreign_keys=fks,
            indexes=indexes,
            sequences=sequences,
            triggers=triggers,
            view_lineages=len(self.view_lineages),
            column_mappings=col_mappings,
            diagnostics=len(self.diagnostics),
            objects_by_kind=dict(sorted(by_kind.items())),
        )

    def dependency_graph(self) -> nx.DiGraph:
        """Directed graph where ``parent -> dependent`` captures both FK references and view derivations."""
        graph: nx.DiGraph = nx.DiGraph()
        lookup: dict[str, str] = {}
        unqualified: dict[str, list[str]] = {}
        for obj in self.all_tables():
            qname = obj.qualified_name
            graph.add_node(qname, kind=obj.kind.value)
            lookup[qname.lower()] = qname
            unqualified.setdefault(obj.name.lower(), []).append(qname)

        def resolve(schema: str, table: str) -> str | None:
            if schema:
                found = lookup.get(f"{schema}.{table}".lower())
                if found:
                    return found
            candidates = unqualified.get(table.lower(), [])
            return candidates[0] if len(candidates) == 1 else None

        for obj in self.all_tables():
            child = obj.qualified_name
            for fk in obj.foreign_keys:
                parent = resolve(fk.referenced_schema, fk.referenced_table)
                if parent and parent != child:
                    graph.add_edge(parent, child, relation="foreign_key", name=fk.name)

        for vl in self.view_lineages:
            target = resolve(vl.view_schema, vl.view_name)
            if not target:
                continue
            for src_schema, src_table in vl.source_tables:
                parent = resolve(src_schema, src_table)
                if parent and parent != target:
                    graph.add_edge(parent, target, relation="view")
        return graph

    def downstream(self, table_query: str, max_depth: int | None = None) -> list[TableObject]:
        """All tables and views that depend on ``table_query`` (impact analysis)."""
        return self._traverse(table_query, reverse=False, max_depth=max_depth)

    def upstream(self, table_query: str, max_depth: int | None = None) -> list[TableObject]:
        """All tables and views that ``table_query`` depends on."""
        return self._traverse(table_query, reverse=True, max_depth=max_depth)

    def _traverse(self, table_query: str, *, reverse: bool, max_depth: int | None) -> list[TableObject]:
        start = self.find_table(table_query)
        if start is None:
            return []
        graph = self.dependency_graph()
        index = self.table_index()
        start_id = start.qualified_name
        if start_id not in graph:
            return []
        visited: list[TableObject] = []
        seen = {start_id}
        queue: deque[tuple[str, int]] = deque([(start_id, 0)])
        while queue:
            current, depth = queue.popleft()
            if max_depth is not None and depth >= max_depth:
                continue
            neighbors = graph.predecessors(current) if reverse else graph.successors(current)
            for nxt in sorted(neighbors):
                if nxt not in seen:
                    seen.add(nxt)
                    if nxt in index:
                        visited.append(index[nxt])
                    queue.append((nxt, depth + 1))
        return visited

    def diff(self, newer: DatabaseCatalog) -> CatalogDiff:
        """Compute structural schema drift from ``self`` (older) to ``newer``."""
        old_tables = self.table_index()
        new_tables = newer.table_index()
        old_partial, new_partial = self.incomplete_schemas(), newer.incomplete_schemas()
        added = tuple(sorted(q for q in set(new_tables) - set(old_tables) if new_tables[q].schema not in old_partial))
        removed = tuple(sorted(q for q in set(old_tables) - set(new_tables) if old_tables[q].schema not in new_partial))
        modified: list[TableDrift] = []
        for qname in sorted(set(old_tables) & set(new_tables)):
            old_t, new_t = old_tables[qname], new_tables[qname]
            old_cols = old_t.column_map()
            new_cols = new_t.column_map()
            added_cols = tuple(sorted(set(new_cols) - set(old_cols)))
            removed_cols = tuple(sorted(set(old_cols) - set(new_cols)))
            mod_cols: list[ColumnDrift] = []
            for cname in sorted(set(old_cols) & set(new_cols)):
                oc, nc = old_cols[cname], new_cols[cname]
                keys_read = KEYS not in (*old_t.unread, *new_t.unread)
                new_key = nc.primary_key if keys_read else oc.primary_key
                old_default = oc.default or oc.generation_expression
                new_default = nc.default or nc.generation_expression
                if (oc.data_type, oc.nullable, oc.primary_key, old_default) != (
                    nc.data_type,
                    nc.nullable,
                    new_key,
                    new_default,
                ):
                    mod_cols.append(
                        ColumnDrift(
                            column=cname,
                            old_type=oc.data_type,
                            new_type=nc.data_type,
                            old_nullable=oc.nullable,
                            new_nullable=nc.nullable,
                            old_primary_key=oc.primary_key,
                            new_primary_key=new_key,
                            old_default=old_default,
                            new_default=new_default,
                        )
                    )
            kind_changed = (old_t.kind.value, new_t.kind.value) if old_t.kind != new_t.kind else None
            other = _other_changes(old_t, new_t)
            if added_cols or removed_cols or mod_cols or kind_changed or other:
                modified.append(
                    TableDrift(
                        table=qname,
                        added_columns=added_cols,
                        removed_columns=removed_cols,
                        modified_columns=tuple(mod_cols),
                        kind_changed=kind_changed,
                        other_changes=other,
                    )
                )
        return CatalogDiff(
            added_tables=added,
            removed_tables=removed,
            modified_tables=tuple(modified),
            incomplete_schemas=tuple(sorted(old_partial | new_partial)),
        )


def _other_changes(old: TableObject, new: TableObject) -> tuple[str, ...]:
    """The constraints and indexes one of the tables lacks, and whether the query of the view differs."""

    unread = {*old.unread, *new.unread}

    def described(table: TableObject) -> list[str]:
        if unread & CONSTRAINTS or INDEXES in unread:
            table = replace(
                table,
                foreign_keys=() if REFERENCES in unread else table.foreign_keys,
                unique_constraints=() if UNIQUES in unread else table.unique_constraints,
                check_constraints=() if CHECKS in unread else table.check_constraints,
                indexes=() if INDEXES in unread else table.indexes,
            )
        found = [
            f"foreign key ({', '.join(fk.columns)}) -> {fk.referenced_qualified_name}"
            f"({', '.join(fk.referenced_columns)})"
            + (f" on delete {fk.on_delete.lower()}" if fk.on_delete else "")
            + (f" on update {fk.on_update.lower()}" if fk.on_update else "")
            for fk in table.foreign_keys
        ]
        found += [f"unique ({', '.join(u.columns)})" for u in table.unique_constraints]
        found += [f"check {' '.join(c.expression.split())}" for c in table.check_constraints]
        found += [
            f"{'unique ' if i.unique else ''}index ({', '.join(i.columns)})"
            + (f" where {i.filter_condition}" if i.filter_condition else "")
            for i in table.indexes
        ]
        return sorted(set(found))

    before, after = described(old), described(new)
    changes = [f"+{item}" for item in after if item not in before]
    changes += [f"-{item}" for item in before if item not in after]
    if old.is_view and new.is_view and " ".join(old.view_sql.split()) != " ".join(new.view_sql.split()):
        changes.append("~query")
    return tuple(changes)
