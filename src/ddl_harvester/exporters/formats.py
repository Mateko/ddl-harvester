"""Text exporters: JSON, CSV (information_schema compatible), Markdown, Mermaid ER, Graphviz DOT, and SQL DDL."""

from __future__ import annotations

import csv
import html
import io
import json
import re
from typing import Final

from ddl_harvester import HOMEPAGE
from ddl_harvester.domain.ddl_synthesizer import DdlSynthesizer
from ddl_harvester.domain.models import DatabaseCatalog, TableObject
from ddl_harvester.exporters.base import OBJECT_KIND_COLORS, ExportContext, Exporter, inventory
from ddl_harvester.serialization import catalog_to_dict


class JsonExporter(Exporter):
    name = "json"
    extension = "json"
    description = "Full metadata catalog (schemas, tables, columns, constraints, DDL, view lineage)"

    def render(self, catalog: DatabaseCatalog, context: ExportContext) -> str:
        metadata = {"project": context.project, "generated_at": context.generated_at}
        return json.dumps(catalog_to_dict(catalog, metadata=metadata), indent=2, ensure_ascii=False) + "\n"


class CsvExporter(Exporter):
    name = "csv"
    extension = "csv"
    description = "information_schema.columns-compatible CSV (directly readable by lineage-scanner --schema)"

    def render(self, catalog: DatabaseCatalog, context: ExportContext) -> str:
        buffer = io.StringIO()
        writer = csv.writer(buffer, lineterminator="\n")
        writer.writerow(
            [
                "table_catalog",
                "table_schema",
                "table_name",
                "object_type",
                "column_name",
                "ordinal_position",
                "data_type",
                "is_nullable",
                "is_primary_key",
                "is_unique",
                "default_value",
                "foreign_key",
                "column_comment",
            ]
        )
        db_name = catalog.endpoint.database or catalog.endpoint.service_name or context.project
        for obj in catalog.all_tables():
            for idx, col in enumerate(obj.columns, start=1):
                writer.writerow(
                    [
                        db_name,
                        obj.schema,
                        obj.name,
                        obj.kind.value,
                        col.name,
                        col.ordinal_position or idx,
                        col.data_type,
                        "YES" if col.nullable else "NO",
                        "YES" if col.primary_key else "NO",
                        "YES" if col.unique else "NO",
                        col.default,
                        obj.foreign_key_target(col.name),
                        col.comment,
                    ]
                )
        return buffer.getvalue()


class SqlExporter(Exporter):
    name = "sql"
    extension = "sql"
    description = "Formatted SQL DDL script (native or transpiled; readable by lineage-scanner --schema & Entitix)"

    def render(self, catalog: DatabaseCatalog, context: ExportContext) -> str:
        return DdlSynthesizer().synthesize_catalog(
            catalog,
            prefer_native=context.prefer_native_ddl,
            target_dialect=context.target_dialect,
        )


class MarkdownExporter(Exporter):
    name = "markdown"
    extension = "md"
    description = "Human-readable schema & DDL summary (great for PR comments and documentation)"

    def render(self, catalog: DatabaseCatalog, context: ExportContext) -> str:
        stats = catalog.stats()
        title = context.project or catalog.endpoint.label
        lines = [
            f"# Database DDL report - {title}",
            "",
            f"Generated {context.generated_at} by ddl-harvester {context.version} from [Entitix]({HOMEPAGE}).",
            f"Endpoint: `{catalog.endpoint.label}`"
            + (f" ({catalog.endpoint.server_version})" if catalog.endpoint.server_version else ""),
            "",
            "| Schemas | Tables | Views | Materialized Views | Columns | Foreign Keys | Indexes | View Flows |",
            "|---:|---:|---:|---:|---:|---:|---:|---:|",
            (
                f"| {stats.schemas} | {stats.tables} | {stats.views} | {stats.materialized_views} "
                f"| {stats.columns} | {stats.foreign_keys} | {stats.indexes} | {stats.column_mappings} |"
            ),
            "",
            "## Objects",
            "",
            "| Object | Kind | Columns | FKs | Indexes | Up | Down | Description |",
            "|---|---|---:|---:|---:|---:|---:|---|",
        ]
        for row in inventory(catalog):
            t = row.table
            lines.append(
                f"| `{_md(t.qualified_name)}` | {t.kind.value} | {row.column_count} | {row.fk_count} "
                f"| {row.index_count} | {row.upstream} | {row.downstream} | {_md(t.comment)} |"
            )

        fk_rows = [(obj.qualified_name, fk) for obj in catalog.all_tables() for fk in obj.foreign_keys]
        if fk_rows:
            lines.extend(
                [
                    "",
                    "## Foreign keys",
                    "",
                    "| Table | Constraint | Columns | References | On Delete |",
                    "|---|---|---|---|---|",
                ]
            )
            for qname, fk in fk_rows:
                cols = ", ".join(fk.columns)
                refs = f"{fk.referenced_qualified_name}({', '.join(fk.referenced_columns)})"
                lines.append(
                    f"| `{_md(qname)}` | `{_md(fk.name)}` | `{_md(cols)}` | `{_md(refs)}` | {_md(fk.on_delete)} |"
                )

        if catalog.view_lineages:
            lines.extend(
                [
                    "",
                    "## View lineage",
                    "",
                    "| View | Source table | Source column | Target column | Transformation |",
                    "|---|---|---|---|---|",
                ]
            )
            for vl in catalog.view_lineages:
                for cf in vl.column_flows:
                    target = cf.target_column or "(dataset)"
                    lines.append(
                        f"| `{_md(vl.view_qualified_name)}` | `{_md(cf.source_qualified_table)}` "
                        f"| `{_md(cf.source_column)}` | `{_md(target)}` | {cf.transformation.value} |"
                    )

        return "\n".join(lines) + "\n"


_MERMAID_SAFE_ID: Final = re.compile(r"[^A-Za-z0-9_]+")


class MermaidExporter(Exporter):
    name = "mermaid"
    extension = "mmd"
    description = "Mermaid ER diagram (renders natively in GitHub / GitLab markdown)"

    def render(self, catalog: DatabaseCatalog, context: ExportContext) -> str:
        tables = _ranked_tables(catalog, context.max_nodes)
        id_map = {t.qualified_name.lower(): _mmd_id(t.qualified_name) for t in tables}
        lines = ["erDiagram"]
        for obj in tables:
            mid = id_map[obj.qualified_name.lower()]
            lines.append(f"  {mid} {{")
            for col in obj.columns[:40]:
                ctype = _mmd_type(col.data_type or "UNKNOWN")
                cname = _mmd_id(col.name)
                markers: list[str] = []
                if col.primary_key:
                    markers.append("PK")
                if obj.foreign_key_target(col.name):
                    markers.append("FK")
                if col.unique and not col.primary_key:
                    markers.append("UK")
                suffix = f" {','.join(markers)}" if markers else ""
                comment = f' "{_mmd_str(col.comment)}"' if col.comment else ""
                lines.append(f"    {ctype} {cname}{suffix}{comment}")
            lines.append("  }")

        seen_edges: set[tuple[str, str, str]] = set()
        for obj in tables:
            child_id = id_map[obj.qualified_name.lower()]
            for fk in obj.foreign_keys:
                parent_id = id_map.get(fk.referenced_qualified_name.lower())
                if parent_id and (parent_id, child_id, fk.name) not in seen_edges:
                    seen_edges.add((parent_id, child_id, fk.name))
                    label = _mmd_str(fk.name or "references")
                    lines.append(f'  {parent_id} ||--o{{ {child_id} : "{label}"')

        for vl in catalog.view_lineages:
            target_id = id_map.get(vl.view_qualified_name.lower())
            if not target_id:
                continue
            for src_schema, src_table in vl.source_tables:
                src_q = f"{src_schema}.{src_table}" if src_schema else src_table
                src_id = id_map.get(src_q.lower())
                if src_id and (src_id, target_id, "view") not in seen_edges:
                    seen_edges.add((src_id, target_id, "view"))
                    lines.append(f'  {src_id} ||..o{{ {target_id} : "view"')

        return "\n".join(lines) + "\n"


class DotExporter(Exporter):
    name = "dot"
    extension = "dot"
    description = "Graphviz DOT ER & lineage graph (render with `dot -Tsvg ddl.dot -o ddl.svg`)"

    def render(self, catalog: DatabaseCatalog, context: ExportContext) -> str:
        tables = _ranked_tables(catalog, context.max_nodes)
        included = {t.qualified_name.lower(): t for t in tables}
        lines = [
            "digraph ddl_catalog {",
            '  rankdir=LR; bgcolor="transparent";',
            '  node [shape=plaintext, fontname="Helvetica", fontsize=10];',
            '  edge [fontname="Helvetica", fontsize=8, color="#666666"];',
        ]
        for obj in tables:
            color = OBJECT_KIND_COLORS.get(obj.kind, "#4C78A8")
            header = html.escape(obj.qualified_name)
            kind_badge = html.escape(obj.kind.value.upper())
            col_rows = "".join(
                f'<tr><td align="left">{html.escape(c.name)}</td>'
                f'<td align="left"><font color="#555555">{html.escape(c.data_type)}</font></td>'
                f'<td align="right"><b>{_col_key_badge(obj, c.name, c.primary_key)}</b></td></tr>'
                for c in obj.columns[:30]
            )
            label = (
                f'<<table border="0" cellborder="1" cellspacing="0" cellpadding="4">'
                f'<tr><td colspan="3" bgcolor="{color}"><font color="white"><b>{header}</b> '
                f"[{kind_badge}]</font></td></tr>"
                f"{col_rows}</table>>"
            )
            lines.append(f'  "{_dot(obj.qualified_name)}" [label={label}];')

        for obj in tables:
            for fk in obj.foreign_keys:
                parent = included.get(fk.referenced_qualified_name.lower())
                if parent is not None:
                    lines.append(
                        f'  "{_dot(parent.qualified_name)}" -> "{_dot(obj.qualified_name)}" '
                        f'[label="{_dot(fk.name)}", style=solid, color="#4C78A8"];'
                    )
        for vl in catalog.view_lineages:
            target = included.get(vl.view_qualified_name.lower())
            if target is None:
                continue
            for src_schema, src_table in vl.source_tables:
                src_q = f"{src_schema}.{src_table}" if src_schema else src_table
                parent = included.get(src_q.lower())
                if parent is not None:
                    lines.append(
                        f'  "{_dot(parent.qualified_name)}" -> "{_dot(target.qualified_name)}" '
                        f'[label="view", style=dashed, color="#F28E2B"];'
                    )
        lines.append("}")
        return "\n".join(lines) + "\n"


def _ranked_tables(catalog: DatabaseCatalog, limit: int) -> list[TableObject]:
    graph = catalog.dependency_graph()
    tables = list(catalog.all_tables())
    if len(tables) <= limit:
        return sorted(tables, key=lambda t: t.qualified_name.lower())
    ranked = sorted(
        tables,
        key=lambda t: (-graph.degree(t.qualified_name) if t.qualified_name in graph else 0, t.qualified_name.lower()),
    )
    return sorted(ranked[:limit], key=lambda t: t.qualified_name.lower())


def _col_key_badge(table: TableObject, col_name: str, is_pk: bool) -> str:
    tags: list[str] = []
    if is_pk:
        tags.append("PK")
    if table.foreign_key_target(col_name):
        tags.append("FK")
    return html.escape(",".join(tags))


def _mmd_id(name: str) -> str:
    cleaned = _MERMAID_SAFE_ID.sub("_", name).strip("_")
    return f"t_{cleaned}" if cleaned and cleaned[0].isdigit() else (cleaned or "unnamed")


def _mmd_type(data_type: str) -> str:
    cleaned = re.sub(r"\s+", "_", data_type.strip())
    return re.sub(r"[^A-Za-z0-9_(),.-]", "", cleaned) or "UNKNOWN"


def _mmd_str(text: str) -> str:
    return text.replace('"', "'").replace("\n", " ").strip()[:80]


def _dot(text: str) -> str:
    return text.replace("\\", "\\\\").replace('"', '\\"')


def _md(text: str) -> str:
    return text.replace("|", "\\|").replace("`", "'").replace("\n", " ")
