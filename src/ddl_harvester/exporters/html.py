"""Interactive, single-file HTML DDL & schema report (ER graph + schema browser + copyable DDL + view lineage)."""

from __future__ import annotations

import html
import json
from dataclasses import asdict
from typing import Any, Final

from ddl_harvester import HOMEPAGE
from ddl_harvester.domain.ddl_synthesizer import DdlSynthesizer
from ddl_harvester.domain.models import DatabaseCatalog
from ddl_harvester.exporters.base import OBJECT_KIND_COLORS, ExportContext, Exporter, inventory

_CYTOSCAPE: Final = "https://unpkg.com/cytoscape@3.30.2/dist/cytoscape.min.js"
_CYTOSCAPE_HASH: Final = "sha384-IWROdLKRsN1UuJywMlWl7/blXQ8GEooN2n7dzTxfEPd7ybYIKCUJ2Ol/1Gpf3YV4"


class HtmlExporter(Exporter):
    name = "html"
    extension = "html"
    description = "Interactive report: ER & view lineage graph, searchable schema catalog, copyable DDL"

    def render(self, catalog: DatabaseCatalog, context: ExportContext) -> str:
        payload = json.dumps(self._payload(catalog, context), ensure_ascii=False)
        payload = payload.replace("</", "<\\/").replace("<!--", "<\\!--")
        title = html.escape(f"Database DDL - {context.project or catalog.endpoint.label}")
        return (
            _TEMPLATE.replace("__TITLE__", title)
            .replace("__CYTOSCAPE__", _CYTOSCAPE)
            .replace("__CYTOSCAPE_HASH__", _CYTOSCAPE_HASH)
            .replace("__COLORS__", json.dumps({k.value: v for k, v in OBJECT_KIND_COLORS.items()}))
            .replace("__DATA__", payload)
        )

    @staticmethod
    def _payload(catalog: DatabaseCatalog, context: ExportContext) -> dict[str, Any]:
        synth = DdlSynthesizer()
        engine = catalog.endpoint.engine
        objects: list[dict[str, Any]] = []
        foreign_keys: list[dict[str, Any]] = []
        edges: list[dict[str, str]] = []
        known_lower = {t.qualified_name.lower(): t.qualified_name for t in catalog.all_tables()}

        for row in inventory(catalog):
            t = row.table
            ddl = t.ddl.strip() or synth.synthesize_table(t, engine=engine)
            objects.append(
                {
                    "id": t.qualified_name,
                    "schema": t.schema,
                    "name": t.name,
                    "kind": t.kind.value,
                    "comment": t.comment,
                    "storage_format": t.storage_format,
                    "storage_location": t.storage_location,
                    "upstream": row.upstream,
                    "downstream": row.downstream,
                    "ddl": ddl,
                    "columns": [
                        {
                            "name": c.name,
                            "type": c.data_type,
                            "nullable": c.nullable,
                            "pk": c.primary_key,
                            "unique": c.unique,
                            "default": c.default,
                            "fk": t.foreign_key_target(c.name),
                            "comment": c.comment,
                        }
                        for c in t.columns
                    ],
                }
            )
            for fk in t.foreign_keys:
                foreign_keys.append(
                    {
                        "table": t.qualified_name,
                        "name": fk.name,
                        "columns": list(fk.columns),
                        "references": f"{fk.referenced_qualified_name}({', '.join(fk.referenced_columns)})",
                        "on_delete": fk.on_delete,
                    }
                )
                parent = known_lower.get(fk.referenced_qualified_name.lower())
                if parent and parent != t.qualified_name:
                    edges.append(
                        {"source": parent, "target": t.qualified_name, "relation": "foreign_key", "label": fk.name}
                    )

        view_flows: list[dict[str, Any]] = []
        for vl in catalog.view_lineages:
            target = known_lower.get(vl.view_qualified_name.lower())
            for src_schema, src_table in vl.source_tables:
                src_q = f"{src_schema}.{src_table}" if src_schema else src_table
                parent = known_lower.get(src_q.lower())
                if parent and target and parent != target:
                    edges.append({"source": parent, "target": target, "relation": "view", "label": "view"})
            view_flows.extend(
                {
                    "view": vl.view_qualified_name,
                    "source": cf.source_qualified_table,
                    "source_column": cf.source_column,
                    "target_column": cf.target_column or "(dataset)",
                    "transformation": cf.transformation.value,
                }
                for cf in vl.column_flows
            )

        return {
            "meta": {
                "project": context.project or catalog.endpoint.label,
                "namespace": catalog.endpoint.label,
                "engine": engine.value,
                "server_version": catalog.endpoint.server_version,
                "generated": context.generated_at,
                "version": context.version,
                "homepage": HOMEPAGE,
            },
            "stats": asdict(catalog.stats()),
            "objects": objects,
            "edges": edges,
            "foreign_keys": foreign_keys,
            "view_flows": view_flows,
            "diagnostics": [
                {"target": d.target, "severity": d.severity.value, "message": d.message}
                for d in catalog.diagnostics[:500]
            ],
        }


_TEMPLATE: Final = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>__TITLE__</title>
<style>
  :root { --bg:#f7f7f8; --panel:#ffffff; --text:#1d1d1f; --muted:#6e6e73; --line:#e3e3e8; --accent:#2f6fde; --code:#f0f1f5; }
  @media (prefers-color-scheme: dark) {
    :root { --bg:#151517; --panel:#1f1f22; --text:#ececf0; --muted:#9a9aa2; --line:#323238; --accent:#6ea0ff; --code:#28282e; }
  }
  * { box-sizing: border-box; }
  body { margin:0; font:14px/1.45 -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
         background:var(--bg); color:var(--text); }
  header { padding:20px 28px 8px; }
  h1 { margin:0 0 4px; font-size:20px; font-weight:650; }
  .meta { color:var(--muted); font-size:12px; }
  .stats { display:flex; flex-wrap:wrap; gap:10px; padding:12px 28px; }
  .stat { background:var(--panel); border:1px solid var(--line); border-radius:10px; padding:10px 14px; min-width:115px; }
  .stat b { display:block; font-size:20px; font-variant-numeric:tabular-nums; }
  .stat span { color:var(--muted); font-size:12px; }
  nav { display:flex; gap:4px; padding:0 28px; border-bottom:1px solid var(--line); }
  nav button { background:none; border:0; border-bottom:2px solid transparent; padding:10px 12px; color:var(--muted);
               font:inherit; cursor:pointer; }
  nav button.active { color:var(--text); border-color:var(--accent); }
  main { padding:16px 28px 28px; }
  .tab { display:none; } .tab.active { display:block; }
  .toolbar { display:flex; gap:8px; margin-bottom:10px; align-items:center; flex-wrap:wrap; }
  input[type=search], select { background:var(--panel); color:var(--text); border:1px solid var(--line);
               border-radius:8px; padding:7px 10px; font:inherit; min-width:240px; }
  #graphwrap { display:grid; grid-template-columns: 1fr 420px; gap:12px; height:72vh; }
  #cy { background:var(--panel); border:1px solid var(--line); border-radius:12px; }
  #details { background:var(--panel); border:1px solid var(--line); border-radius:12px; padding:14px; overflow:auto; }
  #details h3 { margin:0 0 6px; font-size:15px; word-break:break-all; }
  .pill { display:inline-block; border-radius:999px; padding:1px 8px; font-size:11px; color:#fff; margin-right:4px; }
  pre.ddl { background:var(--code); padding:10px; border-radius:8px; overflow:auto; font-size:12px; line-height:1.4; white-space:pre-wrap; }
  table { width:100%; border-collapse:collapse; background:var(--panel); border:1px solid var(--line);
          border-radius:12px; overflow:hidden; }
  th, td { text-align:left; padding:7px 10px; border-bottom:1px solid var(--line); vertical-align:top; }
  th { color:var(--muted); font-weight:600; font-size:12px; }
  td code { font-size:12px; word-break:break-all; }
  .num { text-align:right; font-variant-numeric:tabular-nums; }
  .muted { color:var(--muted); }
  .legend { display:flex; gap:10px; flex-wrap:wrap; font-size:12px; color:var(--muted); }
  .legend i { display:inline-block; width:10px; height:10px; border-radius:3px; margin-right:4px; vertical-align:-1px; }
  .empty { color:var(--muted); padding:30px; text-align:center; }
  tr.clickable { cursor:pointer; } tr.clickable:hover { background:var(--code); }
</style>
</head>
<body>
<header><h1 id="title"></h1><div class="meta" id="meta"></div></header>
<section class="stats" id="stats"></section>
<nav>
  <button class="active" data-tab="graph">ER &amp; Lineage Graph</button>
  <button data-tab="catalog">Tables &amp; Views</button>
  <button data-tab="fks">Foreign Keys</button>
  <button data-tab="views">View Lineage</button>
  <button data-tab="diagnostics">Diagnostics</button>
</nav>
<main>
  <section class="tab active" id="tab-graph">
    <div class="toolbar">
      <input type="search" id="graphsearch" placeholder="Highlight table or view...">
      <div class="legend" id="legend"></div>
    </div>
    <div id="graphwrap"><div id="cy"></div><aside id="details"><p class="muted">Click a table or view to inspect its columns, DDL, foreign keys, and downstream impact.</p></aside></div>
  </section>
  <section class="tab" id="tab-catalog">
    <div class="toolbar">
      <input type="search" id="catsearch" placeholder="Filter tables, views, columns...">
      <select id="kindfilter"><option value="">All kinds</option></select>
    </div>
    <table id="cattable"><thead><tr><th>Object</th><th>Kind</th><th class="num">Cols</th><th class="num">Up</th><th class="num">Down</th><th>Description</th></tr></thead><tbody></tbody></table>
  </section>
  <section class="tab" id="tab-fks">
    <table id="fktable"><thead><tr><th>Table</th><th>Constraint</th><th>Columns</th><th>References</th><th>On Delete</th></tr></thead><tbody></tbody></table>
  </section>
  <section class="tab" id="tab-views">
    <table id="viewtable"><thead><tr><th>View</th><th>Source</th><th>Source Col</th><th>Target Col</th><th>Transformation</th></tr></thead><tbody></tbody></table>
  </section>
  <section class="tab" id="tab-diagnostics">
    <table id="diagtable"><thead><tr><th>Target</th><th>Severity</th><th>Message</th></tr></thead><tbody></tbody></table>
  </section>
</main>
<script>const DATA = __DATA__; const COLORS = __COLORS__;</script>
<script src="__CYTOSCAPE__" integrity="__CYTOSCAPE_HASH__" crossorigin="anonymous"></script>
<script>
(() => {
  const $ = (s) => document.querySelector(s);
  const el = (tag, text, cls) => { const e = document.createElement(tag); if (text !== undefined) e.textContent = text;
    if (cls) e.className = cls; return e; };
  const byId = Object.fromEntries(DATA.objects.map(o => [o.id, o]));
  $("#title").textContent = "Database DDL - " + DATA.meta.project;
  const home = el("a", "Entitix"); home.href = DATA.meta.homepage;
  $("#meta").append(`Generated ${DATA.meta.generated} by ddl-harvester ${DATA.meta.version} from `, home,
    ` - ${DATA.meta.namespace}${DATA.meta.server_version ? " (" + DATA.meta.server_version + ")" : ""}`);
  const s = DATA.stats;
  [["Schemas", s.schemas], ["Tables", s.tables], ["Views", s.views + s.materialized_views],
   ["Columns", s.columns], ["Foreign keys", s.foreign_keys], ["View flows", s.column_mappings]].forEach(([label, val]) => {
    const card = el("div", undefined, "stat"); card.append(el("b", val), el("span", label)); $("#stats").append(card);
  });
  document.querySelectorAll("nav button").forEach(btn => btn.addEventListener("click", () => {
    document.querySelectorAll("nav button, .tab").forEach(x => x.classList.remove("active"));
    btn.classList.add("active"); $("#tab-" + btn.dataset.tab).classList.add("active");
    if (btn.dataset.tab === "graph" && window.cy) window.cy.resize();
  }));
  Object.entries(COLORS).forEach(([kind, color]) => {
    const item = el("span"); const swatch = el("i"); swatch.style.background = color;
    item.append(swatch, document.createTextNode(kind)); $("#legend").append(item);
    const opt = el("option", kind); opt.value = kind; $("#kindfilter").append(opt);
  });

  const outgoing = {}, incoming = {};
  DATA.edges.forEach(e => { (outgoing[e.source] ||= []).push(e); (incoming[e.target] ||= []).push(e); });
  const walk = (start, idx, key) => { const seen = new Set(); const q = [start];
    while (q.length) { const cur = q.shift(); (idx[cur] || []).forEach(e => { const nxt = e[key];
      if (!seen.has(nxt) && nxt !== start) { seen.add(nxt); q.push(nxt); } }); }
    return [...seen]; };

  function showDetails(id) {
    const o = byId[id]; const box = $("#details"); box.replaceChildren();
    if (!o) return;
    box.append(el("h3", o.id));
    const pill = el("span", o.kind, "pill"); pill.style.background = COLORS[o.kind] || "#666"; box.append(pill);
    if (o.storage_format) box.append(el("span", o.storage_format, "muted"));
    if (o.comment) box.append(el("p", o.comment, "muted"));
    box.append(el("h4", `Columns (${o.columns.length})`));
    const tbl = el("table"); const tb = el("tbody");
    o.columns.forEach(c => {
      const tr = el("tr");
      const flags = [c.pk ? "PK" : "", c.fk ? "FK" : "", !c.nullable ? "NN" : ""].filter(Boolean).join(",");
      tr.append(el("td", c.name), el("td", c.type, "muted"), el("td", flags));
      tb.append(tr);
    });
    tbl.append(tb); box.append(tbl);
    box.append(el("h4", "DDL"));
    box.append(el("pre", o.ddl, "ddl"));
  }

  function renderTable(sel, rows, cells, onClick) {
    const body = $(sel + " tbody"); body.replaceChildren();
    if (!rows.length) { const tr = el("tr"); const td = el("td", "Nothing to show", "empty"); td.colSpan = 6;
      tr.append(td); body.append(tr); return; }
    rows.slice(0, 2000).forEach(r => { const tr = el("tr");
      if (onClick) { tr.className = "clickable"; tr.addEventListener("click", () => onClick(r)); }
      cells(r).forEach(c => tr.append(c)); body.append(tr); });
  }
  const codeCell = (t) => { const td = el("td"); td.append(el("code", t)); return td; };

  function renderCatalog() {
    const q = $("#catsearch").value.toLowerCase(); const kind = $("#kindfilter").value;
    const rows = DATA.objects.filter(o => (!kind || o.kind === kind) &&
      (o.id.toLowerCase().includes(q) || o.comment.toLowerCase().includes(q) ||
       o.columns.some(c => c.name.toLowerCase().includes(q))));
    renderTable("#cattable", rows, o => [
      codeCell(o.id), el("td", o.kind), el("td", o.columns.length, "num"),
      el("td", o.upstream, "num"), el("td", o.downstream, "num"), el("td", o.comment, "muted")
    ], o => { showDetails(o.id); document.querySelector('nav button[data-tab="graph"]').click(); });
  }
  renderTable("#fktable", DATA.foreign_keys, fk => [
    codeCell(fk.table), codeCell(fk.name), codeCell(fk.columns.join(", ")), codeCell(fk.references), el("td", fk.on_delete)
  ]);
  renderTable("#viewtable", DATA.view_flows, vf => [
    codeCell(vf.view), codeCell(vf.source), codeCell(vf.source_column), codeCell(vf.target_column), el("td", vf.transformation)
  ]);
  renderTable("#diagtable", DATA.diagnostics, d => [codeCell(d.target), el("td", d.severity), el("td", d.message)]);
  $("#catsearch").addEventListener("input", renderCatalog); $("#kindfilter").addEventListener("change", renderCatalog);
  renderCatalog();

  if (typeof cytoscape === "undefined") {
    $("#cy").replaceChildren(el("p", "Graph library could not be loaded (offline?). Tables still work.", "empty"));
    return;
  }
  const nodes = DATA.objects.map(o => ({ data: { id: o.id, label: o.id, kind: o.kind } }));
  const edges = DATA.edges.map((e, i) => ({ data: { id: "e" + i, source: e.source, target: e.target, rel: e.relation } }));
  if (!nodes.length) { $("#cy").replaceChildren(el("p", "No tables or views harvested.", "empty")); return; }
  const text = getComputedStyle(document.body).getPropertyValue("--text").trim() || "#222";
  window.cy = cytoscape({ container: $("#cy"), elements: [...nodes, ...edges], wheelSensitivity: 0.25,
    layout: { name: "breadthfirst", directed: true, spacingFactor: 1.25, padding: 20 },
    style: [
      { selector: "node", style: { "background-color": n => COLORS[n.data("kind")] || "#666", label: "data(label)",
        color: text, "font-size": 10, "text-valign": "bottom", "text-margin-y": 4, width: 22, height: 22 } },
      { selector: "edge", style: { width: 1.6, "curve-style": "bezier", "target-arrow-shape": "triangle",
        "line-color": "#7b8794", "target-arrow-color": "#7b8794" } },
      { selector: 'edge[rel = "view"]', style: { "line-style": "dashed", "line-color": "#F28E2B", "target-arrow-color": "#F28E2B" } },
      { selector: ".faded", style: { opacity: 0.14 } },
      { selector: ".hit", style: { "border-width": 3, "border-color": "#ffbf00" } },
    ] });
  window.cy.on("tap", "node", evt => {
    const id = evt.target.id(); showDetails(id);
    const keep = new Set([id, ...walk(id, incoming, "source"), ...walk(id, outgoing, "target")]);
    window.cy.elements().removeClass("faded");
    window.cy.nodes().filter(n => !keep.has(n.id())).addClass("faded");
    window.cy.edges().filter(e => !(keep.has(e.source().id()) && keep.has(e.target().id()))).addClass("faded");
  });
  window.cy.on("tap", evt => { if (evt.target === window.cy) window.cy.elements().removeClass("faded"); });
  $("#graphsearch").addEventListener("input", e => { const q = e.target.value.toLowerCase();
    window.cy.nodes().removeClass("hit"); if (!q) return;
    const hits = window.cy.nodes().filter(n => n.id().toLowerCase().includes(q)); hits.addClass("hit");
    if (hits.length) window.cy.animate({ fit: { eles: hits, padding: 80 } }, { duration: 300 }); });
})();
</script>
</body>
</html>
"""
