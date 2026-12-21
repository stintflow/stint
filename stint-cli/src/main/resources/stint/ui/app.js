// SDD 4.4: a static, read-only page. No framework and no build step: three GETs and an SVG.
'use strict';

const NS = 'http://www.w3.org/2000/svg';
const get = (path) => fetch(path, { headers: { Accept: 'application/json' } }).then((r) => r.json());
const el = (name, attrs = {}, text) => {
  const node = document.createElementNS(NS, name);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (text !== undefined) node.textContent = text;
  return node;
};

/** Three columns: what comes from outside, the facts, the definitions. Facts sit between producers and consumers. */
function layout(graph) {
  const columns = { external: 0, workflow: 2, agent: 2, resident: 2, event: 1 };
  const rows = [0, 0, 0];
  const place = {};
  for (const n of graph.nodes) {
    const c = columns[n.kind] ?? 2;
    place[n.id] = { x: 20 + c * 330, y: 20 + rows[c]++ * 34, node: n };
  }
  return { place, height: 40 + Math.max(...rows) * 34 };
}

function drawGraph(graph) {
  const svg = document.getElementById('graph');
  const { place, height } = layout(graph);
  svg.setAttribute('viewBox', `0 0 1000 ${Math.max(height, 200)}`);
  svg.replaceChildren();
  for (const e of graph.edges) {
    const a = place[e.from];
    const b = place[e.to];
    if (!a || !b) continue;
    svg.appendChild(el('path', {
      class: `edge ${e.kind}`,
      d: `M${a.x + 300},${a.y + 12} C${a.x + 330},${a.y + 12} ${b.x - 30},${b.y + 12} ${b.x},${b.y + 12}`,
    }));
  }
  for (const { x, y, node } of Object.values(place)) {
    const g = el('g', { class: `node ${node.kind}` });
    g.appendChild(el('rect', { x, y, width: 300, height: 24, rx: 4 }));
    g.appendChild(el('text', { x: x + 8, y: y + 16 }, node.id));
    svg.appendChild(g);
  }
}

function drawDiagnostics(report) {
  document.getElementById('counts').textContent = `${report.errors} error(s), ${report.warnings} warning(s)`;
  const list = document.getElementById('diagnostics');
  list.replaceChildren();
  for (const d of report.diagnostics) {
    const li = document.createElement('li');
    li.className = d.severity;
    li.textContent = `${d.file}:${d.line}:${d.column} [${d.rule}] ${d.message}`;
    list.appendChild(li);
  }
}

function drawTimeline(timeline) {
  if (!timeline) return;
  document.getElementById('timeline-section').hidden = false;
  const list = document.getElementById('timeline');
  for (const s of timeline.steps) {
    const li = document.createElement('li');
    li.textContent = `${s.kind} ${s.name}${s.status ? ` [${s.status}]` : ''}${s.chainId ? ` · chain ${s.chainId}` : ''}`;
    list.appendChild(li);
  }
}

Promise.all([get('/api/graph'), get('/api/diagnostics'), get('/api/contract'), get('/api/timeline')]).then(
  ([graph, diagnostics, contract, timeline]) => {
    drawGraph(graph);
    drawDiagnostics(diagnostics);
    if (contract) {
      document.getElementById('contract').textContent = `${contract.domain} ${contract.version}`;
    }
    drawTimeline(timeline);
  },
);
