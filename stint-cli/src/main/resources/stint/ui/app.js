// SDD 4.4: a static, read-only page. No framework, no build step and no network but this server: every screen is
// plain DOM over the GET routes of /api, and every text goes in with textContent, never as markup.
'use strict';

const SVGNS = 'http://www.w3.org/2000/svg';
const get = (path) => fetch(path, { headers: { Accept: 'application/json' } }).then(async (r) => {
  if (r.ok) return r.json();
  let why = `${path} answered ${r.status}`;
  try { why = (await r.json()).error ?? why; } catch { /* not JSON */ }
  throw new Error(why);
});
const h = (tag, attrs = {}, ...kids) => {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (typeof v === 'function') node.addEventListener(k.slice(2), v);
    else if (v != null && v !== false) node.setAttribute(k, v === true ? '' : v);
  }
  for (const kid of kids.flat(Infinity)) if (kid != null && kid !== false) node.append(kid);
  return node;
};
const s = (tag, attrs = {}, text) => {
  const node = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (text !== undefined) node.textContent = text;
  return node;
};
const short = (id) => String(id).replace(/^io\.stintflow\./, '').replace(/\.v\d+$/, '').split('.').pop();
const last = (id) => (String(id).includes(':') ? String(id).split(':').pop() : id);
const mono = (text) => h('span', { class: 'mono' }, text);
const tag = (text, cls = '') => h('span', { class: `tag ${cls}` }, text);
const kv = (k, v) => h('div', { class: 'kv' }, h('span', {}, k), h('span', {}, v));
const KIND = { workflow: 'workflow', agent: 'agente', resident: 'residente' };

const ICON = {
  mapa: 'M5 12m-2.5 0a2.5 2.5 0 1 0 5 0a2.5 2.5 0 1 0-5 0M19 6m-2.5 0a2.5 2.5 0 1 0 5 0a2.5 2.5 0 1 0-5 0M19 18m-2.5 0a2.5 2.5 0 1 0 5 0a2.5 2.5 0 1 0-5 0M7.5 11l9-4M7.5 13l9 4',
  contrato: 'M6 3h9l4 4v14H6zM9 12h7M9 16h5',
  participantes: 'M4 4h16v16H4zM9 10h.01M15 10h.01M9 15h6',
  simulacao: 'M7 5l12 7-12 7z',
  agentes: 'M4 7h16M4 12h10M4 17h7M18 16m-3 0a3 3 0 1 0 6 0a3 3 0 1 0-6 0',
};
const SECTIONS = [['mapa', 'Mapa'], ['contrato', 'Contrato'], ['participantes', 'Participantes'], ['simulacao', 'Simulação'],
  ['agentes', 'Agentes, MCP e A2A']];

const data = {};

/** One model out of the overview of the contract and the graph, whichever of the two the run has. */
function model() {
  const rows = new Map();
  const add = (id, kind) => { if (!rows.has(id)) rows.set(id, { id, kind, activation: 'lazy', consumes: [], produces: [], runtime: '' }); return rows.get(id); };
  for (const n of data.graph.nodes) if (n.kind !== 'event') add(n.id, n.kind);
  for (const r of data.overview?.participants ?? []) Object.assign(add(r.id, r.kind), { kind: r.kind, activation: r.activation, runtime: r.runtime }, {
    consumes: [...r.consumes], produces: [...r.produces] });
  const uniq = (list, v) => { if (!list.includes(v)) list.push(v); };
  for (const e of data.graph.edges) {
    if (e.kind === 'produces' && rows.has(e.from)) uniq(rows.get(e.from).produces, e.to);
    if (e.kind === 'starts' && rows.has(e.to)) uniq(rows.get(e.to).consumes, e.from);
  }
  return [...rows.values()];
}
const problemsOf = (id) => data.diagnostics.diagnostics.filter((d) => d.message.includes(id) || d.message.includes(last(id)));
const fileOf = (d) => `${d.file.split(/[\\/]/).pop()}:${d.line}:${d.column}`;

// ---------- shell ----------
function drawShell() {
  const nav = document.getElementById('nav');
  nav.replaceChildren(...SECTIONS.map(([key, label]) => h('a', { href: `#/${key}`, 'data-key': key },
    (() => { const svg = s('svg', { width: 16, height: 16, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': 2, 'aria-hidden': 'true' });
      svg.append(s('path', { d: ICON[key] })); return svg; })(), label)));
  const domains = [...new Set(model().map((r) => (r.id.includes(':') ? r.id.split(':')[0] : data.contract?.domain)).filter(Boolean))].sort();
  if (domains.length) nav.append(h('h6', {}, 'Domínios'), ...domains.map((d) => h('div', { class: 'item' }, d)));
  if (data.diagnostics) {
    const { errors, warnings } = data.diagnostics;
    nav.append(h('div', { class: 'card', style: 'margin-top:20px' }, h('div', { class: 'mono small muted' }, '$ stint lint --json'),
      h('div', { class: 'small' }, errors ? h('span', { style: 'color:var(--bad)' }, `${errors} erro(s)`) : '0 erros', ` · ${warnings} aviso(s)`)));
  }
  document.getElementById('paths').textContent = (data.info.paths ?? []).join(' · ');
  document.getElementById('host').textContent = `${location.host} · somente leitura`;
  document.getElementById('version').textContent = data.info.version;
  const pill = document.getElementById('contract');
  pill.hidden = !data.contract;
  if (data.contract) pill.textContent = `contrato ${data.contract.domain} ${data.contract.version}`;
}

// ---------- Mapa ----------
function layout(rows) {
  const out = new Map(rows.map((r) => [r.id, r]));
  const producers = new Map(); const edges = [];
  for (const r of rows) for (const f of r.produces) (producers.get(f) ?? producers.set(f, []).get(f)).push(r.id);
  for (const r of rows) for (const f of r.consumes) for (const p of producers.get(f) ?? []) if (p !== r.id) edges.push({ from: p, to: r.id, fact: f });
  const depth = new Map(rows.map((r) => [r.id, 0]));
  for (let i = 0; i < rows.length; i++) {
    let moved = false;
    for (const e of edges) if (depth.get(e.to) < depth.get(e.from) + 1 && depth.get(e.from) + 1 < rows.length) { depth.set(e.to, depth.get(e.from) + 1); moved = true; }
    if (!moved) break;
  }
  const domainOf = (r) => (r.id.includes(':') ? r.id.split(':')[0] : data.contract?.domain ?? 'sem domínio');
  const bands = new Map();
  for (const r of [...rows].sort((a, b) => a.id.localeCompare(b.id))) (bands.get(domainOf(r)) ?? bands.set(domainOf(r), []).get(domainOf(r))).push(r);
  const W = 200, H = 56, GX = 90, GY = 28, PAD = 16, HEAD = 30, PER_ROW = 4;
  const linked = new Set(edges.flatMap((e) => [e.from, e.to]));
  let y = 0; const place = new Map(); const laid = []; let wide = 0;
  for (const [domain, members] of [...bands].sort((a, b) => a[0].localeCompare(b[0]))) {
    const connected = members.filter((r) => linked.has(r.id)); const alone = members.filter((r) => !linked.has(r.id));
    const cols = new Map();
    for (const r of connected) (cols.get(depth.get(r.id)) ?? cols.set(depth.get(r.id), []).get(depth.get(r.id))).push(r);
    const tall = Math.max(0, ...[...cols.values()].map((c) => c.length));
    for (const [d, list] of cols) list.forEach((r, i) => place.set(r.id, { x: PAD + d * (W + GX), y: y + HEAD + i * (H + GY), r }));
    let height = HEAD + tall * (H + GY) + (tall ? 0 : -GY) + PAD;
    if (alone.length) {
      const top = y + height - (tall ? 0 : 0);
      alone.forEach((r, i) => place.set(r.id, { x: PAD + (i % PER_ROW) * (W + 24), y: top + Math.floor(i / PER_ROW) * (H + 16), r }));
      height += Math.ceil(alone.length / PER_ROW) * (H + 16) + 8;
      wide = Math.max(wide, PER_ROW * (W + 24));
    }
    laid.push({ domain, y, height, alone: alone.length && tall ? y + HEAD + tall * (H + GY) - 8 : null });
    y += height + 16;
  }
  const width = Math.max(wide + PAD * 2, PAD * 2 + (Math.max(...[...linked].map((id) => depth.get(id)), 0) + 1) * (W + GX) - GX);
  return { place, edges, laid, width, height: y, W, H };
}

function drawGraph(rows) {
  const L = layout(rows);
  const svg = s('svg', { class: 'graph', width: Math.max(L.width, 600), height: Math.max(L.height, 120), viewBox: `0 0 ${Math.max(L.width, 600)} ${Math.max(L.height, 120)}`,
    role: 'img', 'aria-label': 'Quem produz e quem consome cada fato' });
  for (const b of L.laid) {
    svg.append(s('rect', { class: 'band', x: 0, y: b.y, width: Math.max(L.width, 600), height: b.height, rx: 12 }));
    svg.append(s('text', { class: 'bandname', x: 14, y: b.y + 19 }, b.domain.toUpperCase()));
    if (b.alone != null) svg.append(s('text', { class: 'bandname', x: 14, y: b.alone + 12 }, 'SEM LIGAÇÕES'));
  }
  const edgeEls = [];
  L.edges.forEach((e, i) => {
    const a = L.place.get(e.from); const b = L.place.get(e.to);
    const x1 = a.x + L.W, y1 = a.y + L.H / 2, x2 = b.x, y2 = b.y + L.H / 2;
    const forward = x2 > x1;
    const dx = forward ? (x2 - x1) / 2 : 80;
    const d = forward ? `M${x1},${y1} C${x1 + dx},${y1} ${x2 - dx},${y2} ${x2},${y2}`
      : `M${a.x + L.W / 2},${a.y + L.H} C${a.x + L.W / 2},${a.y + L.H + 50} ${b.x + L.W / 2},${b.y + L.H + 50} ${b.x + L.W / 2},${b.y + L.H}`;
    const path = s('path', { class: 'edge', d, 'marker-end': 'url(#arrow)' });
    const label = s('text', { class: 'elabel', x: (x1 + x2) / 2, y: forward ? (y1 + y2) / 2 - 5 : Math.max(a.y, b.y) + L.H + 40, 'text-anchor': 'middle' }, short(e.fact));
    label.append(s('title', {}, e.fact));
    edgeEls.push({ e, path, label });
    svg.append(path, label);
  });
  const defs = s('defs'); const marker = s('marker', { id: 'arrow', orient: 'auto', markerWidth: 6, markerHeight: 6, refX: 5, refY: 3 });
  marker.append(s('path', { d: 'M0 0 L6 3 L0 6 Z', fill: '#5B6475' })); defs.append(marker); svg.prepend(defs);
  const nodeEls = new Map();
  for (const { x, y, r } of L.place.values()) {
    const bad = problemsOf(r.id).some((d) => d.severity === 'error');
    const g = s('g', { class: `gnode ${r.kind}${bad ? ' bad' : ''}`, transform: `translate(${x},${y})`, tabindex: 0, role: 'link', 'aria-label': r.id });
    g.append(s('rect', { width: L.W, height: L.H }), s('text', { x: 12, y: 24 }, last(r.id).slice(0, 26)),
      s('text', { class: 'k', x: 12, y: 42 }, `${KIND[r.kind] ?? r.kind} · ${r.activation}`));
    g.append(s('title', {}, r.id));
    const go = () => { location.hash = `#/participantes/${encodeURIComponent(r.id)}`; };
    g.addEventListener('click', go); g.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') go(); });
    const focus = (on) => {
      svg.classList.toggle('focus', on);
      for (const { e, path, label } of edgeEls) { const hot = on && (e.from === r.id || e.to === r.id); path.classList.toggle('hot', hot); label.classList.toggle('hot', hot); }
      for (const [id, el] of nodeEls) el.classList.toggle('hot', on && (id === r.id || L.edges.some((e) => (e.from === r.id && e.to === id) || (e.to === r.id && e.from === id))));
    };
    g.addEventListener('mouseenter', () => focus(true)); g.addEventListener('mouseleave', () => focus(false));
    g.addEventListener('focus', () => focus(true)); g.addEventListener('blur', () => focus(false));
    nodeEls.set(r.id, g); svg.append(g);
  }
  if (!L.place.size) return h('div', { class: 'empty' }, 'Nenhum participante nestas definições.');
  return h('div', { class: 'scroll' }, svg);
}

function activationSummary(rows) {
  const n = {}; for (const r of rows) n[r.activation] = (n[r.activation] ?? 0) + 1;
  return Object.entries(n).map(([k, v]) => `${v} ${k}`).join(' · ');
}

function diagCard(d) {
  const target = model().find((r) => d.message.includes(r.id) || d.message.includes(last(r.id)));
  return h('div', { class: `diag ${d.severity}` }, h('b', {}, `${d.severity === 'error' ? 'ERRO' : 'AVISO'} · ${d.rule}`),
    h('div', { class: 'where mono' }, fileOf(d)), h('div', { class: 'msg' }, d.message),
    d.fixHint ? h('div', { class: 'small muted', style: 'margin-top:4px' }, d.fixHint) : null,
    target ? h('a', { href: `#/participantes/${encodeURIComponent(target.id)}`, class: 'small' }, 'Abrir participante') : null);
}

let mapFilter = 'all';
function viewMapa() {
  const rows = model(); const g = data.graph;
  const events = g.nodes.filter((n) => n.kind === 'event');
  const orphan = events.filter((n) => !g.edges.some((e) => e.kind === 'starts' && e.from === n.id));
  const by = (k) => rows.filter((r) => r.kind === k).length;
  const withSchema = data.contract?.publishes.filter((p) => p.schema).length;
  const { errors, warnings } = data.diagnostics;
  const table = h('div');
  const drawTable = () => {
    const shown = rows.filter((r) => mapFilter === 'all' || r.kind === mapFilter);
    table.replaceChildren(h('div', { class: 'scroll' }, h('table', {}, h('thead', {}, h('tr', {}, ...['Participante', 'Tipo', 'Ativação', 'Consome', 'Produz', 'Runtime'].map((c) => h('th', {}, c)))),
      h('tbody', {}, shown.map((r) => h('tr', {}, h('td', {}, h('a', { href: `#/participantes/${encodeURIComponent(r.id)}`, class: 'mono' }, r.id)),
        h('td', {}, tag(KIND[r.kind] ?? r.kind, r.kind)), h('td', {}, r.activation),
        h('td', { class: 'mono small' }, r.consumes.map((f) => h('div', {}, short(f)))), h('td', { class: 'mono small' }, r.produces.map((f) => h('div', {}, short(f)))),
        h('td', {}, r.runtime)))))));
  };
  const pills = h('div', { class: 'pills' });
  const drawPills = () => pills.replaceChildren(...[['all', 'Todos'], ['workflow', 'Workflows'], ['agent', 'Agentes'], ['resident', 'Residentes']].map(([k, label]) =>
    h('button', { type: 'button', 'aria-pressed': String(mapFilter === k), onclick: () => { mapFilter = k; drawPills(); drawTable(); } }, label)));
  drawPills(); drawTable();
  return [
    h('div', {}, h('h1', {}, 'Mapa da coreografia'),
      h('p', { class: 'sub' }, `${rows.length} participantes em ${new Set(rows.map((r) => (r.id.includes(':') ? r.id.split(':')[0] : '-'))).size} domínio(s) · grafo extraído das definições${data.contract ? ' e do contrato' : ''}.`)),
    h('div', { class: 'cards' },
      h('div', { class: 'card' }, h('div', { class: 'k' }, 'Participantes'), h('div', { class: 'v' }, String(rows.length)), h('div', { class: 'd' }, `${by('workflow')} workflows · ${by('agent')} agentes · ${by('resident')} residentes`)),
      h('div', { class: 'card' }, h('div', { class: 'k' }, 'Tipos de evento'), h('div', { class: 'v' }, String(events.length)),
        h('div', { class: 'd' }, `${withSchema == null ? 'schemas: sem contrato' : `${withSchema} com schema`} · ${orphan.length} sem consumidor`)),
      h('div', { class: 'card' }, h('div', { class: 'k' }, 'Diagnósticos'), h('div', { class: `v${errors ? ' bad' : ''}` }, `${errors} erro(s)`), h('div', { class: 'd' }, `${warnings} aviso(s)`)),
      h('div', { class: 'card' }, h('div', { class: 'k' }, 'Ativação'), h('div', { class: 'v' }, String(rows.length)), h('div', { class: 'd' }, activationSummary(rows)))),
    h('div', { class: 'row' },
      h('section', { class: 'panel', style: 'flex:3 1 640px' }, h('div', { class: 'row', style: 'align-items:center;margin-bottom:12px' }, h('h2', {}, 'Grafo produtor → consumidor'), h('span', { class: 'grow' }),
        h('div', { class: 'legend' }, ...[['workflow', 'var(--wf)'], ['agente', 'var(--agent)'], ['residente', 'var(--res)']].map(([l, c]) => h('span', {}, h('i', { style: `border-color:${c}` }), l)))),
        drawGraph(rows), h('p', { class: 'small muted' }, 'Passe o mouse sobre um participante para ver só as setas dele. Clique para abrir.')),
      h('section', { class: 'panel', style: 'flex:1 1 300px' }, h('h2', { style: 'margin-bottom:12px' }, 'Diagnósticos'),
        data.diagnostics.diagnostics.length ? data.diagnostics.diagnostics.map(diagCard) : h('div', { class: 'empty' }, 'Nada a reportar.'))),
    h('section', { class: 'panel' }, h('div', { class: 'row', style: 'align-items:center;margin-bottom:12px' }, h('h2', {}, 'Participantes'), h('span', { class: 'grow' }), pills), table),
  ];
}

// ---------- Contrato ----------
let contractTab = 'contrato';
function viewContrato() {
  const c = data.contract;
  if (!c) return [h('h1', {}, 'Contrato'), h('div', { class: 'banner soft' }, 'Esta execução não tem contrato. Suba a UI com --contract <arquivo>.')];
  const breaking = data.diff?.changes.filter((x) => x.kind === 'breaking').length ?? 0;
  const body = h('div');
  const tabs = h('div', { class: 'tabs', role: 'tablist' });
  const names = [['contrato', 'Contrato'], ['verify', 'Verify'], ['diff', data.diff ? `Diff ${data.diff.from} → ${data.diff.to}` : 'Diff'], ['exportar', 'Exportar']];
  const draw = () => {
    tabs.replaceChildren(...names.map(([k, label]) => h('button', { type: 'button', role: 'tab', 'aria-selected': String(contractTab === k), onclick: () => { contractTab = k; draw(); } }, label)));
    body.replaceChildren(...({ contrato: tabContrato, verify: tabVerify, diff: tabDiff, exportar: tabExport })[contractTab](c).filter(Boolean));
  };
  draw();
  return [
    h('div', { class: 'row', style: 'align-items:flex-end' }, h('div', {}, h('h1', {}, `Contrato · ${c.domain}`),
      h('p', { class: 'sub' }, 'choreography: 1 · versão ', c.version, ' · ', mono(`sha256 ${c.hash.slice(0, 8)}…${c.hash.slice(-4)}`), ` · conferido contra ${model().filter((r) => r.kind === 'workflow').length} definições`)),
      h('span', { class: 'grow' }), data.diff ? h('span', { class: `pill ${breaking ? 'bad' : ''}` }, `diff ${data.diff.from} → ${data.diff.to}: ${breaking} quebra(s)`) : null),
    tabs, body];
}
function tabContrato(c) {
  const fact = (f, right) => h('div', { class: 'kv' }, mono(short(f.type)), right);
  return [h('div', { class: 'row' }, h('pre', { class: 'mono', style: 'flex:3 1 520px;min-width:0' }, c.text),
    h('div', { style: 'flex:2 1 300px;min-width:0;display:flex;flex-direction:column;gap:12px' },
      h('section', { class: 'panel' }, h('h3', {}, 'Publica'), c.publishes.length ? c.publishes.map((f) => fact(f, h('span', { class: 'small', style: `color:${f.schema ? 'var(--ok)' : 'var(--warn)'}` }, f.schema ? 'schema ok' : 'sem schema'))) : h('div', { class: 'empty' }, 'Nada.')),
      h('section', { class: 'panel' }, h('h3', {}, 'Consome'), c.consumes.length ? c.consumes.map((f) => fact(f, h('span', { class: 'small muted' }, f.from ? `de ${f.from} (externo)` : 'interno'))) : h('div', { class: 'empty' }, 'Nada.'))))];
}
function tabVerify() {
  const ds = data.diagnostics.diagnostics;
  return [h('section', { class: 'panel' }, h('div', { class: 'mono small muted', style: 'padding:6px 0' }, `$ stint contract verify ${data.info.contract ?? ''}`),
    ds.length ? ds.map((d) => h('div', { class: 'check' }, tag(d.severity === 'error' ? 'erro' : 'aviso', d.severity === 'error' ? 'bad' : 'warn'),
      h('span', { class: 't' }, `${d.message} `, h('span', { class: 'muted mono small' }, fileOf(d))), h('span', { class: 'mono small muted' }, d.rule)))
      : h('div', { class: 'check' }, tag('ok', 'ok'), h('span', { class: 't' }, 'O contrato confere com as definições: nenhum erro e nenhum aviso.')))];
}
function tabDiff() {
  const d = data.diff;
  if (!d) return [h('div', { class: 'banner soft' }, 'Sem contrato anterior para comparar. Suba a UI com ', mono('--against <contrato anterior>'), '.')];
  const lv = { breaking: ['quebra', 'bad'], compatible: ['compatível', 'ok'], review: ['revisar', 'warn'] };
  const breaking = d.changes.filter((x) => x.kind === 'breaking');
  return [breaking.length ? h('div', { class: 'banner' }, h('b', { style: 'color:var(--bad)' }, 'Quebra de compatibilidade. '), breaking.map((b) => b.message).join(' · ')) : null,
    h('section', { class: 'panel' }, d.changes.length ? h('div', { class: 'scroll' }, h('table', {}, h('thead', {}, h('tr', {}, ...['Onde', 'Mudança', 'Classificação'].map((x) => h('th', {}, x)))),
      h('tbody', {}, d.changes.map((x) => h('tr', {}, h('td', { class: 'mono small' }, x.path), h('td', {}, x.message), h('td', {}, tag(...lv[x.kind] ?? [x.kind])))))))
      : h('div', { class: 'empty' }, 'Os dois contratos são iguais.'))];
}
function tabExport() {
  const pol = data.policy; const missing = pol?.missing;
  return [h('div', { class: 'row' },
    h('section', { class: 'panel', style: 'flex:1 1 380px' }, h('h3', {}, 'AsyncAPI 3'), h('p', { class: 'small muted' }, 'Para quem está fora do ecossistema Stint.'),
      h('pre', { class: 'mono' }, JSON.stringify(data.asyncapi, null, 2)), h('div', { class: 'mono small muted', style: 'margin-top:10px' }, '$ stint export asyncapi')),
    h('section', { class: 'panel', style: 'flex:1 1 380px' }, h('h3', {}, 'Política OpenShell (NemoClaw)'), h('p', { class: 'small muted' }, 'Egress mínimo para os residentes declarados no contrato.'),
      missing ? h('div', { class: 'banner soft' }, 'Faltam destinos: suba a UI com ', mono(missing.join(' <host:porta> ') + ' <host:porta>'), '.') : h('pre', { class: 'mono' }, JSON.stringify(pol, null, 2)),
      h('div', { class: 'mono small muted', style: 'margin-top:10px' }, '$ stint export openshell-policy <contrato> --blobstore <host:porta> --stint <host:porta>')))];
}

// ---------- Participantes ----------
const RUNTIME_INFO = {
  'claude-code': ['claude -p', 'nativo (--json-schema)', 'por ferramenta', 'adaptador pronto'],
  codex: ['codex exec', 'nativo (--output-schema)', 'sandbox do CLI', 'adaptador pronto'],
  copilot: ['copilot -p', 'só no harness', '--allow-tool / --deny-tool', 'adaptador pendente'],
  opencode: ['opencode run', 'só no harness', 'aprova tudo: isolamento externo obrigatório', 'adaptador pendente'],
  'openai-compatible': ['laço próprio sobre LangChain4j', 'só no harness', 'ferramentas executadas pelo harness', 'adaptador pronto'],
};
function viewParticipantes(selected) {
  const list = data.contract?.participants ?? model().map((r) => ({ id: r.id, kind: r.kind, activation: r.activation }));
  const id = selected && list.some((p) => p.id === selected) ? selected : list[0]?.id;
  const p = list.find((x) => x.id === id);
  if (!p) return [h('h1', {}, 'Participantes'), h('div', { class: 'empty' }, 'Nenhum participante.')];
  const row = model().find((r) => r.id === id) ?? { consumes: [], produces: [] };
  const pickers = h('div', { class: 'pills' }, list.map((x) => h('button', { type: 'button', 'aria-pressed': String(x.id === id), onclick: () => { location.hash = `#/participantes/${encodeURIComponent(x.id)}`; } },
    `${last(x.id)} · ${KIND[x.kind] ?? x.kind}`)));
  const out = [h('div', {}, h('h1', {}, 'Participantes'), h('div', { style: 'margin-top:12px' }, pickers)),
    h('div', { class: 'cards' },
      h('div', { class: `card ${p.kind === 'agent' ? 'agent' : p.kind === 'resident' ? 'res' : ''}` }, h('div', { class: 'k' }, 'Tipo'), h('div', { class: 'v', style: 'font-size:16px' }, p.kind === 'agent' ? 'agente · harness' : p.kind === 'resident' ? 'residente · A2A' : 'workflow')),
      h('div', { class: 'card' }, h('div', { class: 'k' }, 'Consome → produz'), h('div', { class: 'mono small', style: 'margin-top:4px' }, row.consumes.map((f) => h('div', {}, short(f))), '→', row.produces.map((f) => h('div', {}, short(f))))),
      h('div', { class: 'card' }, h('div', { class: 'k' }, 'Ativação'), h('div', { class: 'v', style: 'font-size:16px' }, p.activation),
        h('div', { class: 'd' }, p.launch ? `orçamento ${p.launch.budget || 'não declarado'}${p.launch.prewarm ? ' · prewarm: next' : ''}` : p.kind === 'resident' ? 'o launcher não sobe nada' : 'sem orçamento próprio')),
      h('div', { class: 'card' }, h('div', { class: 'k' }, 'Teto de sensibilidade'), h('div', { class: 'v', style: 'font-size:16px' }, p.harness?.ceiling ?? p.resident?.ceiling ?? 'não declarado'),
        h('div', { class: 'd' }, p.harness ? 'payload como arquivo anexado' : '')))];
  if (p.harness) out.push(harnessPanel(p));
  if (p.tools || p.humanPoints || p.subagents || p.fanout || p.escalation) out.push(h('div', { class: 'row' }, toolsPanel(p), orchestrationPanel(p)));
  if (p.resident) out.push(...residentPanels(p));
  const problems = problemsOf(id);
  if (problems.length) out.push(h('section', { class: 'panel' }, h('h2', { style: 'margin-bottom:12px' }, `Diagnósticos sobre ${last(id)}`), problems.map(diagCard)));
  return out;
}
function harnessPanel(p) {
  return h('section', { class: 'panel' }, h('h2', {}, 'Runtimes do harness'),
    h('p', { class: 'small muted' }, 'Ordem de preferência do contrato. O harness valida schema, isola e corta por orçamento em todos, independentemente das flags.'),
    h('div', { class: 'scroll' }, h('table', {}, h('thead', {}, h('tr', {}, ...['Runtime', 'Modo headless', 'Schema de saída', 'Permissões', 'Neste build', 'No contrato'].map((c) => h('th', {}, c)))),
      h('tbody', {}, p.harness.runtimes.map((r, i) => { const info = RUNTIME_INFO[r] ?? ['?', '?', '?', 'desconhecido'];
        return h('tr', {}, h('td', {}, h('b', {}, r)), h('td', { class: 'mono small' }, info[0]), h('td', {}, info[1]), h('td', {}, info[2]), h('td', {}, tag(info[3], info[3].includes('pendente') ? 'warn' : 'ok')), h('td', {}, tag(`${i + 1}º`, 'agent'))); })))));
}
function toolsPanel(p) {
  const t = p.tools;
  return h('section', { class: 'panel', style: 'flex:1 1 380px' }, h('h2', { style: 'margin-bottom:12px' }, 'Ferramentas'),
    t ? [h('div', { class: 'small muted' }, 'INLINE · DENTRO DO AGENTE'), t.inline.length ? t.inline.map((x) => kv(mono(x), '')) : h('div', { class: 'empty' }, 'nenhuma'),
      h('div', { class: 'small muted', style: 'margin-top:12px' }, 'TASKS · VIRAM STEPS DO ENGINE'), t.tasks.length ? t.tasks.map((x) => kv(mono(x), '')) : h('div', { class: 'empty' }, 'nenhuma')]
      : h('div', { class: 'empty' }, 'Sem ferramentas declaradas.'));
}
function orchestrationPanel(p) {
  const parts = [];
  if (p.humanPoints) parts.push(h('div', { class: 'small muted' }, 'PONTOS HUMANOS'), p.humanPoints.map((x) => kv(mono(`${x.id} · ${x.on}`), `espera ${x.timeout ?? '—'} · se ninguém responder: ${x.onTimeout ?? '—'}`)));
  if (p.subagents) parts.push(h('div', { class: 'small muted', style: 'margin-top:12px' }, 'SUBAGENTES'), p.subagents.map((x) => kv(mono(`${x.id} · ${x.runtime}`), `${x.role} · até ${x.maxCalls} chamadas`)));
  if (p.fanout) parts.push(h('div', { class: 'small muted', style: 'margin-top:12px' }, 'FAN-OUT'), kv('concorrência', String(p.fanout.concurrency)), kv('join', p.fanout.join));
  if (p.escalation) parts.push(h('div', { class: 'small muted', style: 'margin-top:12px' }, 'ESCALAÇÃO'), kv(`quando ${p.escalation.when}`, `para ${p.escalation.to} · até ${p.escalation.maxCalls} chamadas`));
  return h('section', { class: 'panel', style: 'flex:1 1 380px' }, h('h2', { style: 'margin-bottom:12px' }, 'Orquestração'), parts.length ? parts : h('div', { class: 'empty' }, 'Sem subagentes, fan-out, escalação ou pontos humanos.'));
}
function residentPanels(p) {
  const r = p.resident;
  return [h('div', { class: 'row' },
    h('section', { class: 'panel res', style: 'flex:1 1 380px' }, h('h2', {}, `Agent Card · ${last(p.id)}`), h('p', { class: 'mono small', style: 'color:#C9B6F2' }, r.card),
      kv('Protocolo', r.protocol), kv('Skill', mono(r.skill)), kv('Consome', mono(short(r.consumes))), kv('Produz', mono(short(r.produces))), kv('Teto', r.ceiling ?? 'não declarado'),
      kv('Ativação', 'resident · o launcher não sobe nada'),
      h('div', { class: 'banner soft small', style: 'margin-top:10px' }, 'O card não foi buscado nesta tela. Para conferir versão, skill, push e assinatura: ', mono('stint contract verify --check-cards'), '.')),
    h('section', { class: 'panel', style: 'flex:1 1 380px' }, h('h2', { style: 'margin-bottom:12px' }, 'Fronteira de confiança'),
      ...[['Schema na entrada.', `O artifact só vira ${short(r.produces)} depois de validado contra o schema do contrato.`],
        ['Teto de sensibilidade.', `Dado acima de ${r.ceiling ?? 'o teto'} não é enviado a este residente.`],
        ['Token por peer.', 'Exclusivo deste contrato, nunca o token do gateway do agente.'],
        ['Produtor declarado.', `Mensagens A2A deste residente só publicam ${short(r.produces)}.`],
        ['Auditoria.', 'Todo fato carrega o ator (card) e o causationid.']].map(([a, b]) => h('p', { style: 'margin:0 0 10px' }, h('b', {}, a), ' ', h('span', { class: 'muted' }, b))))),
    h('section', { class: 'panel' }, h('h2', { style: 'margin-bottom:12px' }, 'Estados da task A2A → engine'),
      h('div', { class: 'cards' }, ...[['submitted / working', 'a instância espera; o id da task é guardado com o correlationid'], ['input-required', 'espera como listen; a resposta volta na mesma task'],
        ['completed', 'o artifact validado vira o result e retoma a instância'], ['failed / rejected / canceled', 'categoria de erro do engine; cancelar a instância envia CancelTask']]
        .map(([a, b]) => h('div', { class: 'card' }, h('div', { class: 'mono small', style: 'color:#C9B6F2' }, a), h('div', { style: 'margin-top:6px' }, b)))))];
}

// ---------- Simulação ----------
let simStep = 0;
function viewSimulacao() {
  const t = data.timeline;
  if (!t) return [h('div', {}, h('h1', {}, 'Simulação da cadeia'), h('p', { class: 'sub' }, 'Dispara um fato no bundle local e mostra a cadeia por chainid.')),
    h('div', { class: 'banner soft' }, 'Nenhuma simulação nesta execução. Suba a UI com ', mono('--start <namespace:nome> [--input <arquivo>] [--fixtures <arquivo>]'), '.')];
  const steps = t.steps; simStep = Math.min(Math.max(simStep, 0), steps.length);
  const list = h('section', { class: 'panel' }, h('h2', { style: 'margin-bottom:6px' }, 'Linha do tempo')); const progress = h('div', { class: 'small', style: 'color:var(--soft)' });
  const draw = () => {
    progress.textContent = simStep >= steps.length ? 'Cadeia concluída.' : `Passo ${simStep} de ${steps.length}`;
    list.replaceChildren(h('h2', { style: 'margin-bottom:6px' }, 'Linha do tempo'), ...steps.map((x, i) => h('div', { class: `tl${i < simStep ? '' : ' future'}` }, h('span', { class: 'dot' }),
      h('span', { class: 'who mono' }, x.name ?? ''), tag(x.kind ?? ''), x.via === 'handler' ? tag('residente A2A', 'resident') : null, h('span', { class: 't' }, [x.status ? `[${x.status}]` : null, x.chainId ? `cadeia ${x.chainId}` : null].filter(Boolean).join(' · ')))));
  };
  const chains = [...new Set(steps.map((x) => x.chainId).filter(Boolean))];
  simStep = simStep || steps.length; draw();
  return [h('div', {}, h('h1', {}, 'Simulação da cadeia'), h('p', { class: 'sub' }, 'O resultado real de uma execução em memória; cada tarefa é respondida por fixture ou, na PoC, por um residente A2A.')),
    h('div', { class: 'row' }, h('div', { class: 'card', style: 'flex:1 1 280px' }, h('div', { class: 'k' }, 'chainid'), h('div', { class: 'mono' }, chains.join(', ') || '—'),
      h('div', { class: 'pills', style: 'margin-top:10px' }, h('button', { type: 'button', class: 'primary', onclick: () => { simStep = Math.min(steps.length, simStep + 1); draw(); } }, 'Próximo passo'),
        h('button', { type: 'button', onclick: () => { simStep = steps.length; draw(); } }, 'Rodar tudo'), h('button', { type: 'button', onclick: () => { simStep = 0; draw(); } }, 'Reiniciar')), progress),
      h('div', { class: 'card', style: 'flex:1 1 200px' }, h('div', { class: 'k' }, 'Passos'), h('div', { class: 'v' }, String(steps.length)))), list];
}

// ---------- Agentes ----------
function viewAgentes() {
  const a = data.agents; const st = { implemented: 'ok', 'not implemented': 'warn', 'tests only': '' };
  const stl = { implemented: 'implementado', 'not implemented': 'não implementado', 'tests only': 'só testes' };
  return [h('div', {}, h('h1', {}, 'Agentes, MCP e A2A'), h('p', { class: 'sub' }, 'Como agentes de código usam a CLI, como agentes sempre ativos conversam com os contratos e onde os steps sobem.')),
    h('div', { class: 'row' },
      h('section', { class: 'panel', style: 'flex:1 1 420px' }, h('div', { class: 'row', style: 'align-items:center' }, h('h2', {}, 'stint mcp'), tag(`stdio · ${a.mcpTools.length} ferramentas`)),
        h('p', { class: 'small muted' }, 'Mesmas respostas do --json. Nenhuma ferramenta escreve no repositório.'),
        a.mcpTools.map((t) => h('div', { class: 'kv' }, mono(t.name), h('span', { class: 'small', style: 'color:var(--soft)' }, t.description))),
        h('div', { class: 'small muted', style: 'margin-top:12px' }, 'Configuração comum aos agentes'),
        h('pre', { class: 'mono', style: 'margin-top:6px' }, '{ "mcpServers": { "stint": { "command": "stint", "args": ["mcp"] } } }')),
      h('section', { class: 'panel', style: 'flex:1 1 420px' }, h('h2', { style: 'margin-bottom:12px' }, 'Launchers'),
        h('p', { class: 'small muted' }, 'Onde cada step sobe quando o invoke chega.'),
        a.launchers.map((l) => h('div', { class: 'kv' }, h('span', {}, h('b', {}, l.name), h('div', { class: 'small muted' }, l.description)), tag(stl[l.state] ?? l.state, st[l.state] ?? '')))),
    ),
    h('section', { class: 'panel res' }, h('h2', {}, 'Residentes A2A do contrato'),
      h('p', { class: 'small', style: 'color:#C9B6F2' }, 'Agentes sempre ativos que participam por A2A. A rota de entrada e o card gerado existem no módulo stint-a2a; esta execução não os serve.'),
      a.residents.length ? a.residents.map((r) => h('div', { class: 'kv' }, h('span', {}, h('a', { href: `#/participantes/${encodeURIComponent(r.id)}` }, r.id)),
        h('span', { class: 'small' }, `skill ${r.skill} · publica ${short(r.produces)}`))) : h('div', { class: 'empty' }, 'Este contrato não declara residentes.'))];
}

// ---------- router ----------
function route() {
  const [, key = 'mapa', arg] = location.hash.split('/');
  const view = document.getElementById('view');
  document.querySelectorAll('nav a').forEach((a) => a.classList.toggle('on', a.dataset.key === key));
  const body = ({ mapa: viewMapa, contrato: viewContrato, participantes: () => viewParticipantes(arg && decodeURIComponent(arg)), simulacao: viewSimulacao, agentes: viewAgentes })[key] ?? viewMapa;
  view.replaceChildren(...body().filter(Boolean));
  window.scrollTo(0, 0);
}

function load() {
  return Promise.all(['info', 'graph', 'diagnostics', 'contract', 'overview', 'diff', 'timeline', 'agents', 'export/asyncapi', 'export/openshell-policy'].map((n) => get(`/api/${n}`)))
    .then(([info, graph, diagnostics, contract, overview, diff, timeline, agents, asyncapi, policy]) => {
      Object.assign(data, { info, graph, diagnostics, contract, overview, diff, timeline, agents, asyncapi, policy });
      drawShell(); route();
    }).catch((e) => {
      document.getElementById('view').replaceChildren(h('h1', {}, 'Não deu para carregar'),
        h('div', { class: 'banner' }, h('b', { style: 'color:var(--bad)' }, 'Erro. '), String(e.message)),
        h('p', { class: 'muted' }, 'Corrija o arquivo e use "Recarregar".'));
    });
}
document.getElementById('reload').addEventListener('click', load);
window.addEventListener('hashchange', route);
load();
