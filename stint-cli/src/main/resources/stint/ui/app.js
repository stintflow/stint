// SDD 4.4: a static, read-only page. No framework and no build step: four GETs and plain DOM. Reading it as lists —
// who starts on what, who emits what — beats a drawing in which every line crosses every other one.
'use strict';

const get = (path) => fetch(path, { headers: { Accept: 'application/json' } }).then((r) => r.json());
const h = (tag, attrs = {}, ...kids) => {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  for (const kid of kids.flat()) if (kid != null) node.append(kid);
  return node;
};
const short = (id) => id.replace(/^io\.stintflow\./, '').replace(/\.v\d+$/, '');
const name = (id) => (id.includes(':') ? id.split(':').pop() : short(id));

const state = { graph: null, report: null, by: {}, kind: {} };

function index(graph) {
  const starts = {}; const emits = {}; const startedBy = {}; const producedBy = {};
  const add = (m, k, v) => (m[k] ??= []).push(v);
  for (const n of graph.nodes) state.kind[n.id] = n.kind;
  for (const e of graph.edges) {
    if (e.kind === 'produces') { add(emits, e.from, e.to); add(producedBy, e.to, e.from); }
    if (e.kind === 'starts') { add(starts, e.to, e.from); add(startedBy, e.from, e.to); }
  }
  state.by = { starts, emits, startedBy, producedBy };
  state.participants = graph.nodes.filter((n) => n.kind !== 'event').map((n) => n.id).sort();
  state.facts = graph.nodes.filter((n) => n.kind === 'event').map((n) => n.id).sort();
}

const href = (id) => `#${encodeURIComponent(id)}`;
const link = (id) => h('a', { href: href(id), title: id }, h('span', { class: `dot${state.kind[id] === 'event' ? ' fact' : ''}` }), name(id));
const list = (ids, empty) => (ids && ids.length ? ids.map(link) : [h('span', { class: 'none' }, empty)]);
const box = (title, ...kids) => h('div', { class: 'box' }, h('h4', {}, title), ...kids);

function problemsOf(id) {
  return state.report.diagnostics.filter((d) => d.message.includes(id));
}

function drawNav() {
  const q = document.getElementById('filter').value.trim().toLowerCase();
  const current = decodeURIComponent(location.hash.slice(1));
  const fill = (target, ids, withCount) => {
    const ul = document.getElementById(target);
    ul.replaceChildren();
    for (const id of ids.filter((i) => !q || i.toLowerCase().includes(q))) {
      const count = withCount ? problemsOf(id).length : 0;
      ul.append(h('li', {}, h('a', { href: href(id), title: id, class: id === current ? 'on' : '' },
        h('span', {}, name(id)), count ? h('span', { class: 'n' }, String(count)) : null)));
    }
  };
  fill('participants', state.participants, true);
  fill('facts', state.facts, false);
}

function overview() {
  const rows = state.participants.map((id) => h('tr', {},
    h('td', {}, link(id)),
    h('td', {}, state.by.starts[id] ? state.by.starts[id].map(link) : h('span', { class: 'none' }, 'started by hand')),
    h('td', {}, state.by.emits[id] ? state.by.emits[id].map(link) : h('span', { class: 'none' }, '—'))));
  return [
    h('h3', {}, 'Who starts on what, and what each one emits'),
    h('div', { class: 'sub' }, 'Pick a participant or a fact on the left to see its neighbours.'),
    h('table', {}, h('thead', {}, h('tr', {}, h('th', {}, 'Participant'), h('th', {}, 'Starts on'), h('th', {}, 'Emits'))),
      h('tbody', {}, rows)),
  ];
}

function participant(id) {
  const problems = problemsOf(id);
  return [
    h('h3', {}, name(id)), h('div', { class: 'sub' }, `${state.kind[id]} · ${id}`),
    h('div', { class: 'flow' },
      box('Starts on', ...list(state.by.starts[id], 'nothing: started by hand')),
      h('div', { class: 'arrow' }, '→'),
      box('Emits', ...list(state.by.emits[id], 'nothing'))),
    problems.length ? h('h2', {}, `Diagnostics about it (${problems.length})`) : null,
    ...problems.map((d) => h('div', { class: d.severity }, `[${d.rule}] ${d.message}`)),
  ];
}

function fact(id) {
  const consumers = state.by.startedBy[id];
  return [
    h('h3', {}, short(id)), h('div', { class: 'sub' }, `fact · ${id}`),
    h('div', { class: 'flow' },
      box('Produced by', ...list(state.by.producedBy[id], 'nobody in these definitions')),
      h('div', { class: 'arrow' }, '→'),
      box('Starts', ...list(consumers, 'nobody listens'))),
  ];
}

function drawDetail() {
  const id = decodeURIComponent(location.hash.slice(1));
  const target = document.getElementById('detail');
  target.replaceChildren(...(!id || !(id in state.kind) ? overview() : state.kind[id] === 'event' ? fact(id) : participant(id)));
}

function drawDiagnostics(report) {
  document.getElementById('counts').textContent = `${report.errors} error(s), ${report.warnings} warning(s)`;
  const target = document.getElementById('diagnostics');
  target.replaceChildren();
  const groups = new Map();
  for (const d of report.diagnostics) {
    const key = `${d.severity}|${d.rule}`;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(d);
  }
  for (const [key, items] of groups) {
    const [severity, rule] = key.split('|');
    const details = h('details', { class: severity }, h('summary', {}, `${rule} · ${items.length}`),
      h('ul', {}, items.map((d) => h('li', {}, `${d.message} (${d.file.split('/').pop()}:${d.line})`))));
    if (severity === 'error') details.open = true;
    target.append(details);
  }
  if (!groups.size) target.append(h('div', { class: 'sub' }, 'Nothing to report.'));
}

function drawTimeline(timeline) {
  if (!timeline) return;
  document.getElementById('timeline-section').hidden = false;
  const ol = document.getElementById('timeline');
  for (const s of timeline.steps) {
    ol.append(h('li', {}, `${s.kind} ${s.name}${s.status ? ` [${s.status}]` : ''}${s.chainId ? ` · chain ${s.chainId}` : ''}`));
  }
}

const redraw = () => { drawNav(); drawDetail(); };

Promise.all([get('/api/graph'), get('/api/diagnostics'), get('/api/contract'), get('/api/timeline')]).then(
  ([graph, report, contract, timeline]) => {
    state.graph = graph; state.report = report;
    index(graph);
    document.getElementById('summary').textContent =
      `${state.participants.length} participants · ${state.facts.length} facts`;
    if (contract) document.getElementById('contract').textContent = `${contract.domain} ${contract.version}`;
    drawDiagnostics(report);
    drawTimeline(timeline);
    redraw();
    window.addEventListener('hashchange', redraw);
    document.getElementById('filter').addEventListener('input', drawNav);
  },
);
