const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => [...r.querySelectorAll(s)];
const esc = (v) => String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const ownerOf = (k) => (Number(k) % 2 === 0 ? 2 : 3);

// The UI uses lowercase option values; the backend expects MySQL level names.
const ISO = { read_uncommitted: 'READ UNCOMMITTED', read_committed: 'READ COMMITTED', read_repeatable: 'REPEATABLE READ', serializable: 'SERIALIZABLE' };
const ISO_REV = Object.fromEntries(Object.entries(ISO).map(([k, v]) => [v, k]));
const CANCELLED = { unchanged: '', no: '0', yes: '1' };
const CANCELLED_REV = { 0: 'no', 1: 'yes' };

const isoSel = $('#isolation select');
const originSel = $('#node_val');
const keyIn = $('#key');
const dateIn = $('#date_key input');
const stationIn = $('#station_key input');
const delayIn = $('#arrival_delay input');
const cancelledSel = $('#cancelled_options');
const holdIn = $('#hold');
const runBtn = $('#run');
const summaryEl = $('#summary');
const outEl = $('#out');
const badge = $('#badge');
const drawer = $('#results');
const bar = $('#resultbar');

const state = {
  op: 'read', nodes: [], browseOffset: 0, busy: false, raw: false, kind: '', pinned: false, tab: 'txn',
  history: [], histSel: new Set(),
};

/* ================================================================ api + feedback */
async function api(method, url, body) {
  const res = await fetch('/api' + url, { method, headers: { 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw Object.assign(new Error(data.error || res.statusText), { data, status: res.status });
  return data;
}

function toast(msg, isErr) {
  const t = document.createElement('div');
  t.className = 'toast' + (isErr ? ' err' : '');
  t.textContent = msg;
  $('#toasts').appendChild(t);
  setTimeout(() => t.remove(), 3800);
}

function download(name, text, mime) {
  const a = document.createElement('a');
  a.href = URL.createObjectURL(new Blob([text], { type: mime }));
  a.download = name; document.body.appendChild(a); a.click(); a.remove();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}

function setBadge(kind, text) {
  state.kind = kind || '';
  for (const b of [badge, $('#barBadge')]) {
    b.hidden = !kind;
    b.className = 'badge ' + (kind || '');
    b.textContent = text || '';
  }
}

/* Results are shown in two layers: a one-line bar that is always in view, and a details drawer. */
function setDrawer(open) {
  drawer.classList.toggle('open', open);
  document.body.classList.toggle('drawer-open', open);
  if (open) bar.hidden = true;
}
function present(text, { open = false } = {}) {
  $('#barText').textContent = text;
  bar.dataset.kind = state.kind || '';
  bar.hidden = false;
  if (open || state.pinned) setDrawer(true);
  else if (drawer.classList.contains('open')) bar.hidden = true;
}
function setPinned(p) {
  state.pinned = p;
  document.body.classList.toggle('pinned', p);
  $('#pinResults').textContent = p ? 'Unpin' : 'Pin';
}
function syncRaw() {
  outEl.hidden = !state.raw;
  $('#toggleRaw').textContent = state.raw ? 'Hide raw JSON' : 'Raw JSON';
}

/* ================================================================ result rendering */
const json = (d) => `<pre>${esc(JSON.stringify(d, null, 2))}</pre>`;
const chips = (arr) => (arr && arr.length ? arr.map((n) => `<span class="chip">Node ${esc(n)}</span>`).join('') : '<span class="muted">none</span>');
const kv = (pairs) => `<dl class="kv">${pairs.filter((p) => p[1] !== undefined).map(([k, v]) => `<dt>${esc(k)}</dt><dd>${v}</dd>`).join('')}</dl>`;
const fmtCancelled = (v) => (v == null ? '–' : (v ? 'Yes' : 'No'));
const fmtTime = (iso) => new Date(iso).toLocaleString();

function rowCard(row) {
  if (!row) return '<p class="muted">Row not found on this replica.</p>';
  return kv([
    ['Key', esc(row.stop_event_key)], ['Date', esc(row.date_key)], ['Station', esc(row.station_key)],
    ['Delay (min)', esc(row.arrival_delay_min ?? '–')], ['Cancelled', fmtCancelled(row.arrival_cancelled)],
    ['Version', esc(row.version)],
  ]);
}

function consistencyHtml(c) {
  if (!c || !c.nodes) return '';
  const rows = Object.entries(c.nodes).map(([n, v]) => `<tr><td>Node ${n}</td><td>${v.count}</td><td>${esc(v.checksum)}</td></tr>`).join('');
  const frag = Object.entries(c.fragments || {}).map(([k, v]) =>
    `<tr><td>${k} vs central</td><td>${v.central.count} / ${v.local.count}</td><td class="${v.match ? 'flag-ok' : 'flag-bad'}">${v.match ? 'Match' : 'Differs'}</td></tr>`).join('');
  return `<h4>Consistency <span class="${c.consistent ? 'flag-ok' : 'flag-bad'}">${c.consistent ? '✔ consistent' : '✘ not consistent'}</span></h4>
    <table><thead><tr><th>Node</th><th>Rows</th><th>Checksum</th></tr></thead><tbody>${rows}</tbody></table>
    <table style="margin-top:8px"><thead><tr><th>Fragment</th><th>Rows (central / local)</th><th>Result</th></tr></thead><tbody>${frag}</tbody></table>
    ${c.totalMatch === false ? '<p class="err-text">Node 1 row count ≠ Node 2 + Node 3.</p>' : ''}
    ${c.simulatedDown && c.simulatedDown.length ? `<p class="muted">Simulated down: ${chips(c.simulatedDown)}</p>` : ''}`;
}

/* ---- isolation comparison renderer ---- */
function bars(title, items, fmt) {
  const max = Math.max(...items.map((i) => i.value || 0), 1);
  return `<div class="bars"><h4>${esc(title)}</h4>${items.map((i) => `<div class="bar-row"><span>${esc(i.label)}</span><span class="bar-track"><span class="bar-fill ${i.best ? 'best' : ''}" style="width:${Math.round(((i.value || 0) / max) * 100)}%"></span></span><span class="bar-v">${i.value == null ? '–' : fmt(i.value)}</span></div>`).join('')}</div>`;
}
function compareHtml(rep) {
  const cases = [...new Set(rep.levels.flatMap((l) => Object.keys(l.cases)))];
  const head = `<tr><th>Isolation level</th>${cases.map((c) => `<th>${esc(c.replace('concurrency-', 'conc. '))}</th>`).join('')}<th>Dirty reads</th><th>Non-rep. reads</th><th>Throughput (tps)</th><th>Avg (ms)</th><th>p95 (ms)</th><th>Deadlock retries</th><th>Errors</th></tr>`;
  const body = rep.levels.map((l) => {
    const b = l.benchmark || {}, a = l.anomalies;
    return `<tr><td><strong>${esc(l.level)}</strong></td>${cases.map((c) => { const r = l.cases[c]; return `<td class="${r ? (r.pass ? 'flag-ok' : 'flag-bad') : ''}" title="${esc(r && r.error || '')}">${r ? (r.pass ? '✔' : '✘') : '–'}</td>`; }).join('')}
      <td class="${a && a.dirtyReads ? 'diffcell' : ''}">${a ? a.dirtyReads : '–'}</td><td class="${a && a.nonRepeatableReads ? 'diffcell' : ''}">${a ? a.nonRepeatableReads : '–'}</td>
      <td>${b.throughputTps ?? '–'}</td><td>${b.avgLatencyMs ?? '–'}</td><td>${b.p95LatencyMs ?? '–'}</td><td>${b.deadlockRetries ?? '–'}</td><td>${b.errors ?? '–'}</td></tr>`;
  }).join('');
  const withB = rep.levels.filter((l) => l.benchmark);
  const bestTps = withB.length ? Math.max(...withB.map((l) => l.benchmark.throughputTps)) : null;
  const bestP95 = withB.length ? Math.min(...withB.map((l) => l.benchmark.p95LatencyMs)) : null;
  let charts = '';
  if (withB.length) {
    charts = bars('Throughput (higher is better)', withB.map((l) => ({ label: l.level, value: l.benchmark.throughputTps, best: l.benchmark.throughputTps === bestTps })), (v) => v + ' tps')
      + bars('p95 latency (lower is better)', withB.map((l) => ({ label: l.level, value: l.benchmark.p95LatencyMs, best: l.benchmark.p95LatencyMs === bestP95 })), (v) => v + ' ms');
  }
  const notes = [];
  const dirty = rep.levels.filter((l) => l.anomalies && l.anomalies.dirtyReads).map((l) => l.level);
  const nonrep = rep.levels.filter((l) => l.anomalies && l.anomalies.nonRepeatableReads).map((l) => l.level);
  if (rep.levels.some((l) => l.anomalies)) {
    notes.push(dirty.length ? `Dirty reads observed at: ${dirty.join(', ')}.` : 'No dirty reads at any tested level.');
    notes.push(nonrep.length ? `Non-repeatable reads observed at: ${nonrep.join(', ')}.` : 'No non-repeatable reads at any tested level.');
  }
  if (withB.length > 1) notes.push(`Highest throughput: ${withB.find((l) => l.benchmark.throughputTps === bestTps).level} (${bestTps} tps). Lowest p95: ${withB.find((l) => l.benchmark.p95LatencyMs === bestP95).level} (${bestP95} ms).`);
  const failed = rep.levels.filter((l) => Object.values(l.cases).some((c) => !c.pass)).map((l) => l.level);
  if (failed.length) notes.push(`Some cases failed at: ${failed.join(', ')} (hover a ✘ for the reason).`);
  return `<div class="table-wrap"><table><thead>${head}</thead><tbody>${body}</tbody></table></div>${charts}${notes.length ? `<h4>Takeaways</h4><ul class="takeaways">${notes.map((n) => `<li>${esc(n)}</li>`).join('')}</ul>` : ''}
    <p class="muted">Benchmark: ${esc(rep.params.clients)} clients, ${esc(rep.params.ops)} operations. Run at ${esc(fmtTime(rep.at))}.</p>`;
}

/* ---- main renderer: fills the drawer, the bar and the history ---- */
function render(data, label, opts = {}) {
  outEl.textContent = JSON.stringify(data, null, 2);
  let html = label ? `<p><strong>${esc(label)}</strong></p>` : '';
  let head = label || 'Done', open = false, kind = 'result';

  if (data && data.type === 'isolation-compare') {
    html += compareHtml(data); kind = 'compare'; head = `Isolation comparison: ${data.levels.length} level(s)`; open = true;
    setBadge('pass', 'Compared');
  } else if (data && data.steps) {                                      // experiment report
    html += `<p class="muted">${esc(data.description)}</p>`;
    html += kv([['Isolation', esc(data.isolation)], ...(data.anomalies ? [['Anomalies', `${data.anomalies.dirtyReads} dirty, ${data.anomalies.nonRepeatableReads} non-repeatable`]] : []),
      ...(data.metrics ? [['Throughput', `${data.metrics.throughputTps} tps (avg ${data.metrics.avgLatencyMs} ms, p95 ${data.metrics.p95LatencyMs} ms, ${data.metrics.deadlockRetries} deadlock retries)`]] : []),
      ...(data.leftDown && data.leftDown.length ? [['Left down', chips(data.leftDown)]] : [])]);
    html += data.steps.map((s) => `<details class="step"><summary><span class="n">${s.step}.</span>${esc(s.title)}</summary>${s.data !== undefined ? json(s.data) : ''}</details>`).join('');
    html += consistencyHtml(data.consistency);
    setBadge(data.pass ? 'pass' : 'fail', data.pass ? 'Passed' : 'Failed');
    kind = 'experiment'; head = `${data.scenario}${data.variant ? ' (' + data.variant + ')' : ''}: ${data.pass ? 'passed' : 'failed'}`; open = true;
  } else if (data && data.nodes && data.fragments) {                    // consistency check
    html += consistencyHtml(data);
    setBadge(data.consistent ? 'pass' : 'fail', data.consistent ? 'Consistent' : 'Inconsistent');
    kind = 'consistency'; head = data.consistent ? 'All nodes are consistent' : 'Nodes are NOT consistent'; open = true;
  } else if (data && data.servedBy !== undefined) {                     // read
    html += kv([['Served by', `Node ${data.servedBy}`], ['Requested at', `Node ${data.origin}`], ['Owner fragment', `Node ${data.owner}`], ['Isolation', esc(data.isolation)], ['Time', `${data.ms} ms`]]);
    html += '<h4>Row</h4>' + rowCard(data.row);
    if (data.secondRead !== null && data.secondRead !== undefined) html += '<h4>Second read (same transaction)</h4>' + rowCard(data.secondRead);
    if (data.tried && data.tried.length) html += `<p class="muted">Skipped: ${data.tried.map((t) => `Node ${t.node} (${t.skipped})`).join(', ')}</p>`;
    setBadge('pass', 'Read');
    kind = 'read'; head = `Row ${data.key} read from Node ${data.servedBy}` + (data.row ? ` (v${data.row.version}, delay ${data.row.arrival_delay_min ?? '–'})` : ': not found');
  } else if (data && data.appliedOn) {                                  // write
    html += kv([['Operation', `${esc(data.op)} on row ${esc(data.key)}`], ['New version', esc(data.version)], ['Applied on', chips(data.appliedOn)],
      ['Queued for replay', data.pendingFor.length ? chips(data.pendingFor) : '<span class="muted">nothing</span>'], ['Isolation', esc(data.isolation)], ['Time', `${data.ms} ms`]]);
    if (data.pendingFor.length) html += '<p class="muted">A replica was unreachable; the change is in the replication log and will be applied when it recovers.</p>';
    setBadge('pass', 'Committed');
    kind = 'write'; head = `${data.op} row ${data.key} committed on Node ${data.appliedOn.join(', ')}` + (data.pendingFor.length ? ` · queued for Node ${data.pendingFor.join(', ')}` : '');
  } else if (data && data.replay) {                                     // recovery report
    html += kv([['Node', `Node ${data.node}`], ['Pending before', esc(data.pendingBefore.total)], ['Applied', esc(data.replay.applied)], ['Failed', esc(data.replay.failed)], ['Pending after', esc(data.pendingAfter.total)]]);
    const okR = data.pendingAfter.total === 0;
    setBadge(okR ? 'pass' : 'fail', okR ? 'Recovered' : 'Still pending');
    kind = 'recovery'; head = `Node ${data.node} recovered · ${data.replay.applied} change(s) replayed` + (data.pendingAfter.total ? `, ${data.pendingAfter.total} still pending` : '');
    open = true;
  } else if (data && data.rows) {
    html += `<p>${data.rows.length} row(s) from Node ${esc(data.node)}.</p>`; setBadge();
  } else {
    html += json(data); setBadge();
  }

  summaryEl.innerHTML = html;
  syncRaw();
  present(head, { open: open && !opts.quiet });
  if (!opts.noRecord) recordHistory({ kind, title: head, ok: state.kind === 'pass' ? true : state.kind === 'fail' ? false : null, isolation: data && data.isolation, data });
}

function renderError(e) {
  outEl.textContent = 'Error: ' + e.message;
  summaryEl.innerHTML = `<p class="err-text"><strong>${esc(e.message)}</strong></p>` +
    (e.status === 503 ? '<p class="muted">A node is unreachable. Use the node cards above to recover it, or connect via another node.</p>' : '') +
    (e.status === 409 ? '<p class="muted">The row already exists, or the data isn’t loaded yet.</p>' : '') +
    (e.status === 404 ? '<p class="muted">No reachable replica holds this key.</p>' : '');
  setBadge('fail', 'Failed');
  present(e.message);
  toast(e.message, true);
  syncRaw();
}

/* ================================================================ busy wrapper */
async function busy(btn, fn, { runningText } = {}) {
  if (state.busy) return;
  state.busy = true;
  const label = btn && btn.textContent;
  if (btn) { btn.disabled = true; if (runningText) btn.textContent = runningText; }
  try { await fn(); } catch (e) { renderError(e); } finally {
    state.busy = false;
    if (btn) { btn.disabled = false; if (runningText) btn.textContent = label; }
    validate(); refresh();
    if (state.tab === 'log') loadLog(true);
  }
}

/* ================================================================ transaction form */
const OPS = {
  read:   { label: 'Run read',   hint: 'Read a row. It is served by the connected node if it holds the key, otherwise by another replica.', key: true,       fields: false },
  insert: { label: 'Run insert', hint: 'Insert a new row. Leave the key empty to generate one. Date and station are required.',              key: 'optional', fields: true },
  update: { label: 'Run update', hint: 'Update a row. Only filled fields change; Read a row first to pre-fill its current values.',           key: true,       fields: true },
  delete: { label: 'Run delete', hint: 'Delete a row from every replica (queued for replicas that are down).',                                key: true,       fields: false },
};

function setOp(op) {
  state.op = op;
  $$('#ops [data-op]').forEach((b) => b.classList.toggle('active', b.dataset.op === op));
  // Hold locks lives in the same grid and applies to every operation, so only the row fields are toggled.
  $$('#date_key, #station_key, #arrival_delay, #cancelled').forEach((f) => { f.hidden = !OPS[op].fields; });
  keyIn.placeholder = OPS[op].key === 'optional' ? 'auto-generated if empty' : '1-20000';
  $('#opHint').textContent = OPS[op].hint;
  runBtn.textContent = OPS[op].label;
  validate();
}

function validate() {
  const key = keyIn.value.trim(), cfg = OPS[state.op];
  let ok = true;
  const keyBad = key !== '' && !/^\d+$/.test(key);
  keyIn.classList.toggle('invalid', keyBad);
  if (keyBad) ok = false;
  if (cfg.key === true && key === '') ok = false;
  if (state.op === 'insert' && (!dateIn.value.trim() || !stationIn.value.trim())) ok = false;
  for (const el of [dateIn, stationIn, delayIn]) {
    const bad = el.value.trim() !== '' && Number.isNaN(Number(el.value.trim()));
    el.classList.toggle('invalid', bad); if (bad) ok = false;
  }
  runBtn.disabled = !ok || state.busy;
  $('#ownerHint').textContent = key && !keyBad
    ? `Held by Node 1 (central) and Node ${ownerOf(key)}.`
    : (state.op === 'insert' ? 'Even keys are stored on Node 2, odd keys on Node 3.' : 'Enter a row key to see which node holds it');
}

function body() {
  const b = {};
  const set = (k, v) => { if (v !== '') b[k] = v; };
  set('date_key', dateIn.value.trim());
  set('station_key', stationIn.value.trim());
  set('arrival_delay_min', delayIn.value.trim());
  set('arrival_cancelled', CANCELLED[cancelledSel.value]);
  b.origin = originSel.value; b.holdMs = holdIn.value;
  return b;
}

function fillFields(row) {
  if (!row) return;
  keyIn.value = row.stop_event_key ?? keyIn.value;
  dateIn.value = row.date_key ?? '';
  stationIn.value = row.station_key ?? '';
  delayIn.value = row.arrival_delay_min ?? '';
  cancelledSel.value = row.arrival_cancelled == null ? 'unchanged' : CANCELLED_REV[row.arrival_cancelled];
  validate();
}

function clearForm() {
  [keyIn, dateIn, stationIn, delayIn].forEach((i) => { i.value = ''; });
  cancelledSel.value = 'unchanged'; holdIn.value = '0';
  validate(); keyIn.focus();
}

async function runOp() {
  const key = keyIn.value.trim(), origin = originSel.value, hold = Number(holdIn.value) || 0;
  switch (state.op) {
    case 'read': { const r = await api('GET', `/rows/${key}?origin=${origin}&holdMs=${hold}`); fillFields(r.row); render(r); break; }
    case 'insert': { const r = await api('POST', '/rows', { ...body(), stop_event_key: key || undefined }); keyIn.value = r.key; render(r); toast(`Inserted row ${r.key}`); break; }
    case 'update': { const r = await api('PUT', `/rows/${key}`, body()); render(r); toast(`Updated row ${key} (v${r.version})`); break; }
    case 'delete': { if (!confirm(`Delete row ${key}?`)) return; const r = await api('DELETE', `/rows/${key}?origin=${origin}&holdMs=${hold}`); render(r); toast(`Deleted row ${key}`); break; }
  }
}

/* ================================================================ cluster status (one card per node) */
function setPill(card, cls, text) {
  const p = $('[data-role=state]', card);
  p.className = 'pill ' + cls; p.textContent = text;
}

function showBanner(msg, isErr) {
  const b = $('#banner');
  b.hidden = !msg; b.textContent = msg || ''; b.classList.toggle('err', !!isErr);
}

async function refresh() {
  let s;
  try { s = await api('GET', '/status'); } catch (e) {
    $$('.nodes').forEach((n) => setPill(n, 'unreachable', 'Unreachable'));
    showBanner('Cannot reach the web app. Check that the server is running.', true);
    return;
  }
  state.nodes = s.nodes;
  if (!originSel.dataset.set) { originSel.value = s.localNode; originSel.dataset.set = 1; }
  if (document.activeElement !== isoSel) isoSel.value = ISO_REV[s.isolation] || 'read_committed';
  const down = [];
  for (const n of s.nodes) {
    const card = $('#node' + n.id);
    setPill(card, n.simulatedDown ? 'crashed' : (n.reachable ? 'online' : 'unreachable'), n.simulatedDown ? 'Crashed' : (n.reachable ? 'Online' : 'Unreachable'));
    card.classList.toggle('down', n.simulatedDown);
    const p = s.pending.byTarget['node' + n.id] || 0;
    const pe = $('[data-role=pending]', card);
    pe.textContent = `${p} waiting`; pe.classList.toggle('has', p > 0);
    const btn = $('[data-toggle]', card);
    btn.textContent = n.simulatedDown ? 'Recover' : 'Crash';
    btn.className = n.simulatedDown ? '' : 'danger';
    if (n.simulatedDown) down.push(n.id);
  }
  const lc = $('#logCount');
  lc.hidden = !s.pending.total; lc.textContent = s.pending.total;
  if (down.includes(Number(originSel.value))) showBanner(`Node ${originSel.value} is down, so requests from it will be rejected. Recover it or switch “Connected via”.`, true);
  else if (down.length) showBanner(`Simulated crash: Node ${down.join(', ')}. Writes are queued and replayed after recovery.`);
  else showBanner('');
}

function toggleNode(id) {
  const isDown = (state.nodes.find((n) => String(n.id) === String(id)) || {}).simulatedDown;
  return busy(null, async () => {
    if (isDown) { render(await api('POST', `/nodes/${id}/recover`), `Node ${id} recovered`); toast(`Node ${id} recovered`); }
    else { await api('POST', `/nodes/${id}/crash`); toast(`Node ${id} crashed`); }
  });
}

/* ================================================================ browse + log */
async function loadRows() {
  const node = $('#browse_node').value || originSel.value;
  const tbody = $('#rows tbody');
  try {
    const r = await api('GET', `/rows?node=${node}&limit=20&offset=${state.browseOffset}`);
    tbody.innerHTML = r.rows.map((x) => `<tr data-key="${x.stop_event_key}"><td>${x.stop_event_key}</td><td>${x.date_key}</td><td>${x.station_key}</td><td>${x.arrival_delay_min ?? '–'}</td><td>${fmtCancelled(x.arrival_cancelled)}</td><td>${x.version}</td></tr>`).join('')
      || '<tr><td colspan="6" class="muted">No rows.</td></tr>';
    $('#browsePage').textContent = `Node ${node} · rows ${state.browseOffset + 1}–${state.browseOffset + r.rows.length}`;
    $('#browsePrev').disabled = state.browseOffset === 0;
    $('#browseNext').disabled = r.rows.length < 20;
  } catch (e) { tbody.innerHTML = `<tr><td colspan="6" class="err-text">${esc(e.message)}</td></tr>`; }
}

async function loadLog(quiet) {
  const f = $('#logFilter').value;
  try {
    let rows = await api('GET', '/log');
    if (f) rows = rows.filter((r) => r.status === f);
    $('#log tbody').innerHTML = rows.map((r) => `<tr><td>Node ${r.stored_on}</td><td>${r.log_id}</td><td>${r.operation}</td><td>${r.row_key}</td><td>Node ${r.target_node}</td><td><span class="pill ${r.status}">${r.status}</span></td><td>${r.attempts ?? '–'}</td><td>${esc(r.created_at)}</td></tr>`).join('')
      || '<tr><td colspan="8" class="muted">The log is empty.</td></tr>';
  } catch (e) { if (!quiet) renderError(e); }
}

/* ================================================================ experiments */
const EXPERIMENTS = [
  { title: 'Concurrency', sub: 'Transactions at Nodes 1, 2 and 3 working on the same row.', items: [
    { id: 'concurrency-case1', name: 'Case 1: concurrent reads', desc: 'Three nodes read the same row at once.' },
    { id: 'concurrency-case2', name: 'Case 2: read while writing', desc: 'One node writes while others read the row.' },
    { id: 'concurrency-case3', name: 'Case 3: concurrent writes', desc: 'Three nodes update the same row at once.' },
  ] },
  { title: 'Failure and recovery', sub: 'Crash a node, keep writing, then recover.', items: [
    { id: 'failure-case1', name: 'Case 1: central down during replication', desc: 'Fragment → central replication fails.', param: { key: 'from', label: 'Written at', options: [[2, 'Node 2'], [3, 'Node 3']] } },
    { id: 'failure-case2', name: 'Case 2: central recovers', desc: 'Central replays the writes it missed.', param: { key: 'from', label: 'Writes from', options: [[2, 'Node 2 first'], [3, 'Node 3 first']] } },
    { id: 'failure-case3', name: 'Case 3: fragment down during replication', desc: 'Central → fragment replication fails.', param: { key: 'node', label: 'Crashed', options: [[2, 'Node 2'], [3, 'Node 3']] } },
    { id: 'failure-case4', name: 'Case 4: fragment recovers', desc: 'A fragment replays the writes it missed.', param: { key: 'node', label: 'Recovering', options: [[2, 'Node 2'], [3, 'Node 3']] } },
    { id: 'global-crash', name: 'Global crash', desc: 'All nodes crash with transactions in flight.' },
  ] },
  { title: 'Other', sub: 'Throughput under the current isolation level.', items: [
    { id: 'benchmark', name: 'Benchmark', desc: '20 clients, 200 operations, 30% writes on hot rows.' },
  ] },
];

function buildExperiments() {
  $('#experiments').innerHTML = EXPERIMENTS.map((g) => `
    <div class="exp-group"><h3>${esc(g.title)}</h3><p class="muted">${esc(g.sub)}</p>
    ${g.items.map((x) => `
      <div class="exp-card" data-id="${x.id}">
        <span class="name">${esc(x.name)}</span>
        <span class="desc muted">${esc(x.desc)}</span>
        <span class="run">
          ${x.param ? `<select data-param="${x.param.key}" title="${esc(x.param.label)}">${x.param.options.map(([v, l]) => `<option value="${v}">${esc(l)}</option>`).join('')}</select>` : ''}
          <button data-sc="${x.id}">Run</button>
        </span>
      </div>`).join('')}
    </div>`).join('');
}

async function runScenario(btn) {
  const card = btn.closest('.exp-card'), sel = $('select[data-param]', card);
  const qs = sel ? `?${sel.dataset.param}=${sel.value}` : '';
  card.classList.add('running');
  setBadge('run', 'Running…');
  present(`Running ${card.dataset.id}…`);
  summaryEl.innerHTML = `<p class="muted">Running ${esc(card.dataset.id)}…</p>`;
  $$('[data-sc]').forEach((b) => { b.disabled = true; });
  try {
    const r = await api('POST', '/scenarios/' + card.dataset.id + qs);
    r.variant = qs.replace('?', '');
    render(r);
  } finally {
    card.classList.remove('running');
    $$('[data-sc]').forEach((b) => { b.disabled = false; });
  }
}

/* ================================================================ isolation comparison */
async function runCompare() {
  const levels = $$('.cmp-level:checked').map((c) => c.value), cases = $$('.cmp-case:checked').map((c) => c.value);
  if (!levels.length || !cases.length) return toast('Pick at least one level and one case', true);
  const clients = Number($('#cmpClients').value) || 20, ops = Number($('#cmpOps').value) || 200;
  const prog = $('#cmpProg'), status = $('#cmpStatus'), total = levels.length * cases.length;
  prog.hidden = false; prog.max = total; prog.value = 0;
  const original = (await api('GET', '/config')).isolation;
  const rep = { type: 'isolation-compare', at: new Date().toISOString(), params: { clients, ops }, levels: [] };
  let done = 0;
  try {
    for (const level of levels) {
      await api('POST', '/config', { isolation: level });
      const rec = { level, cases: {}, anomalies: null, benchmark: null };
      for (const c of cases) {
        status.textContent = `${level}: ${c} (${done + 1} of ${total})`;
        try {
          const r = await api('POST', c === 'benchmark' ? `/scenarios/benchmark?clients=${clients}&ops=${ops}` : `/scenarios/${c}`);
          rec.cases[c] = { pass: !!r.pass };
          if (r.anomalies) rec.anomalies = r.anomalies;
          if (r.metrics) rec.benchmark = r.metrics;
        } catch (e) { rec.cases[c] = { pass: false, error: e.message }; }
        prog.value = ++done;
      }
      rep.levels.push(rec);
    }
  } finally {
    try { await api('POST', '/config', { isolation: original }); } catch (_) { /* ignore */ }
  }
  status.textContent = `Done. Isolation restored to ${original}.`;
  $('#compareOut').innerHTML = compareHtml(rep);
  render(rep, null, { quiet: true });
  toast('Comparison finished');
}

/* ================================================================ history */
const HKEY = 'railway-history-v2';
function loadHistory() { try { state.history = JSON.parse(localStorage.getItem(HKEY) || '[]'); } catch (_) { state.history = []; } }
function saveHistory() {
  while (state.history.length) {
    try { localStorage.setItem(HKEY, JSON.stringify(state.history)); return; } catch (_) { state.history.pop(); }
  }
}
function recordHistory(e) {
  state.history.unshift({ id: Date.now() + '-' + Math.floor(Math.random() * 1e4), at: new Date().toISOString(), ...e });
  state.history.length = Math.min(state.history.length, 60);
  saveHistory(); updateHistCount();
  if (state.tab === 'history') renderHistory();
}
function updateHistCount() { const c = $('#histCount'); c.hidden = !state.history.length; c.textContent = state.history.length; }
function renderHistory() {
  $('#hist tbody').innerHTML = state.history.map((h) => `<tr data-h="${h.id}" class="${state.histSel.has(h.id) ? 'sel' : ''}"><td><input type="checkbox" data-hsel="${h.id}" ${state.histSel.has(h.id) ? 'checked' : ''}></td><td>${esc(fmtTime(h.at))}</td><td>${esc(h.kind)}</td><td>${esc(h.title)}</td><td>${h.ok === true ? '<span class="flag-ok">Pass</span>' : h.ok === false ? '<span class="flag-bad">Fail</span>' : '–'}</td><td>${esc(h.isolation || '–')}</td><td><button class="secondary small" data-hopen="${h.id}">Open</button></td></tr>`).join('')
    || '<tr><td colspan="7" class="muted">No runs yet.</td></tr>';
}
function metricsOf(h) {
  const d = h.data || {}, m = { Type: h.kind, Result: h.ok === true ? 'Pass' : h.ok === false ? 'Fail' : '–', Isolation: h.isolation || '–' };
  if (d.metrics) Object.assign(m, { 'Throughput (tps)': d.metrics.throughputTps, 'Avg latency (ms)': d.metrics.avgLatencyMs, 'p95 latency (ms)': d.metrics.p95LatencyMs, 'Deadlock retries': d.metrics.deadlockRetries, Errors: d.metrics.errors });
  if (d.anomalies) Object.assign(m, { 'Dirty reads': d.anomalies.dirtyReads, 'Non-repeatable reads': d.anomalies.nonRepeatableReads });
  if (Array.isArray(d.steps)) m.Steps = d.steps.length;
  if (d.ms !== undefined) m['Time (ms)'] = d.ms;
  if (d.version !== undefined && d.op) m['New version'] = d.version;
  if (d.type === 'isolation-compare') d.levels.forEach((l) => { m[`${l.level} (tps)`] = l.benchmark ? l.benchmark.throughputTps : '–'; });
  return m;
}
function compareRuns() {
  const sel = state.history.filter((h) => state.histSel.has(h.id));
  if (sel.length !== 2) return toast('Tick exactly two runs to compare', true);
  const [a, b] = sel, ma = metricsOf(a), mb = metricsOf(b), keys = [...new Set([...Object.keys(ma), ...Object.keys(mb)])];
  $('#histCompare').innerHTML = `<h4>Comparison</h4><div class="table-wrap"><table><thead><tr><th>Metric</th><th>A: ${esc(a.title)}<br><span class="muted">${esc(fmtTime(a.at))}</span></th><th>B: ${esc(b.title)}<br><span class="muted">${esc(fmtTime(b.at))}</span></th></tr></thead><tbody>${keys.map((k) => { const x = ma[k] ?? '–', y = mb[k] ?? '–'; return `<tr class="${String(x) !== String(y) ? 'diff' : ''}"><td>${esc(k)}</td><td>${esc(x)}</td><td>${esc(y)}</td></tr>`; }).join('')}</tbody></table></div>`;
}
const pickedHistory = () => (state.histSel.size ? state.history.filter((h) => state.histSel.has(h.id)) : state.history);
function exportJson() {
  const list = pickedHistory(); if (!list.length) return toast('Nothing to export', true);
  download(`railway-runs-${Date.now()}.json`, JSON.stringify(list, null, 2), 'application/json'); toast(`Exported ${list.length} run(s)`);
}
function exportMarkdown() {
  const list = pickedHistory(); if (!list.length) return toast('Nothing to export', true);
  let md = `# Test report\n\nGenerated: ${new Date().toISOString()}\n\n## Runs\n\n| # | Time | Type | Run | Result | Isolation |\n|---|---|---|---|---|---|\n`;
  list.forEach((h, i) => { md += `| ${i + 1} | ${fmtTime(h.at)} | ${h.kind} | ${String(h.title).replace(/\|/g, '/')} | ${h.ok === true ? 'Pass' : h.ok === false ? 'Fail' : '-'} | ${h.isolation || '-'} |\n`; });
  md += '\n## Details\n';
  list.forEach((h, i) => {
    md += `\n### ${i + 1}. ${h.title}\n\n`;
    for (const [k, v] of Object.entries(metricsOf(h))) md += `- **${k}:** ${v}\n`;
    const d = h.data || {};
    if (Array.isArray(d.steps) && d.steps.length) { md += '\nSteps:\n\n'; d.steps.forEach((s, n) => { md += `${n + 1}. ${s.title}${s.ok === false ? ' (not as expected)' : ''}\n`; }); }
    if (d.type === 'isolation-compare') {
      md += '\n| Level | Dirty reads | Non-rep. reads | tps | avg ms | p95 ms | deadlocks |\n|---|---|---|---|---|---|---|\n';
      d.levels.forEach((l) => { const b = l.benchmark || {}, a = l.anomalies || {}; md += `| ${l.level} | ${a.dirtyReads ?? '-'} | ${a.nonRepeatableReads ?? '-'} | ${b.throughputTps ?? '-'} | ${b.avgLatencyMs ?? '-'} | ${b.p95LatencyMs ?? '-'} | ${b.deadlockRetries ?? '-'} |\n`; });
    }
  });
  download(`railway-report-${Date.now()}.md`, md, 'text/markdown'); toast(`Exported ${list.length} run(s)`);
}

/* ================================================================ tabs */
function showTab(name) {
  state.tab = name;
  $$('.tab').forEach((t) => t.classList.toggle('active', t.dataset.tab === name));
  $$('.tabpane').forEach((p) => p.classList.toggle('active', p.id === 'pane-' + name));
  if (name === 'browse') loadRows();
  if (name === 'log') loadLog();
  if (name === 'history') renderHistory();
}

/* ================================================================ events */
document.addEventListener('click', (ev) => {
  const t = ev.target.closest('button, tr[data-key], tr[data-h], input[data-hsel]'); if (!t) return;

  if (t.dataset.hsel) {                                                  // history checkbox
    t.checked ? state.histSel.add(t.dataset.hsel) : state.histSel.delete(t.dataset.hsel);
    return void t.closest('tr').classList.toggle('sel', t.checked);
  }
  if (t.dataset.hopen) {
    const h = state.history.find((x) => x.id === t.dataset.hopen);
    if (h) { render(h.data, null, { noRecord: true }); setDrawer(true); }
    return;
  }
  if (t.matches('tr[data-key]')) {                                       // pick a row from Browse
    keyIn.value = t.dataset.key; setOp('read'); showTab('txn'); validate();
    return busy(runBtn, runOp);
  }
  if (t.matches('tr[data-h]')) {
    const id = t.dataset.h;
    if (state.histSel.has(id)) state.histSel.delete(id); else state.histSel.add(id);
    t.classList.toggle('sel', state.histSel.has(id)); $('input[data-hsel]', t).checked = state.histSel.has(id);
    return;
  }
  if (t.dataset.tab) return showTab(t.dataset.tab);
  if (t.dataset.op) return setOp(t.dataset.op);
  if (t.dataset.toggle) return toggleNode(t.dataset.toggle);
  if (t.dataset.sc) return busy(null, () => runScenario(t));

  switch (t.id) {
    case 'run': return busy(t, runOp, { runningText: 'Running…' });
    case 'clearForm': return clearForm();
    case 'consistency': return busy(t, async () => render(await api('GET', '/consistency')), { runningText: 'Checking…' });
    case 'resetAll': return busy(t, async () => { render(await api('POST', '/recover-all'), 'All nodes recovered, outbox replayed'); toast('All nodes recovered'); }, { runningText: 'Recovering…' });
    case 'toggleRaw': state.raw = !state.raw; return syncRaw();
    case 'openResults': return setDrawer(true);
    case 'closeResults': setDrawer(false); setPinned(false); bar.hidden = false; return;
    case 'closeBar': bar.hidden = true; return;
    case 'pinResults': return setPinned(!state.pinned);
    case 'refreshLog': return loadLog();
    case 'browseLoad': state.browseOffset = 0; return loadRows();
    case 'browsePrev': state.browseOffset = Math.max(0, state.browseOffset - 20); return loadRows();
    case 'browseNext': state.browseOffset += 20; return loadRows();
    case 'cmpRun': return busy(t, runCompare, { runningText: 'Running…' });
    case 'histCompareBtn': return compareRuns();
    case 'histExportJson': return exportJson();
    case 'histExportMd': return exportMarkdown();
    case 'histDelete':
      if (!state.histSel.size) return toast('Tick the runs to delete', true);
      state.history = state.history.filter((h) => !state.histSel.has(h.id)); state.histSel.clear();
      saveHistory(); updateHistCount(); $('#histCompare').innerHTML = ''; return renderHistory();
    case 'histClear':
      if (state.history.length && confirm('Delete every saved run?')) {
        state.history = []; state.histSel.clear(); saveHistory(); updateHistCount(); $('#histCompare').innerHTML = ''; renderHistory();
      }
      return;
  }
});

[keyIn, dateIn, stationIn, delayIn].forEach((i) => i.addEventListener('input', validate));
[keyIn, dateIn, stationIn, delayIn, holdIn].forEach((i) => i.addEventListener('keydown', (e) => { if (e.key === 'Enter' && !runBtn.disabled) busy(runBtn, runOp, { runningText: 'Running…' }); }));
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape' && drawer.classList.contains('open')) { setDrawer(false); setPinned(false); bar.hidden = false; }
});
$('#logFilter').addEventListener('change', () => loadLog());
$('#browse_node').addEventListener('change', () => { state.browseOffset = 0; loadRows(); });
originSel.addEventListener('change', refresh);
isoSel.addEventListener('change', async () => {
  try { await api('POST', '/config', { isolation: ISO[isoSel.value] }); toast(`Isolation set to ${ISO[isoSel.value]}`); } catch (err) { renderError(err); }
});

/* ================================================================ init */
loadHistory(); updateHistCount();
buildExperiments();
showTab('txn');            // normalises the markup (two tabs start as "active")
setOp('read');
api('GET', '/status').then((s) => { document.title += ' - Node ' + s.localNode; }).catch(() => {});
refresh(); loadLog(true); setInterval(refresh, 4000);