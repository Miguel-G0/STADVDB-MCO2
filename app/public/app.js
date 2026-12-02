const $ = (s) => document.querySelector(s);
const out = $('#out'), badge = $('#badge');

// The UI uses lowercase option values; the backend expects MySQL level names.
const ISO = { read_uncommitted: 'READ UNCOMMITTED', read_committed: 'READ COMMITTED', read_repeatable: 'REPEATABLE READ', serializable: 'SERIALIZABLE' };
const ISO_REV = Object.fromEntries(Object.entries(ISO).map(([k, v]) => [v, k]));
const CANCELLED = { unchanged: '', no: '0', yes: '1' };

const isoSel = $('#isolation select');
const originSel = $('#node_val');
const dateIn = $('#date_key input');
const stationIn = $('#station_key input');
const delayIn = $('#arrival_delay input');
const cancelledSel = $('#cancelled_options');

async function api(method, url, body) {
  const res = await fetch('/api' + url, { method, headers: { 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw Object.assign(new Error(data.error || res.statusText), { data });
  return data;
}
function show(data, label) {
  out.textContent = (label ? label + '\n\n' : '') + JSON.stringify(data, null, 2);
  badge.textContent = '';
  if (data && typeof data.pass === 'boolean') badge.textContent = data.pass ? 'Passed' : 'Failed';
}
const fail = (e) => { out.textContent = 'Error: ' + e.message; badge.textContent = 'Failed'; };

// After a Read, show the row's values in the form fields (handy before an Update).
function fillFields(res) {
  const r = res && res.row;
  if (!r) return;
  dateIn.value = r.date_key ?? '';
  stationIn.value = r.station_key ?? '';
  delayIn.value = r.arrival_delay_min ?? '';
}

// The three <div>s inside each node card (status / replication / crash-recover), found by position
// so this works whatever ids the markup uses; any that are missing are created.
function slots(id) {
  const card = $('#node' + id);
  const divs = [...card.children].filter((e) => e.tagName === 'DIV');
  while (divs.length < 3) { const d = document.createElement('div'); card.appendChild(d); divs.push(d); }
  return divs;
}

async function refresh() {
  let s;
  try { s = await api('GET', '/status'); } catch (e) {
    for (const id of [1, 2, 3]) slots(id)[0].innerHTML = '<p>Status: Unreachable (app error)</p>';
    return fail(e);
  }
  if (!originSel.dataset.set) { originSel.value = s.localNode; originSel.dataset.set = 1; }
  if (document.activeElement !== isoSel) isoSel.value = ISO_REV[s.isolation] || 'read_committed';
  for (const n of s.nodes) {
    const [st, rep, act] = slots(n.id);
    const label = n.simulatedDown ? 'Crashed (simulated)' : (n.reachable ? 'Online' : 'Unreachable');
    st.innerHTML = `<p>Status: ${label}</p>`;
    rep.innerHTML = `<p>Waiting to replicate: ${s.pending.byTarget['node' + n.id] || 0}</p>`;
    if (!act.querySelector('button')) act.innerHTML = `<button data-crash="${n.id}">Crash</button> <button data-recover="${n.id}">Recover</button>`;
  }
}

async function loadLog() {
  try {
    const rows = await api('GET', '/log');
    $('#log tbody').innerHTML = rows.map((r) => `<tr><td>Node ${r.stored_on}</td><td>${r.log_id}</td><td>${r.operation}</td><td>${r.row_key}</td><td>Node ${r.target_node}</td><td>${r.status}</td><td>${r.attempts}</td><td>${r.created_at}</td></tr>`).join('')
      || '<tr><td colspan="8">The log is empty.</td></tr>';
  } catch (e) { fail(e); }
}

function body() {
  const b = {};
  const set = (k, v) => { if (v !== '') b[k] = v; };
  set('date_key', dateIn.value.trim());
  set('station_key', stationIn.value.trim());
  set('arrival_delay_min', delayIn.value.trim());
  set('arrival_cancelled', CANCELLED[cancelledSel.value]);
  b.origin = originSel.value; b.holdMs = $('#hold').value;
  return b;
}

async function busy(btn, fn) {
  btn.disabled = true;
  try { await fn(); } catch (e) { fail(e); } finally { btn.disabled = false; refresh(); loadLog(); }
}

document.addEventListener('click', (ev) => {
  const t = ev.target.closest('button'); if (!t) return;
  const key = $('#key').value.trim(), origin = originSel.value, hold = $('#hold').value;
  if (t.dataset.crash) return busy(t, async () => show(await api('POST', `/nodes/${t.dataset.crash}/crash`)));
  if (t.dataset.recover) return busy(t, async () => show(await api('POST', `/nodes/${t.dataset.recover}/recover`), 'Recovery report'));
  if (t.dataset.sc) return busy(t, async () => { out.textContent = 'Running ' + t.dataset.sc + '...'; show(await api('POST', '/scenarios/' + t.dataset.sc)); });
  switch (t.dataset.act) {
    case 'read': return busy(t, async () => { const r = await api('GET', `/rows/${key}?origin=${origin}&holdMs=${hold}`); fillFields(r); show(r); });
    case 'insert': return busy(t, async () => show(await api('POST', '/rows', { ...body(), stop_event_key: key || undefined })));
    case 'update': return busy(t, async () => show(await api('PUT', `/rows/${key}`, body())));
    case 'delete': return busy(t, async () => show(await api('DELETE', `/rows/${key}?origin=${origin}&holdMs=${hold}`)));
    case 'browse': return busy(t, async () => show(await api('GET', `/rows?node=${origin}&limit=20`)));
  }
  if (t.id === 'consistency') return busy(t, async () => show(await api('GET', '/consistency')));
  if (t.id === 'resetAll') return busy(t, async () => show(await api('POST', '/recover-all'), 'All nodes recovered, outbox replayed'));
  if (t.id === 'refreshLog') return loadLog();
});
isoSel.addEventListener('change', async () => {
  try { show(await api('POST', '/config', { isolation: ISO[isoSel.value] })); } catch (err) { fail(err); }
});

api('GET', '/status').then((s) => { document.title += ' - Node ' + s.localNode; }).catch(() => {});
refresh(); loadLog(); setInterval(refresh, 4000);