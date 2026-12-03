#!/usr/bin/env node
// TEST SCRIPT 1 - Concurrent update and replication simulation (Step 3)
//
// Runs the three required concurrency cases against the running web app, once per isolation level, and
// checks - independently of the app's built-in scenario code - that every transaction mix leaves the
// three nodes consistent. Evidence (setup + results) is written to docs/results/ as Markdown and JSON.
//
//   Case 1   transactions at Nodes 1, 2 and 3 READ the same item concurrently
//   Case 2   one transaction WRITES an item while transactions at other nodes READ it
//   Case 3   transactions at Nodes 1, 2 and 3 WRITE the same item concurrently
//   + 3b     concurrent INSERTs of the same key      + 3c  writes to different items run in parallel
//   + 3d     stress: 12 concurrent writers on one item (no lost update)
//
// Every case works on its own temporary rows (inserted first, deleted at the end), so the loaded
// dataset is left untouched.
//
//   node scripts/test_concurrency.js [--url http://localhost:3000] [--levels "READ COMMITTED,SERIALIZABLE"]
const fs = require('fs');
const path = require('path');

const args = process.argv.slice(2);
const opt = (n, d) => { const i = args.indexOf(`--${n}`); return i >= 0 ? args[i + 1] : d; };
const BASE = opt('url', process.env.APP_URL || 'http://localhost:3000');
const LEVELS = opt('levels', 'READ UNCOMMITTED,READ COMMITTED,REPEATABLE READ,SERIALIZABLE').split(',').map((s) => s.trim());
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------------------------------------------------------------- helpers
async function http(method, url, body) {
  const t0 = Date.now();
  let res;
  try {
    res = await fetch(BASE + '/api' + url, { method, headers: { 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
  } catch (e) { throw new Error(`Cannot reach the web app at ${BASE} (${e.message}). Is it running?`); }
  const data = await res.json().catch(() => ({}));
  return { ok: res.ok, status: res.status, data, ms: Date.now() - t0 };
}
async function must(method, url, body) {
  const r = await http(method, url, body);
  if (!r.ok) throw new Error(`${method} ${url} -> ${r.status}: ${r.data.error}`);
  return r.data;
}

let seq = 0;
const KEY_BASE = Date.now() * 1000;                          // even number
const newKey = (parity) => KEY_BASE + (seq++) * 2 + parity;  // parity 0 -> Node 2 owns it, 1 -> Node 3
const ownerOf = (k) => (k % 2 === 0 ? 2 : 3);
const slim = (r) => (r ? { delay: r.arrival_delay_min, cancelled: r.arrival_cancelled, version: r.version } : null);
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);

async function seedRow(parity, delay = 10) {
  const key = newKey(parity);
  await must('POST', '/rows', { stop_event_key: key, date_key: 20250101, station_key: 1, arrival_delay_min: delay, arrival_cancelled: 0, origin: 1 });
  return key;
}
// The two physical copies of a row: central (Node 1) and its owner fragment (Node 2 or 3).
async function copies(key) {
  const c = await must('GET', `/rows/${key}?origin=1`);
  const o = await must('GET', `/rows/${key}?origin=${ownerOf(key)}`);
  return { central: slim(c.row), owner: slim(o.row), servedBy: [c.servedBy, o.servedBy] };
}
async function cleanup(keys) { for (const k of keys) await http('DELETE', `/rows/${k}?origin=1`); }
async function consistency() {
  const c = await must('GET', '/consistency');
  return { ok: c.consistent, detail: { n1: c.nodes[1].count, n2: c.nodes[2].count, n3: c.nodes[3].count, fragmentsMatch: [c.fragments.node2.match, c.fragments.node3.match] } };
}

// A case = steps (what happened), checks (assertions), pass.
const newCase = (level, id, title, setup) => ({ level, id, title, setup, steps: [], checks: [], pass: null });
const step = (c, title, data) => c.steps.push({ title, data });
const check = (c, name, ok, detail) => c.checks.push({ name, pass: !!ok, detail });
async function finish(c, keys) {
  const k = await consistency();
  step(c, 'Consistency check (Node 1 = Node 2 + Node 3, fragments identical)', k.detail);
  check(c, 'Database is consistent after the case', k.ok, k.detail);
  await cleanup(keys);
  c.pass = c.checks.every((x) => x.pass);
  return c;
}

// ---------------------------------------------------------------- Case 1: read / read
async function case1(level) {
  const c = newCase(level, 'Case 1', 'Concurrent READS of the same item at Nodes 1, 2 and 3',
    'Row owned by Node 2. Three clients (origin Node 1, 2, 3) read it at the same time; each keeps its transaction open 300 ms and reads twice.');
  const key = await seedRow(0, 10);
  const t0 = Date.now();
  const rs = await Promise.all([1, 2, 3].map((n) => http('GET', `/rows/${key}?origin=${n}&holdMs=300`)));
  const wall = Date.now() - t0;
  step(c, 'Three concurrent reads', rs.map((r, i) => ({ origin: i + 1, status: r.status, servedBy: r.data.servedBy, firstRead: slim(r.data.row), secondRead: slim(r.data.secondRead), ms: r.ms })));
  check(c, 'All three reads succeeded', rs.every((r) => r.ok), rs.map((r) => r.status));
  const firsts = rs.map((r) => JSON.stringify(slim(r.data.row)));
  check(c, 'All nodes returned the same value', new Set(firsts).size === 1, [...new Set(firsts)]);
  check(c, 'Each reader saw the same value twice (no writer present)', rs.every((r) => same(slim(r.data.row), slim(r.data.secondRead))), null);
  check(c, 'Readers did not block each other (wall time < 900 ms for 3 x 300 ms holds)', wall < 900, `${wall} ms`);
  const cp = await copies(key);
  step(c, 'Replica copies after the reads', cp);
  check(c, 'Central and owner replica identical', same(cp.central, cp.owner), cp);
  return finish(c, [key]);
}

// ---------------------------------------------------------------- Case 2: write / read
async function case2(level) {
  const c = newCase(level, 'Case 2', 'One WRITE while other nodes READ the same item',
    'Writer at Node 2 updates the delay and holds its locks 1500 ms before commit. 300 ms later four readers start: Nodes 1, 2, 3 (single read) and Node 1 (reads twice, 2000 ms apart).');
  const key = await seedRow(0, 10);
  const before = (await copies(key)).central;
  const newDelay = before.delay + 7;
  const specs = [{ origin: 1, holdMs: 0 }, { origin: 2, holdMs: 0 }, { origin: 3, holdMs: 0 }, { origin: 1, holdMs: 2000 }];
  const writerP = http('PUT', `/rows/${key}`, { arrival_delay_min: newDelay, origin: 2, holdMs: 1500 });
  await sleep(300);
  const readersP = specs.map((s) => http('GET', `/rows/${key}?origin=${s.origin}&holdMs=${s.holdMs}`));
  const [w, ...rd] = await Promise.all([writerP, ...readersP]);
  step(c, 'Value before', before);
  step(c, 'Writer (Node 2)', { status: w.status, version: w.data.version, appliedOn: w.data.appliedOn, newDelay });
  check(c, 'Writer committed on both replicas', w.ok && w.data.appliedOn.length === 2 && w.data.pendingFor.length === 0, w.data);

  const analysis = rd.map((r, i) => {
    const first = slim(r.data.row), second = slim(r.data.secondRead);
    return {
      reader: `origin ${specs[i].origin}${specs[i].holdMs ? ' (reads twice)' : ''}`, servedBy: r.data.servedBy, waitedMs: r.ms, firstRead: first, secondRead: second,
      // A read is dirty if it saw the new version well before the writer committed (150 ms allows for the
      // writer's commit timestamp being taken after both commits; real dirty reads happen ~1200 ms early).
      dirtyRead: first.version === w.data.version && r.data.firstReadAt < w.data.committedAt - 150,
      nonRepeatableRead: !!second && !same(first, second),
    };
  });
  step(c, 'Readers', analysis);
  const dirty = analysis.filter((a) => a.dirtyRead).length;
  const nonRep = analysis.filter((a) => a.nonRepeatableRead).length;
  c.anomalies = { dirtyReads: dirty, nonRepeatableReads: nonRep };
  check(c, 'All readers succeeded', rd.every((r) => r.ok), rd.map((r) => r.status));
  check(c, `No dirty reads (guaranteed from READ COMMITTED up) - observed ${dirty}`, level === 'READ UNCOMMITTED' || dirty === 0, c.anomalies);
  check(c, `No non-repeatable reads (guaranteed from REPEATABLE READ up) - observed ${nonRep}`, ['READ UNCOMMITTED', 'READ COMMITTED'].includes(level) || nonRep === 0, c.anomalies);
  if (level === 'SERIALIZABLE') {
    check(c, 'Readers waited for the writer and saw the committed value', analysis.every((a) => a.firstRead.version === w.data.version && a.waitedMs > 800), analysis.map((a) => a.waitedMs));
  }
  const cp = await copies(key);
  step(c, 'Replica copies after the case', cp);
  check(c, 'Both replicas hold the writer\'s value and version', same(cp.central, cp.owner) && cp.central.delay === newDelay && cp.central.version === before.version + 1, cp);
  return finish(c, [key]);
}

// ---------------------------------------------------------------- Case 3: write / write
async function case3(level) {
  const c = newCase(level, 'Case 3', 'Concurrent WRITES of the same item at Nodes 1, 2 and 3',
    'Row owned by Node 3. Writers at Nodes 1, 2 and 3 set delay to 100, 110 and 120 at the same time; each holds its locks 600 ms.');
  const key = await seedRow(1, 10);
  const before = (await copies(key)).central;
  const t0 = Date.now();
  const ws = await Promise.all([1, 2, 3].map((n, i) => http('PUT', `/rows/${key}`, { arrival_delay_min: 100 + i * 10, origin: n, holdMs: 600 })));
  const wall = Date.now() - t0;
  const results = ws.map((w, i) => ({ origin: i + 1, status: w.status, setDelay: 100 + i * 10, version: w.data.version, appliedOn: w.data.appliedOn, ms: w.ms, error: w.data.error }));
  step(c, 'Value before', before);
  step(c, 'Three concurrent writers', results);
  check(c, 'All three writers committed', ws.every((w) => w.ok), results.map((r) => r.status));
  const versions = results.map((r) => r.version).sort((a, b) => a - b);
  check(c, 'Writers were serialized by the row lock (versions are before+1, +2, +3 - no lost update)', versions.every((v, i) => v === before.version + 1 + i), versions);
  check(c, 'Writers did not overlap (wall time >= 1400 ms for 3 x 600 ms holds)', wall >= 1400, `${wall} ms`);
  const last = results.find((r) => r.version === before.version + 3);
  const cp = await copies(key);
  step(c, 'Replica copies after the case', cp);
  check(c, 'Central and owner replica identical', same(cp.central, cp.owner), cp);
  check(c, 'Final value is the value of the last writer in the serial order', !!last && cp.central.delay === last.setDelay && cp.central.version === before.version + 3, { expectedDelay: last && last.setDelay, actual: cp.central });
  return finish(c, [key]);
}

async function case3b(level) {
  const c = newCase(level, 'Case 3b', 'Concurrent INSERTs of the same new key at Nodes 1, 2 and 3',
    'Three clients insert the same stop_event_key with different delays (201, 202, 203). Exactly one must win.');
  const key = newKey(1);
  const ins = await Promise.all([1, 2, 3].map((n) => http('POST', '/rows', { stop_event_key: key, date_key: 20250102, station_key: 2, arrival_delay_min: 200 + n, arrival_cancelled: 0, origin: n, holdMs: 400 })));
  const results = ins.map((r, i) => ({ origin: i + 1, status: r.status, error: r.data.error, version: r.data.version }));
  step(c, 'Concurrent inserts', results);
  const winners = results.filter((r) => r.status === 201);
  const losers = results.filter((r) => r.status === 409);
  check(c, 'Exactly one insert succeeded (201)', winners.length === 1, results.map((r) => r.status));
  check(c, 'The others were rejected as duplicates (409)', losers.length === 2, results.map((r) => r.status));
  const cp = await copies(key);
  step(c, 'Replica copies after the case', cp);
  check(c, 'Central and owner replica identical and hold the winner\'s value', same(cp.central, cp.owner) && winners.length === 1 && cp.central.delay === 200 + winners[0].origin && cp.central.version === 1, cp);
  return finish(c, [key]);
}

async function case3c(level) {
  const c = newCase(level, 'Case 3c', 'Writes to DIFFERENT items at different nodes run in parallel',
    'Node 2 updates an even-key row and Node 3 an odd-key row at the same time, each holding locks 700 ms. Row locks must not serialize unrelated rows.');
  const k0 = await seedRow(0, 10), k1 = await seedRow(1, 10);
  const t0 = Date.now();
  const ws = await Promise.all([http('PUT', `/rows/${k0}`, { arrival_delay_min: 31, origin: 2, holdMs: 700 }), http('PUT', `/rows/${k1}`, { arrival_delay_min: 32, origin: 3, holdMs: 700 })]);
  const wall = Date.now() - t0;
  step(c, 'Two concurrent writers', ws.map((w, i) => ({ origin: i + 2, status: w.status, version: w.data.version, appliedOn: w.data.appliedOn, ms: w.ms })));
  check(c, 'Both writers committed', ws.every((w) => w.ok), ws.map((w) => w.status));
  check(c, 'They ran in parallel (wall time < 1300 ms for 2 x 700 ms holds)', wall < 1300, `${wall} ms`);
  const [a, b] = [await copies(k0), await copies(k1)];
  check(c, 'Both rows identical on their two replicas with the new values', same(a.central, a.owner) && same(b.central, b.owner) && a.central.delay === 31 && b.central.delay === 32, { a, b });
  return finish(c, [k0, k1]);
}

async function case3d(level) {
  const c = newCase(level, 'Case 3d', 'Stress: 12 concurrent writers on one item (all nodes)',
    'Twelve updates (origins rotating over Nodes 1-3, delay = 1..12) hit one row at the same instant.');
  const key = await seedRow(0, 10);
  const before = (await copies(key)).central;
  const ws = await Promise.all(Array.from({ length: 12 }, (_, i) => http('PUT', `/rows/${key}`, { arrival_delay_min: i + 1, origin: (i % 3) + 1 })));
  const okc = ws.filter((w) => w.ok);
  step(c, 'Outcome', { committed: okc.length, failed: ws.filter((w) => !w.ok).map((w) => w.data.error) });
  check(c, 'All 12 writers committed (deadlock victims are retried)', okc.length === 12, ws.map((w) => w.status));
  const versions = okc.map((w) => w.data.version).sort((a, b) => a - b);
  check(c, 'Versions are exactly before+1 ... before+12 - no lost or duplicated update', versions.every((v, i) => v === before.version + 1 + i), versions);
  const last = okc.find((w) => w.data.version === before.version + 12);
  const cp = await copies(key);
  step(c, 'Replica copies after the case', cp);
  check(c, 'Both replicas identical and equal to the last committed writer', same(cp.central, cp.owner) && cp.central.version === before.version + 12, cp);
  return finish(c, [key]);
}

// ---------------------------------------------------------------- report
const SETUP = {
  topology: 'Node 1 = central (all rows); Node 2 = fragment with even stop_event_key; Node 3 = fragment with odd keys. Every row therefore has two replicas: Node 1 and its owner fragment.',
  replicationStrategy: 'Write-all-available with pessimistic row locks: the row is locked (SELECT ... FOR UPDATE) on Node 1 first and then on the owner, always in that order, so concurrent writers serialize on the first lock and cross-node deadlocks cannot occur. All reachable replicas are written in one coordinated unit and committed in order.',
  updateStrategy: 'Each write reads the highest version across the locked replicas and writes version+1 on every replica (version-checked, idempotent upsert). Deadlock victims are retried. Reads are served by the origin node when it holds the row, otherwise by another replica.',
  harness: `${BASE} (REST API of the web app). Hold times keep transactions open so that overlaps are guaranteed rather than lucky.`,
  isolationLevels: LEVELS,
};

function markdown(all, started) {
  let md = `# Test script 1 - Concurrent update and replication\n\nRun: ${started}\n\n## Experiment setup\n\n`;
  for (const [k, v] of Object.entries(SETUP)) md += `- **${k}**: ${Array.isArray(v) ? v.join(', ') : v}\n`;
  md += `\n## Summary\n\n| Isolation level | Case | Result | Checks passed |\n|---|---|---|---|\n`;
  for (const r of all) md += `| ${r.level} | ${r.id} | ${r.pass ? 'Pass' : 'Fail'} | ${r.checks.filter((x) => x.pass).length}/${r.checks.length} |\n`;
  md += `\n## Concurrency anomalies observed in Case 2 (one writer, several readers)\n\n| Isolation level | Dirty reads | Non-repeatable reads |\n|---|---|---|\n`;
  for (const r of all.filter((x) => x.id === 'Case 2' && x.anomalies)) md += `| ${r.level} | ${r.anomalies.dirtyReads} | ${r.anomalies.nonRepeatableReads} |\n`;
  md += `\n## Detail\n`;
  for (const r of all) {
    md += `\n### ${r.level} - ${r.id}: ${r.title}\n\n${r.setup}\n\n| Check | Result |\n|---|---|\n`;
    for (const x of r.checks) md += `| ${x.name} | ${x.pass ? 'Pass' : '**FAIL**'} |\n`;
  }
  return md;
}

(async () => {
  const started = new Date().toISOString();
  const all = [];
  for (const level of LEVELS) {
    await must('POST', '/recover-all');
    await must('POST', '/config', { isolation: level });
    console.log(`\n=== ${level} ===`);
    for (const fn of [case1, case2, case3, case3b, case3c, case3d]) {
      let r;
      try { r = await fn(level); } catch (e) {
        r = { level, id: fn.name, title: fn.name, setup: '', steps: [], checks: [{ name: 'Case ran without an exception', pass: false, detail: e.message }], pass: false };
      }
      all.push(r);
      console.log(`${r.pass ? 'PASS' : 'FAIL'}  ${r.id}: ${r.title}${r.anomalies ? `   [dirty ${r.anomalies.dirtyReads}, non-repeatable ${r.anomalies.nonRepeatableReads}]` : ''}`);
      for (const x of r.checks.filter((y) => !y.pass)) console.log(`        x ${x.name}  ${JSON.stringify(x.detail)}`);
    }
  }
  await must('POST', '/recover-all');
  const dir = path.join(__dirname, '..', 'docs', 'results');
  fs.mkdirSync(dir, { recursive: true });
  const stamp = started.replace(/[:.]/g, '-');
  fs.writeFileSync(path.join(dir, `concurrency-${stamp}.json`), JSON.stringify({ started, setup: SETUP, results: all }, null, 2));
  fs.writeFileSync(path.join(dir, `concurrency-${stamp}.md`), markdown(all, started));
  const failed = all.filter((r) => !r.pass).length;
  console.log(`\n${all.length - failed}/${all.length} cases passed. Saved docs/results/concurrency-${stamp}.{json,md}`);
  process.exit(failed ? 1 : 0);
})().catch((e) => { console.error('Test run failed:', e.message); process.exit(2); });