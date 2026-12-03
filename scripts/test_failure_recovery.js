#!/usr/bin/env node
// TEST SCRIPT 2 - Failure and recovery simulation (Step 4)
//
// Crashes nodes (and the whole system) while transactions are running, then recovers them and checks - from
// outside the app, through its REST API - that no acknowledged write is lost, no aborted write is half-applied,
// and that all three nodes converge to a consistent state. Evidence is written to docs/results/ (Markdown + JSON).
//
//   Failure Case 1  Writes at Nodes 2/3 cannot replicate to the central node (Node 1 down)
//   Failure Case 2  Node 1 recovers and replays the writes it missed
//   Failure Case 3  Writes at the central node cannot replicate to Node 2 / Node 3 (that node down)
//   Failure Case 4  Node 2 / Node 3 recovers and replays the writes it missed
//   In-flight crash Node 1 / 2 / 3 crashes while 6 transactions are executing
//   Global crash    every node crashes while 6 transactions are executing; the system restarts
//   Recovery race   a node recovers while new transactions update the same rows (stale replays must not win)
//   Two nodes down  Node 1 and Node 2 down at once
//
// Every case uses its own temporary rows (created first, deleted at the end); the dataset is left untouched.
//
//   node scripts/test_failure_recovery.js [--url http://localhost:3000] [--levels "READ COMMITTED,SERIALIZABLE"]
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
const KEY_BASE = Date.now() * 1000;
const newKey = (parity) => KEY_BASE + (seq++) * 2 + parity;
const ownerOf = (k) => (k % 2 === 0 ? 2 : 3);
const replicasOf = (k) => [1, ownerOf(k)];
const slim = (r) => (r ? { delay: r.arrival_delay_min, cancelled: r.arrival_cancelled, version: r.version } : null);
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
const row = (delay, cancelled, version) => ({ delay, cancelled, version });

const crash = (n) => must('POST', `/nodes/${n}/crash`);
const recover = (n) => must('POST', `/nodes/${n}/recover`);
const pending = async () => (await must('GET', '/status')).pending;
const pendingFor = (p, n) => p.byTarget[`node${n}`] || 0;

async function seedRow(parity, delay = 10) {
  const key = newKey(parity);
  await must('POST', '/rows', { stop_event_key: key, date_key: 20250101, station_key: 1, arrival_delay_min: delay, arrival_cancelled: 0, origin: 1 });
  return key;
}
const put = (key, origin, body, holdMs = 0) => http('PUT', `/rows/${key}`, { ...body, origin, holdMs });
const insert = (key, origin, delay, holdMs = 0) => http('POST', '/rows', { stop_event_key: key, date_key: 20250103, station_key: 3, arrival_delay_min: delay, arrival_cancelled: 0, origin, holdMs });
const del = (key, origin, holdMs = 0) => http('DELETE', `/rows/${key}?origin=${origin}&holdMs=${holdMs}`);

// The two physical copies of a row (all nodes must be up): central and owner fragment.
async function copies(key) {
  const c = await must('GET', `/rows/${key}?origin=1`);
  const o = await must('GET', `/rows/${key}?origin=${ownerOf(key)}`);
  return { central: slim(c.row), owner: slim(o.row) };
}
async function expectCopies(c, label, key, exp) {
  const cp = await copies(key);
  const ok = exp === null ? cp.central === null && cp.owner === null : same(cp.central, exp) && same(cp.owner, exp);
  check(c, label, ok, { expected: exp, central: cp.central, owner: cp.owner });
}
async function consistency() {
  const c = await must('GET', '/consistency');
  return { ok: c.consistent, detail: { n1: c.nodes[1].count, n2: c.nodes[2].count, n3: c.nodes[3].count, fragmentsMatch: [c.fragments.node2.match, c.fragments.node3.match] } };
}
async function cleanup(keys) { for (const k of keys) await http('DELETE', `/rows/${k}?origin=1`); }
// All nodes up, outbox empty - the starting point of every case.
async function resetSystem() { await must('POST', '/recover-all'); }
async function settle() {                       // let the replay worker / manual replay empty the outbox
  for (let i = 0; i < 4; i++) { const p = await pending(); if (!p.total) return p; await must('POST', '/replay'); await sleep(150); }
  return pending();
}

const newCase = (level, id, title, setup) => ({ level, id, title, setup, steps: [], checks: [], pass: null });
const step = (c, title, data) => c.steps.push({ title, data });
const check = (c, name, ok, detail) => c.checks.push({ name, pass: !!ok, detail });
async function finish(c, keys = []) {
  const k = await consistency();
  step(c, 'Consistency check (Node 1 = Node 2 + Node 3, fragments identical)', k.detail);
  check(c, 'All nodes consistent after recovery', k.ok, k.detail);
  await cleanup(keys);
  c.pass = c.checks.every((x) => x.pass);
  return c;
}
const summarize = (rs) => rs.map((r) => ({ status: r.status, version: r.data.version, appliedOn: r.data.appliedOn, pendingFor: r.data.pendingFor, error: r.data.error }));

// ---------------------------------------------------------------- Failure Cases 1-4: a node is down while transactions run
async function nodeDownCases(level, X) {
  const failId = X === 1 ? 'Failure Case 1' : `Failure Case 3 (Node ${X})`;
  const recId = X === 1 ? 'Failure Case 2' : `Failure Case 4 (Node ${X})`;
  const writers = X === 1 ? 'Nodes 2 and 3' : 'the central node';
  const c1 = newCase(level, failId, X === 1 ? 'Writes at Nodes 2/3 cannot replicate to the central node (Node 1 is down)' : `Writes at the central node cannot replicate to Node ${X} (Node ${X} is down)`,
    `Node ${X} crashes. Six transactions run concurrently from ${writers}: 2 updates, 2 inserts and 2 deletes, spread over both fragments, while 2 readers keep reading.`);
  const c2 = newCase(level, recId, X === 1 ? 'Central node (Node 1) recovers and replays the writes it missed' : `Node ${X} recovers and replays the writes it missed`,
    `Node ${X} is brought back online. The outbox (replication_log) held by the surviving nodes is replayed to it.`);
  await resetSystem();

  const A = await seedRow(0, 10), B = await seedRow(1, 10), E = await seedRow(0, 10), F = await seedRow(1, 10);
  const C = newKey(0), D = newKey(1);
  const up = [1, 2, 3].filter((n) => n !== X);
  const org = (i) => (X === 1 ? up[i % 2] : 1);
  const ops = [
    { op: 'UPDATE', key: A, run: () => put(A, org(0), { arrival_delay_min: 21 }, 200) },
    { op: 'UPDATE', key: B, run: () => put(B, org(1), { arrival_cancelled: 1 }, 200) },
    { op: 'INSERT', key: C, run: () => insert(C, org(2), 5, 200) },
    { op: 'INSERT', key: D, run: () => insert(D, org(3), 5, 200) },
    { op: 'DELETE', key: E, run: () => del(E, org(4), 200) },
    { op: 'DELETE', key: F, run: () => del(F, org(5), 200) },
  ];
  const expectedPending = ops.filter((o) => replicasOf(o.key).includes(X)).length;

  await crash(X);
  step(c1, `Node ${X} crashed`, { downNodes: [X] });
  const [writes, reads] = await Promise.all([
    Promise.all(ops.map((o) => o.run())),
    Promise.all(up.map((n) => http('GET', `/rows/${A}?origin=${n}&holdMs=100`))),
  ]);
  step(c1, 'Concurrent transactions while the node is down', ops.map((o, i) => ({ op: o.op, key: o.key, origin: org(i), ...summarize([writes[i]])[0] })));
  check(c1, 'All six transactions committed despite the failure (write-all-available)', writes.every((w) => w.ok), writes.map((w) => w.status));
  check(c1, `No transaction wrote to the crashed node ${X}`, writes.every((w) => w.ok && !w.data.appliedOn.includes(X)), writes.map((w) => w.data.appliedOn));
  check(c1, `Changes for Node ${X}'s rows were queued for it (pendingFor = [${X}]), other rows were not`,
    writes.every((w, i) => w.ok && same(w.data.pendingFor, replicasOf(ops[i].key).includes(X) ? [X] : [])), writes.map((w) => w.data.pendingFor));
  check(c1, 'Concurrent readers were served by a surviving replica', reads.every((r) => r.ok && r.data.servedBy !== X), reads.map((r) => r.data.servedBy));
  const ryw = await Promise.all(up.map((n) => must('GET', `/rows/${A}?origin=${n}`)));
  check(c1, 'Users still read the new value at every surviving node (failure is hidden)', ryw.every((r) => r.row.arrival_delay_min === 21), ryw.map((r) => r.servedBy));
  const down = await http('GET', `/rows/${A}?origin=${X}`);
  check(c1, `A request addressed to the crashed site itself is rejected (503)`, down.status === 503, down.data.error);
  const p1 = await pending();
  step(c1, 'Replication log (outbox) while the node is down', p1);
  check(c1, `Outbox holds ${expectedPending} entries targeting Node ${X}`, pendingFor(p1, X) === expectedPending && p1.total === expectedPending, p1);
  const k1 = await consistency();
  step(c1, 'Consistency while the node is down', { consistent: k1.ok, note: `Node ${X} is expected to be stale` });
  check(c1, `Nodes diverge while Node ${X} is down (expected - the log has the missing changes)`, expectedPending === 0 || !k1.ok, k1.detail);
  c1.pass = c1.checks.every((x) => x.pass);

  // ---- recovery
  const rec = await recover(X);
  step(c2, `Node ${X} recovered - replay report`, { pendingBefore: rec.pendingBefore.total, applied: rec.replay.applied, failed: rec.replay.failed, rounds: rec.replay.rounds, pendingAfter: rec.pendingAfter.total });
  c2.metrics = { replayed: rec.replay.applied, failed: rec.replay.failed };
  check(c2, 'Replay finished without failures', rec.replay.failed === 0, rec.replay);
  check(c2, 'Outbox is empty after recovery', rec.pendingAfter.total === 0, rec.pendingAfter);
  await expectCopies(c2, 'UPDATE of A (delay 21, version 2) present on both replicas', A, row(21, 0, 2));
  await expectCopies(c2, 'UPDATE of B (cancelled 1, version 2) present on both replicas', B, row(10, 1, 2));
  await expectCopies(c2, 'INSERT of C present on both replicas', C, row(5, 0, 1));
  await expectCopies(c2, 'INSERT of D present on both replicas', D, row(5, 0, 1));
  await expectCopies(c2, 'DELETE of E applied on both replicas', E, null);
  await expectCopies(c2, 'DELETE of F applied on both replicas', F, null);
  await finish(c2, [A, B, C, D]);
  return [c1, c2];
}

// ---------------------------------------------------------------- crash WHILE transactions are executing
async function inflightCrash(level, X) {
  const c = newCase(level, `In-flight crash (Node ${X})`, `Node ${X} crashes while six transactions are executing`,
    `Six updates (3 even keys, 3 odd keys, origins 1,2,3,1,2,3) hold their locks 1000 ms. Node ${X} crashes after 400 ms, i.e. before any of them commits. Each transaction must end either acknowledged (and survive) or aborted (and leave no trace).`);
  await resetSystem();
  const keys = [];
  for (const p of [0, 1, 0, 1, 0, 1]) keys.push(await seedRow(p, 10));
  const origins = [1, 2, 3, 1, 2, 3];
  const run = keys.map((k, i) => put(k, origins[i], { arrival_delay_min: 50 + i }, 1000));
  await sleep(400);
  await crash(X);
  step(c, `Node ${X} crashed with 6 transactions in flight`, { downNodes: [X] });
  const rs = await Promise.all(run);
  const acked = rs.map((r) => r.ok);
  step(c, 'Outcome of each transaction', rs.map((r, i) => ({ key: keys[i], fragmentOwner: ownerOf(keys[i]), origin: origins[i], outcome: r.ok ? (r.data.pendingFor.length ? `committed, queued for Node ${r.data.pendingFor}` : 'committed') : `aborted (${r.status})`, error: r.data.error })));
  check(c, 'Every transaction ended cleanly: committed, or aborted with 503 - none failed in any other way', rs.every((r) => r.ok || r.status === 503), rs.map((r) => r.status));
  if (X === 1) check(c, 'Losing the central node before commit aborts all six transactions atomically', rs.every((r) => !r.ok), rs.map((r) => r.status));
  else {
    check(c, 'Central commits first, so all six are acknowledged', rs.every((r) => r.ok), rs.map((r) => r.status));
    check(c, `Exactly the three rows owned by Node ${X} were queued for it`, rs.filter((r) => r.ok && same(r.data.pendingFor, [X])).length === 3, rs.map((r) => r.data.pendingFor));
  }
  // What a surviving node shows while X is still down: new value for acknowledged txns, old value for aborted ones.
  const vis = [];
  const viewer = [1, 2, 3].find((n) => n !== X);
  for (let i = 0; i < keys.length; i++) {
    const r = await http('GET', `/rows/${keys[i]}?origin=${viewer}`);
    vis.push({ key: keys[i], delay: r.ok && r.data.row ? r.data.row.arrival_delay_min : null });
  }
  step(c, `Values visible at Node ${viewer} while Node ${X} is still down`, vis);
  check(c, 'No half-applied transaction is visible (acknowledged -> new value, aborted -> old value)', vis.every((v, i) => v.delay === (acked[i] ? 50 + i : 10)), vis);

  const rec = await recover(X);
  const p = await settle();
  step(c, `Node ${X} recovered`, { replayed: rec.replay.applied, failed: rec.replay.failed, pendingAfter: p.total });
  c.metrics = { replayed: rec.replay.applied, failed: rec.replay.failed };
  check(c, 'Outbox empty after recovery', p.total === 0, p);
  for (let i = 0; i < keys.length; i++) {
    await expectCopies(c, `Key ${i + 1}: ${acked[i] ? 'acknowledged write present (delay ' + (50 + i) + ', v2)' : 'aborted write left no trace (delay 10, v1)'} on both replicas`, keys[i], acked[i] ? row(50 + i, 0, 2) : row(10, 0, 1));
  }
  return finish(c, keys);
}

// ---------------------------------------------------------------- global crash
async function globalCrash(level) {
  const c = newCase(level, 'Global crash', 'All nodes crash while transactions are executing; the system restarts and recovers',
    'Three transactions commit first (they must survive). Then six more start (hold 1000 ms) and ALL nodes crash after 400 ms. After the restart nothing of the six may be visible, and re-running them must succeed.');
  await resetSystem();
  const pre = [await seedRow(0), await seedRow(1), await seedRow(0)];
  const infl = [];
  for (const p of [1, 0, 1, 0, 1, 0]) infl.push(await seedRow(p));
  const a = await Promise.all(pre.map((k, i) => put(k, (i % 3) + 1, { arrival_delay_min: 40 + i })));
  step(c, 'Three transactions committed before the crash', summarize(a));
  check(c, 'The three pre-crash transactions committed', a.every((r) => r.ok), a.map((r) => r.status));

  const run = infl.map((k, i) => put(k, (i % 3) + 1, { arrival_delay_min: 50 + i }, 1000));
  await sleep(400);
  await must('POST', '/crash-all');
  step(c, 'GLOBAL CRASH with 6 transactions in flight', { downNodes: [1, 2, 3] });
  const rs = await Promise.all(run);
  step(c, 'In-flight transactions', rs.map((r) => ({ status: r.status, error: r.data.error })));
  check(c, 'All six in-flight transactions were aborted (503)', rs.every((r) => r.status === 503), rs.map((r) => r.status));
  const w = await put(pre[0], 1, { arrival_delay_min: 1 });
  const r = await http('GET', `/rows/${pre[0]}?origin=1`);
  check(c, 'New writes and reads are rejected cleanly while everything is down', w.status === 503 && r.status === 503, { write: w.status, read: r.status });
  const k = await consistency();
  check(c, 'Databases are consistent right after the crash (aborted transactions left nothing behind)', k.ok, k.detail);

  const rec = await must('POST', '/recover-all');
  step(c, 'Restart: all nodes recovered, outbox replayed', rec);
  check(c, 'Nothing left to replay after restart', rec.pending.total === 0, rec.pending);
  for (let i = 0; i < pre.length; i++) await expectCopies(c, `Pre-crash transaction ${i + 1} survived the crash on both replicas`, pre[i], row(40 + i, 0, 2));
  for (let i = 0; i < infl.length; i++) await expectCopies(c, `In-flight transaction ${i + 1} left no trace (delay 10, v1)`, infl[i], row(10, 0, 1));
  const retry = await Promise.all(infl.map((key, i) => put(key, (i % 3) + 1, { arrival_delay_min: 50 + i })));
  step(c, 'The same six transactions re-run after recovery', summarize(retry));
  check(c, 'All six succeed when re-run', retry.every((x) => x.ok), retry.map((x) => x.status));
  for (let i = 0; i < infl.length; i++) await expectCopies(c, `Re-run ${i + 1} applied on both replicas`, infl[i], row(50 + i, 0, 2));
  return finish(c, [...pre, ...infl]);
}

// ---------------------------------------------------------------- recovery while new transactions run
async function recoveryRace(level, X) {
  const c = newCase(level, `Recovery race (Node ${X})`, `Node ${X} recovers while new transactions update the same rows`,
    `Node ${X} is down while four rows are updated (round 1, v2). Then Node ${X} is recovered AT THE SAME TIME as round 2 updates the same four rows (v3). The replay of the old v2 entries must never overwrite the newer v3 data.`);
  await resetSystem();
  const keys = [];
  for (const p of [0, 1, 0, 1]) keys.push(await seedRow(p, 10));
  const up = [1, 2, 3].filter((n) => n !== X);
  await crash(X);
  const r1 = await Promise.all(keys.map((k, i) => put(k, up[i % up.length], { arrival_delay_min: 60 + i })));
  step(c, `Round 1 while Node ${X} is down`, summarize(r1));
  check(c, 'Round 1 committed', r1.every((r) => r.ok), r1.map((r) => r.status));
  const p1 = await pending();
  step(c, 'Outbox before recovery', p1);

  const [rec, ...r2] = await Promise.all([recover(X), ...keys.map((k, i) => put(k, up[(i + 1) % up.length], { arrival_delay_min: 70 + i }, 100))]);
  step(c, `Recovery of Node ${X} (concurrent with round 2)`, { replayed: rec.replay.applied, failed: rec.replay.failed, pendingAfter: rec.pendingAfter.total });
  step(c, 'Round 2 (concurrent with the recovery)', summarize(r2));
  c.metrics = { replayed: rec.replay.applied, failed: rec.replay.failed };
  check(c, 'Round 2 transactions all committed during the recovery', r2.every((r) => r.ok), r2.map((r) => r.status));
  const p = await settle();
  check(c, 'Outbox empty once the dust settles', p.total === 0, p);
  for (let i = 0; i < keys.length; i++) await expectCopies(c, `Key ${i + 1}: newest write (delay ${70 + i}, v3) wins on both replicas - stale replay ignored`, keys[i], row(70 + i, 0, 3));
  return finish(c, keys);
}

// ---------------------------------------------------------------- two nodes down at once
async function twoNodesDown(level) {
  const c = newCase(level, 'Two nodes down', 'Node 1 and Node 2 are down at the same time',
    'An even-key row (replicas Node 1 + Node 2) becomes unavailable; an odd-key row (replicas Node 1 + Node 3) stays available through Node 3. Both nodes then recover one after the other.');
  await resetSystem();
  const E = await seedRow(0, 10), O = await seedRow(1, 10);
  await crash(1); await crash(2);
  step(c, 'Nodes 1 and 2 crashed', { downNodes: [1, 2] });
  const [we, wo, re] = await Promise.all([put(E, 3, { arrival_delay_min: 31 }), put(O, 3, { arrival_delay_min: 32 }), http('GET', `/rows/${E}?origin=3`)]);
  const ro = await http('GET', `/rows/${O}?origin=3`);               // after the write, so it must see the new value
  step(c, 'Transactions at Node 3', { writeEven: { status: we.status, error: we.data.error }, writeOdd: { status: wo.status, appliedOn: wo.data.appliedOn, pendingFor: wo.data.pendingFor }, readEven: re.status, readOdd: ro.status });
  check(c, 'Write to the even row is rejected (no replica reachable) - 503', we.status === 503, we.data.error);
  check(c, 'Read of the even row is rejected (no replica reachable) - 503', re.status === 503, re.data.error);
  check(c, 'Write to the odd row succeeds on Node 3 and is queued for Node 1', wo.ok && same(wo.data.appliedOn, [3]) && same(wo.data.pendingFor, [1]), wo.data);
  check(c, 'Odd row is still readable (served by Node 3)', ro.ok && ro.data.row.arrival_delay_min === 32, ro.data);
  const r1 = await recover(1);
  const r2 = await recover(2);
  step(c, 'Recovery', { node1: { replayed: r1.replay.applied, failed: r1.replay.failed }, node2: { replayed: r2.replay.applied, failed: r2.replay.failed } });
  c.metrics = { replayed: r1.replay.applied + r2.replay.applied, failed: r1.replay.failed + r2.replay.failed };
  const p = await settle();
  check(c, 'Outbox empty after both nodes recovered', p.total === 0, p);
  await expectCopies(c, 'Rejected write left the even row untouched (delay 10, v1)', E, row(10, 0, 1));
  await expectCopies(c, 'Odd row updated on both replicas (delay 32, v2)', O, row(32, 0, 2));
  return finish(c, [E, O]);
}

// ---------------------------------------------------------------- report
const SETUP = {
  topology: 'Node 1 = central (all rows); Node 2 = even stop_event_key; Node 3 = odd keys. Every row has two replicas: Node 1 and its owner fragment.',
  failureModel: 'Soft crash simulator: a crashed node refuses new transactions and aborts in-flight ones at commit time (as an unreachable server would from the app\'s point of view). The MySQL container keeps running so the report can inspect the real stored state. "Global crash" = all three nodes at once.',
  recoveryStrategy: 'Transactional outbox. A write is applied on every reachable replica in one coordinated unit; for each unreachable replica a replication_log row (PENDING) is inserted atomically with the data change. On recovery (or from the 5 s replay worker) each node\'s log is replayed in order per target with a version check, so replays are idempotent and a stale entry can never overwrite newer data. A transaction whose central commit is lost is aborted as a whole; if only the owner is lost after the central committed, the change is queued for replay.',
  concurrency: 'Transactions overlap by construction: each holds its locks 200-1000 ms, and crashes are injected 400 ms into a 1000 ms hold so that every crash happens while transactions are executing.',
  harness: `${BASE} (REST API of the web app); verification reads each replica separately (origin = Node 1 and origin = owner) after recovery.`,
  isolationLevels: LEVELS,
};

function markdown(all, started) {
  let md = `# Test script 2 - Failure and recovery\n\nRun: ${started}\n\n## Experiment setup\n\n`;
  for (const [k, v] of Object.entries(SETUP)) md += `- **${k}**: ${Array.isArray(v) ? v.join(', ') : v}\n`;
  md += `\n## Summary\n\n| Isolation level | Case | Result | Checks passed |\n|---|---|---|---|\n`;
  for (const r of all) md += `| ${r.level} | ${r.id} | ${r.pass ? 'Pass' : 'Fail'} | ${r.checks.filter((x) => x.pass).length}/${r.checks.length} |\n`;
  md += `\n## Recovery metrics (replication-log entries replayed)\n\n| Isolation level | Case | Replayed | Failed |\n|---|---|---|---|\n`;
  for (const r of all.filter((x) => x.metrics)) md += `| ${r.level} | ${r.id} | ${r.metrics.replayed} | ${r.metrics.failed} |\n`;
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
  const plan = [
    (l) => nodeDownCases(l, 1), (l) => nodeDownCases(l, 2), (l) => nodeDownCases(l, 3),
    (l) => inflightCrash(l, 1), (l) => inflightCrash(l, 2), (l) => inflightCrash(l, 3),
    globalCrash,
    (l) => recoveryRace(l, 1), (l) => recoveryRace(l, 2), (l) => recoveryRace(l, 3),
    twoNodesDown,
  ];
  for (const level of LEVELS) {
    await resetSystem();
    await must('POST', '/config', { isolation: level });
    console.log(`\n=== ${level} ===`);
    for (const fn of plan) {
      let rs;
      try { rs = [].concat(await fn(level)); } catch (e) {
        rs = [{ level, id: 'error', title: 'case aborted', setup: '', steps: [], checks: [{ name: 'Case ran without an exception', pass: false, detail: e.message }], pass: false }];
      }
      for (const r of rs) {
        all.push(r);
        console.log(`${r.pass ? 'PASS' : 'FAIL'}  ${r.id}: ${r.title}`);
        for (const x of r.checks.filter((y) => !y.pass)) console.log(`        x ${x.name}  ${JSON.stringify(x.detail).slice(0, 300)}`);
      }
      await resetSystem().catch(() => {});
    }
  }
  await resetSystem();
  const dir = path.join(__dirname, '..', 'docs', 'results');
  fs.mkdirSync(dir, { recursive: true });
  const stamp = started.replace(/[:.]/g, '-');
  fs.writeFileSync(path.join(dir, `failure-recovery-${stamp}.json`), JSON.stringify({ started, setup: SETUP, results: all }, null, 2));
  fs.writeFileSync(path.join(dir, `failure-recovery-${stamp}.md`), markdown(all, started));
  const failed = all.filter((r) => !r.pass).length;
  console.log(`\n${all.length - failed}/${all.length} cases passed. Saved docs/results/failure-recovery-${stamp}.{json,md}`);
  process.exit(failed ? 1 : 0);
})().catch((e) => { console.error('Test run failed:', e.message); process.exit(2); });