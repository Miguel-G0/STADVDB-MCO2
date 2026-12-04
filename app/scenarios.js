// Pre-built experiments - the 3 concurrency cases, the 4 failure/recovery cases, global crash,
// and a throughput benchmark used to justify the isolation level
// each returns a structured report 
const { pools, getIsolation } = require('./config/nodes');
const sim = require('./failure/simulator');
const rep = require('./replication/replicator');
const { replayPending, pendingSummary, drain } = require('./replication/replay');
const { checkConsistency } = require('./db/consistency');
const { metrics, sleep } = require('./db/transaction');

const newReport = (scenario, description) => ({ scenario, description, isolation: getIsolation(), startedAt: new Date().toISOString(), steps: [], pass: null });
const note = (r, title, data) => { r.steps.push({ step: r.steps.length + 1, title, ...(data !== undefined ? { data } : {}) }); };
const strip = (row) => (row ? { key: row.stop_event_key, delay: row.arrival_delay_min, cancelled: row.arrival_cancelled, version: row.version } : null);

async function pickKey(parity, offset = 0) {
  const [rows] = await pools[1].query(
    'SELECT stop_event_key FROM stop_event WHERE MOD(stop_event_key, 2) = ? ORDER BY stop_event_key LIMIT 1 OFFSET ?', [parity, offset]);
  if (!rows.length) throw Object.assign(new Error('Node 1 has no rows with that key parity - run `npm run load` first'), { status: 409 });
  return Number(rows[0].stop_event_key);
}
function genKey(parity) {
  let k = Date.now() * 1000 + Math.floor(Math.random() * 1000);
  if (k % 2 !== parity) k += 1;
  return k;
}

async function reset() {
  sim.recoverAll();
  await drain(10);
  return pendingSummary();
}

async function finish(r, extra = {}) {
  r.consistency = await checkConsistency();
  r.finishedAt = new Date().toISOString();
  return Object.assign(r, extra);
}

// Concurrency control 
async function concurrencyCase1() {
  const r = newReport('concurrency-case1', 'Concurrent transactions at Nodes 1, 2 and 3 read the same data item');
  await reset();
  const key = await pickKey(0);
  const reads = await Promise.all([1, 2, 3].map((n) => rep.readRow(key, { origin: n, holdMs: 300 })));
  note(r, 'Three concurrent reads of the same row', reads.map((x) => ({ origin: x.origin, servedBy: x.servedBy, ms: x.ms, row: strip(x.row), secondRead: strip(x.secondRead) })));
  const distinct = new Set(reads.map((x) => JSON.stringify(strip(x.row))));
  note(r, 'All readers saw the same value', { distinctValues: distinct.size });
  await finish(r);
  r.pass = distinct.size === 1 && r.consistency.consistent;
  return r;
}

async function concurrencyCase2() {
  const r = newReport('concurrency-case2', 'One transaction writes a row while transactions at other nodes read it');
  await reset();
  const key = await pickKey(0);
  const before = (await rep.readRow(key, { origin: 1 })).row;
  const newDelay = (before.arrival_delay_min || 0) + 7;
  note(r, 'Value before', strip(before));

  const writer = rep.writeRow({ op: 'UPDATE', key, data: { arrival_delay_min: newDelay }, origin: 2, holdMs: 1500 });
  await sleep(300);
  const readerSpecs = [{ origin: 1, holdMs: 0 }, { origin: 2, holdMs: 0 }, { origin: 3, holdMs: 0 }, { origin: 1, holdMs: 2000 }];
  const [w, readers] = await Promise.all([writer, Promise.all(readerSpecs.map((s) => rep.readRow(key, s)))]);
  note(r, 'Writer (Node 2, holds its locks 1.5 s before commit)', { version: w.version, appliedOn: w.appliedOn, newDelay });

  const analysis = readers.map((x, i) => {
    const first = strip(x.row);
    const second = strip(x.secondRead);
    return {
      reader: `${i + 1}: origin ${x.origin}${readerSpecs[i].holdMs ? ' (reads twice)' : ''}`, servedBy: x.servedBy, waitedMs: x.ms,
      firstRead: first, secondRead: second,
      dirtyRead: first.version === w.version && x.firstReadAt < w.committedAt - 150,   // 150 ms: committedAt is taken after both commits
      nonRepeatableRead: !!second && JSON.stringify(first) !== JSON.stringify(second),
    };
  });
  note(r, 'Readers', analysis);
  r.anomalies = { dirtyReads: analysis.filter((a) => a.dirtyRead).length, nonRepeatableReads: analysis.filter((a) => a.nonRepeatableRead).length };
  await finish(r);
  r.pass = r.consistency.consistent;
  return r;
}

async function concurrencyCase3() {
  const r = newReport('concurrency-case3', 'Transactions at Nodes 1, 2 and 3 write the same data item concurrently');
  await reset();
  const key = await pickKey(1);
  const before = (await rep.readRow(key, { origin: 1 })).row;
  note(r, 'Value before', strip(before));
  const settled = await Promise.allSettled([1, 2, 3].map((n, i) =>
    rep.writeRow({ op: 'UPDATE', key, data: { arrival_delay_min: 100 + i * 10 }, origin: n, holdMs: 600 })));
  const results = settled.map((s, i) => (s.status === 'fulfilled'
    ? { origin: i + 1, ok: true, version: s.value.version, appliedOn: s.value.appliedOn, ms: s.value.ms }
    : { origin: i + 1, ok: false, error: s.reason.message }));
  note(r, 'Three concurrent writers (serialized by the row locks)', results);
  const after = (await rep.readRow(key, { origin: 1 })).row;
  const ownerRow = (await rep.readRow(key, { origin: 3 })).row;
  note(r, 'Value after (central / owner)', { central: strip(after), owner: strip(ownerRow) });
  await finish(r);
  const versions = results.filter((x) => x.ok).map((x) => x.version).sort((a, b) => a - b);
  const sequential = versions.every((v, i) => v === before.version + 1 + i);
  r.pass = results.every((x) => x.ok) && sequential && after.version === before.version + 3 && r.consistency.consistent;
  return r;
}

// Failure and Recovery 
// Cases 1 & 3: replication to the other replica fails because it is down. The write still succeeds on the
// reachable replica, and the change is queued in replication_log. The crashed node is left down.
async function failureWhileReplicating(name, description, { crashNode, origin, parity }) {
  const r = newReport(name, description);
  await reset();
  const key = await pickKey(parity);
  const before = (await rep.readRow(key, { origin })).row;
  sim.crash(crashNode);
  note(r, `Node ${crashNode} crashed`, { downNodes: sim.downNodes() });
  const w = await rep.writeRow({ op: 'UPDATE', key, data: { arrival_delay_min: (before.arrival_delay_min || 0) + 11 }, origin });
  note(r, `Write issued at Node ${origin} while Node ${crashNode} is down`, { version: w.version, appliedOn: w.appliedOn, queuedFor: w.pendingFor });
  const pending = await pendingSummary();
  note(r, 'Replication log (outbox)', pending);
  const readBack = await rep.readRow(key, { origin });
  note(r, 'User still reads the new value (shielded from the failure)', { servedBy: readBack.servedBy, row: strip(readBack.row) });
  r.consistency = await checkConsistency();
  note(r, `Expected divergence: Node ${crashNode} is stale until it recovers`, { consistent: r.consistency.consistent });
  r.finishedAt = new Date().toISOString();
  r.leftDown = sim.downNodes();
  r.pass = w.appliedOn.includes(origin) && w.pendingFor.includes(crashNode) && pending.total > 0 && !r.consistency.consistent;
  return r;
}

// Cases 2 & 4: the crashed node recovers and missed several writes (2 updates + 1 insert) made concurrently.
async function recoveryCase(name, description, { crashNode, origins, parity }) {
  const r = newReport(name, description);
  await reset();
  const k1 = await pickKey(parity, 0);
  const k2 = await pickKey(parity, 1);
  const k3 = genKey(parity);
  sim.crash(crashNode);
  note(r, `Node ${crashNode} crashed`, { downNodes: sim.downNodes() });
  const writes = await Promise.all([
    rep.writeRow({ op: 'UPDATE', key: k1, data: { arrival_delay_min: 21 }, origin: origins[0] }),
    rep.writeRow({ op: 'UPDATE', key: k2, data: { arrival_cancelled: 1 }, origin: origins[1] }),
    rep.writeRow({ op: 'INSERT', key: k3, data: { date_key: 20250101, station_key: 1, arrival_delay_min: 5, arrival_cancelled: 0 }, origin: origins[0] }),
  ]);
  note(r, 'Concurrent writes while the node is down', writes.map((w) => ({ op: w.op, key: w.key, version: w.version, appliedOn: w.appliedOn, queuedFor: w.pendingFor })));
  const pendingBefore = await pendingSummary();
  const before = await checkConsistency();
  note(r, 'State before recovery', { pending: pendingBefore, consistent: before.consistent });

  sim.recover(crashNode);
  note(r, `Node ${crashNode} comes back online`, { downNodes: sim.downNodes() });
  const replay = await drain();
  note(r, 'Replay of the replication log', replay);
  const pendingAfter = await pendingSummary();
  note(r, 'Pending entries after recovery', pendingAfter);
  await finish(r);
  r.pass = !before.consistent && pendingBefore.total >= 3 && pendingAfter.total === 0 && r.consistency.consistent;
  return r;
}

async function globalCrash() {
  const r = newReport('global-crash', 'All nodes crash while concurrent transactions are running; system recovers consistently');
  await reset();
  const keys = [];
  for (let i = 0; i < 3; i++) { keys.push(await pickKey(0, i)); keys.push(await pickKey(1, i)); }
  const versionsBefore = {};
  for (const k of keys) versionsBefore[k] = (await rep.readRow(k, { origin: 1 })).row.version;

  const inflight = keys.map((k, i) => rep.writeRow({ op: 'UPDATE', key: k, data: { arrival_delay_min: 50 + i }, origin: (i % 3) + 1, holdMs: 800 }));
  await sleep(300);
  sim.crashAll();
  note(r, 'Global crash while 6 transactions are in flight', { downNodes: sim.downNodes() });
  const settled = await Promise.allSettled(inflight);
  const aborted = settled.filter((s) => s.status === 'rejected').length;
  note(r, 'In-flight transactions', { aborted, committed: settled.length - aborted, errors: [...new Set(settled.filter((s) => s.status === 'rejected').map((s) => s.reason.message))] });

  let rejected = null;
  try { await rep.writeRow({ op: 'UPDATE', key: keys[0], data: { arrival_delay_min: 1 }, origin: 1 }); } catch (e) { rejected = e.message; }
  note(r, 'New write while everything is down is rejected cleanly', { error: rejected });

  const mid = await checkConsistency();
  const versionsMid = {};
  for (const k of keys) { const [row] = (await pools[1].query('SELECT version FROM stop_event WHERE stop_event_key=?', [k]))[0]; versionsMid[k] = row.version; }
  const noPartial = keys.every((k) => versionsMid[k] === versionsBefore[k]);
  note(r, 'Aborted transactions left no partial writes', { consistent: mid.consistent, versionsUnchanged: noPartial });

  sim.recoverAll();
  const replay = await drain();
  note(r, 'All nodes recovered; outbox replayed', replay);
  const retried = await Promise.allSettled(keys.map((k, i) => rep.writeRow({ op: 'UPDATE', key: k, data: { arrival_delay_min: 50 + i }, origin: (i % 3) + 1 })));
  note(r, 'Same transactions retried after recovery', { succeeded: retried.filter((s) => s.status === 'fulfilled').length, of: retried.length });
  await finish(r);
  r.pass = aborted === inflight.length && !!rejected && mid.consistent && noPartial && retried.every((s) => s.status === 'fulfilled') && r.consistency.consistent;
  return r;
}

// Isolation-level benchmark 
async function benchmark({ clients = 20, ops = 200, writeRatio = 0.3, hotKeys = 10 } = {}) {
  const r = newReport('benchmark', `${clients} concurrent clients, ${ops} operations, ${Math.round(writeRatio * 100)}% writes on ${hotKeys} hot rows`);
  await reset();
  const keys = [];
  for (let i = 0; i < hotKeys; i++) keys.push(await pickKey(i % 2, Math.floor(i / 2)));
  metrics.deadlockRetries = 0;
  const stat = { reads: 0, writes: 0, errors: 0, latencies: [] };
  let issued = 0;
  const t0 = Date.now();
  await Promise.all(Array.from({ length: clients }, async () => {
    while (issued < ops) {
      issued++;
      const key = keys[Math.floor(Math.random() * keys.length)];
      const origin = 1 + Math.floor(Math.random() * 3);
      const s = Date.now();
      try {
        if (Math.random() < writeRatio) { 
          await rep.writeRow({ 
            op: 'UPDATE', key, data: { arrival_delay_min: Math.floor(Math.random() * 60) }, origin 
          }); 
          stat.writes++; 
        }
        else { 
          await rep.readRow(key, { origin }); 
          stat.reads++; 
        }
        stat.latencies.push(Date.now() - s);
      } catch (_) { stat.errors++; }
    }
  }));
  const seconds = (Date.now() - t0) / 1000;
  const lat = stat.latencies.sort((a, b) => a - b);
  r.metrics = {
    seconds: Number(seconds.toFixed(2)), committed: stat.reads + stat.writes, reads: stat.reads, writes: stat.writes, errors: stat.errors,
    throughputTps: Number(((stat.reads + stat.writes) / seconds).toFixed(1)),
    avgLatencyMs: lat.length ? Math.round(lat.reduce((a, b) => a + b, 0) / lat.length) : null,
    p95LatencyMs: lat.length ? lat[Math.floor(lat.length * 0.95)] : null,
    deadlockRetries: metrics.deadlockRetries,
  };
  await finish(r);
  r.pass = r.consistency.consistent && stat.errors === 0;
  return r;
}

const SCENARIOS = {
  'concurrency-case1': () => concurrencyCase1(),
  'concurrency-case2': () => concurrencyCase2(),
  'concurrency-case3': () => concurrencyCase3(),
  'failure-case1': (p) => { 
    const from = Number(p.from) === 3 ? 3 : 2; 
    return failureWhileReplicating('failure-case1', `Replication from Node ${from} to the central node fails (central is down)`, { crashNode: 1, origin: from, parity: from === 2 ? 0 : 1 }); 
  },
  'failure-case2': (p) => { 
    const from = Number(p.from) === 3 ? 3 : 2; 
    return recoveryCase('failure-case2', `Central node recovers and replays the writes it missed (made at Nodes ${from === 2 ? '2 and 3' : '3 and 2'})`, { crashNode: 1, origins: [from, from === 2 ? 3 : 2], parity: from === 2 ? 0 : 1 }); 
  },
  'failure-case3': (p) => { 
    const n = Number(p.node) === 3 ? 3 : 2; 
    return failureWhileReplicating('failure-case3', `Replication from the central node to Node ${n} fails (Node ${n} is down)`, { crashNode: n, origin: 1, parity: n === 2 ? 0 : 1 }); 
  },
  'failure-case4': (p) => { 
    const n = Number(p.node) === 3 ? 3 : 2; 
    return recoveryCase('failure-case4', `Node ${n} recovers and replays the writes it missed from the central node`, { crashNode: n, origins: [1, 1], parity: n === 2 ? 0 : 1 }); 
  },
  'global-crash': () => globalCrash(),
  benchmark: (p) => benchmark({ 
    clients: Number(p.clients) || 20, ops: Number(p.ops) || 200, writeRatio: p.writeRatio !== undefined ? Number(p.writeRatio) : 0.3 
  }),
};

module.exports = { SCENARIOS, reset };