const { randomUUID } = require('crypto');
const { pools, getIsolation, LOCAL_NODE } = require('../config/nodes');
const sim = require('../failure/simulator');
const { ownerNode, replicasOf, holdsRow } = require('../db/fragmentation');
const { openTxn, withRetry, sleep } = require('../db/transaction');

const httpError = (status, message) => Object.assign(new Error(message), { status });
const FIELDS = ['date_key', 'station_key', 'arrival_delay_min', 'arrival_cancelled'];

function normalize(data = {}) {
  const out = {};
  for (const f of FIELDS) {
    if (data[f] === undefined) continue;
    let v = data[f];
    if (v === '' || v === null) { out[f] = null; continue; }
    if (f === 'arrival_cancelled') v = (v === true || v === 'true' || v === 1 || v === '1') ? 1 : 0;
    else v = Number(v);
    if (Number.isNaN(v)) throw httpError(400, `${f} must be a number`);
    out[f] = v;
  }
  return out;
}

async function applyVersioned(conn, op, img, version, { strictInsert = false } = {}) {
  if (op === 'DELETE') {
    await conn.query('DELETE FROM stop_event WHERE stop_event_key = ? AND version <= ?', [img.stop_event_key, version]);
    return;
  }
  if (strictInsert) {
    try {
      await conn.query(
        `INSERT INTO stop_event (stop_event_key, date_key, station_key, arrival_delay_min, arrival_cancelled, version)
         VALUES (?, ?, ?, ?, ?, ?)`,
        [img.stop_event_key, img.date_key, img.station_key, img.arrival_delay_min ?? null, img.arrival_cancelled ?? null, version]);
    } catch (e) {
      if (e.errno === 1062 || e.code === 'ER_DUP_ENTRY') throw httpError(409, `Row ${img.stop_event_key} already exists`);
      throw e;
    }
    return;
  }
  await conn.query(
    `INSERT INTO stop_event (stop_event_key, date_key, station_key, arrival_delay_min, arrival_cancelled, version)
     VALUES (?, ?, ?, ?, ?, ?)
     ON DUPLICATE KEY UPDATE
       date_key          = IF(VALUES(version) > version, VALUES(date_key), date_key),
       station_key       = IF(VALUES(version) > version, VALUES(station_key), station_key),
       arrival_delay_min = IF(VALUES(version) > version, VALUES(arrival_delay_min), arrival_delay_min),
       arrival_cancelled = IF(VALUES(version) > version, VALUES(arrival_cancelled), arrival_cancelled),
       version           = GREATEST(version, VALUES(version))`,
    [img.stop_event_key, img.date_key, img.station_key, img.arrival_delay_min ?? null, img.arrival_cancelled ?? null, version]);
}

const hasSourceNode = {};
async function insertLog(db, node, e) {
  if (hasSourceNode[node] === undefined) {
    const [c] = await db.query("SHOW COLUMNS FROM replication_log LIKE 'source_node'");
    hasSourceNode[node] = c.length > 0;
  }
  const cols = ['txn_id', 'operation', 'row_key', 'payload'];
  const vals = [e.txnId, e.op, e.key, JSON.stringify({ row: e.image, version: e.version })];
  if (hasSourceNode[node]) { cols.push('source_node'); vals.push(e.source); }
  cols.push('target_node', 'status', 'last_error');
  vals.push(e.target, e.status || 'PENDING', e.error || null);
  await db.query(`INSERT INTO replication_log (${cols.join(', ')}) VALUES (${cols.map(() => '?').join(', ')})`, vals);
}
async function queueLog(conn, entry) { await insertLog(conn, entry.source, entry); }

async function markApplied(db, { txnId, key, target }) {
  await db.query(
    "UPDATE replication_log SET status='APPLIED', applied_at=NOW(3), attempts=attempts+1, last_error=NULL " +
    "WHERE txn_id=? AND row_key=? AND target_node=? AND status <> 'APPLIED'", [txnId, key, target]);
}

async function writeRow(opts) {
  const { op, data = {}, origin = LOCAL_NODE, holdMs = 0, isolation = getIsolation() } = opts;
  if (!['INSERT', 'UPDATE', 'DELETE'].includes(op)) throw httpError(400, 'op must be INSERT, UPDATE or DELETE');
  const key = Number(opts.key);
  if (!Number.isFinite(key)) throw httpError(400, 'A numeric stop_event_key is required');
  const changes = normalize(data);
  if (op === 'INSERT' && (changes.date_key == null || changes.station_key == null)) {
    throw httpError(400, 'INSERT needs date_key and station_key');
  }
  const txnId = opts.txnId || randomUUID();
  const replicas = replicasOf(key);
  const t0 = Date.now();

  return withRetry(async () => {
    const up = replicas.filter((n) => !sim.isDown(n));
    const down = replicas.filter((n) => sim.isDown(n));
    if (!up.length) throw httpError(503, `No replica of row ${key} is reachable (nodes ${replicas.join(', ')} are down)`);

    const txns = [];
    try {
      // Phase 1 - open and lock the row on every reachable replica, in fixed order.
      for (const n of up) txns.push(await openTxn(n, isolation));
      const cur = {};
      for (const t of txns) {
        const [r] = await t.conn.query('SELECT * FROM stop_event WHERE stop_event_key = ? FOR UPDATE', [key]);
        cur[t.node] = r[0] || null;
      }
      const existing = Object.values(cur).filter(Boolean).sort((a, b) => b.version - a.version);
      if (op === 'INSERT' && existing.length) throw httpError(409, `Row ${key} already exists`);
      if (op !== 'INSERT' && !existing.length) throw httpError(404, `Row ${key} not found on any reachable replica`);

      const newVersion = (existing[0]?.version || 0) + 1;
      const base = existing[0] || {};
      const image = { stop_event_key: key };
      if (op !== 'DELETE') for (const f of FIELDS) image[f] = changes[f] !== undefined ? changes[f] : (base[f] ?? null);

      // Phase 2 (deferred) - modify the coordinator replica only
      // in the SAME local transaction write a PENDING redo record for EVERY other replica (reachable or not) 
      const primary = txns[0];
      const others = replicas.filter((n) => n !== primary.node);
      await applyVersioned(primary.conn, op, image, newVersion, { strictInsert: op === 'INSERT' });
      if (holdMs) await sleep(holdMs);       // widens the overlap window for concurrency experiments
      for (const d of others) {
        await queueLog(primary.conn, { txnId, op, key, image, version: newVersion, source: primary.node, target: d });
      }

      // COMMIT POINT - data change and all redo records become durable atomically
      // a failure up to here rolls everything back (and may be retried by withRetry)
      // nothing has touched any other replica yet.
      await primary.commit();

      // Phase 3 (redo) - apply to the remaining reachable replicas
      // from here on the outcome is decided; errors must NOT propagate (a retry would create a second version) 
      // a failed replica keeps its PENDING entry and is completed by the replay worker 
      const appliedOn = [primary.node];
      for (const t of txns.slice(1)) {
        try {
          await applyVersioned(t.conn, op, image, newVersion);
          await t.commit();
        } catch (_) {
          // no-op if commit() already rolled back and released
          await t.rollback();                
          continue;
        }
        appliedOn.push(t.node);
        try { await markApplied(pools[primary.node], { txnId, key, target: t.node }); } catch (_) { /* replay is idempotent */ }
      }
      return {
        txnId, op, key, version: newVersion, origin, owner: ownerNode(key), isolation,
        appliedOn, pendingFor: others.filter((n) => !appliedOn.includes(n)),
        committedAt: Date.now(), ms: Date.now() - t0,
      };
    } finally {
      // no-op for committed transactions
      for (const t of txns) await t.rollback();   
    }
  });
}

async function readRow(keyIn, opts = {}) {
  const { origin = LOCAL_NODE, holdMs = 0, isolation = getIsolation() } = opts;
  const key = Number(keyIn);
  if (!Number.isFinite(key)) throw httpError(400, 'A numeric stop_event_key is required');
  const replicas = replicasOf(key);
  const order = [...(holdsRow(origin, key) ? [origin] : []), ...replicas.filter((n) => n !== Number(origin))];
  const tried = [];
  const t0 = Date.now();
  const SQL = 'SELECT stop_event_key, date_key, station_key, arrival_delay_min, arrival_cancelled, version, updated_at FROM stop_event WHERE stop_event_key = ?';

  for (const n of order) {
    if (sim.isDown(n)) { tried.push({ node: n, skipped: 'down' }); continue; }
    let t;
    try {
      t = await openTxn(n, isolation);
      const [r1] = await t.conn.query(SQL, [key]);
      const firstReadAt = Date.now();
      let secondRead = null;
      if (holdMs) {
        await sleep(holdMs);
        // second read in the same transaction
        const [r2] = await t.conn.query(SQL, [key]);   
        secondRead = r2[0] || null;
      }
      await t.commit();
      return { key, origin: Number(origin), servedBy: n, owner: ownerNode(key), isolation, row: r1[0] || null, secondRead, firstReadAt, ms: Date.now() - t0, tried };
    } catch (e) {
      if (t) await t.rollback();
      if (e.code === 'NODE_DOWN') { tried.push({ node: n, skipped: 'down' }); continue; }
      throw e;
    }
  }
  throw httpError(503, `No replica of row ${key} is reachable`);
}

module.exports = { writeRow, readRow, applyVersioned, normalize, httpError, FIELDS };