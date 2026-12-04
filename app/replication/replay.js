// Recovery
// replay the outbox entries (PENDING / FAILED) towards nodes that are reachable again.
const { pools, NODE_IDS } = require('../config/nodes');
const sim = require('../failure/simulator');
const { openTxn } = require('../db/transaction');
const { applyVersioned } = require('./replicator');

let running = false;

async function replayPending({ limit = 1000 } = {}) {
  const report = { applied: 0, failed: 0, skipped: 0, details: [] };
  for (const src of NODE_IDS) {
    // a down node cannot send its log
    if (sim.isDown(src)) continue;                       
    let entries;
    try {
      [entries] = await pools[src].query(
        "SELECT * FROM replication_log WHERE status IN ('PENDING','FAILED') ORDER BY log_id LIMIT ?", [limit]);
    } catch (_) { continue; }

    const blocked = new Set();
    // keep per-target ordering; stop at first failure                           
    for (const e of entries) {
      if (sim.isDown(e.target_node) || blocked.has(e.target_node)) { report.skipped++; continue; }
      const payload = typeof e.payload === 'string' ? JSON.parse(e.payload) : e.payload;
      let t;
      try {
        t = await openTxn(e.target_node, 'READ COMMITTED');
        await applyVersioned(t.conn, e.operation, payload.row, payload.version);
        await t.commit();
        await pools[src].query(
          "UPDATE replication_log SET status='APPLIED', applied_at=NOW(3), attempts=attempts+1, last_error=NULL WHERE log_id=?", [e.log_id]);
        report.applied++;
        report.details.push({ log_id: e.log_id, from: src, to: e.target_node, op: e.operation, key: e.row_key, version: payload.version });
      } catch (err) {
        if (t) await t.rollback();
        blocked.add(e.target_node);
        report.failed++;
        try {
          await pools[src].query("UPDATE replication_log SET status='FAILED', attempts=attempts+1, last_error=? WHERE log_id=?",
            [String(err.message).slice(0, 250), e.log_id]);
        } catch (_) { /* ignore */ }
      }
    }
  }
  return report;
}

async function pendingSummary() {
  const summary = { total: 0, byTarget: {} };
  for (const n of NODE_IDS) {
    try {
      const [rows] = await pools[n].query(
        "SELECT target_node, status, COUNT(*) AS c FROM replication_log WHERE status <> 'APPLIED' GROUP BY target_node, status");
      for (const r of rows) {
        const k = `node${r.target_node}`;
        summary.byTarget[k] = (summary.byTarget[k] || 0) + Number(r.c);
        summary.total += Number(r.c);
      }
    } catch (_) { /* node unreachable */ }
  }
  return summary;
}

// Retry until the outbox is empty (or no more progress can be made) 
async function drain(maxRounds = 5) {
  const total = { applied: 0, failed: 0, rounds: 0 };
  for (let i = 0; i < maxRounds; i++) {
    const r = await replayPending();
    total.applied += r.applied; total.failed += r.failed; total.rounds++;
    if (!r.applied) break;
  }
  return total;
}

// Recovery of one node - bring it back, replay what it missed, then report the result 
async function recoverNode(n) {
  const pendingBefore = await pendingSummary();
  sim.recover(n);
  const replay = await drain();
  return { node: Number(n), pendingBefore, replay, pendingAfter: await pendingSummary() };
}

function startReplayWorker(intervalMs = 5000) {
  setInterval(async () => {
    if (running) return;
    running = true;
    try { await replayPending(); } catch (e) { console.error('replay worker:', e.message); } finally { running = false; }
  }, intervalMs).unref();
}

module.exports = { replayPending, pendingSummary, drain, recoverNode, startReplayWorker };
