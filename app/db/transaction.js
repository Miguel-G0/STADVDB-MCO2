// Transaction helpers
// Open a transaction on a node at a given isolation level, honor the failure simulator, and retry deadlock victims 
const { pools, ISOLATION_LEVELS } = require('../config/nodes');
const sim = require('../failure/simulator');

const metrics = { deadlockRetries: 0 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function openTxn(node, isolation) {
  if (!ISOLATION_LEVELS.includes(isolation)) throw new Error(`Invalid isolation level: ${isolation}`);
  sim.assertUp(node);
  const conn = await pools[node].getConnection();
  let done = false;
  const release = () => { if (!done) { done = true; conn.release(); } };
  try {
    await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolation}`);
    await conn.beginTransaction();
  } catch (e) { release(); throw e; }
  return {
    node,
    conn,
    async commit() {
      try {
        // a crash before commit aborts the ongoing transaction
        sim.assertUp(node);            
        await conn.commit();
      } catch (e) {
        try { await conn.rollback(); } catch (_) { /* ignore */ }
        release();
        throw e;
      }
      release();
    },
    async rollback() {
      // no-op after commit
      if (done) return;                
      try { await conn.rollback(); } catch (_) { /* ignore */ }
      release();
    },
  };
}

async function withRetry(fn, { tries = 4 } = {}) {
  for (let i = 1; ; i++) {
    try { return await fn(); } catch (e) {
      if ((e.errno === 1213 || e.code === 'ER_LOCK_DEADLOCK') && i < tries) {
        metrics.deadlockRetries++;
        await sleep(20 * i + Math.random() * 30);
        continue;
      }
      throw e;
    }
  }
}

module.exports = { openTxn, withRetry, metrics, sleep };
