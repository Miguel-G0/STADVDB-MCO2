const express = require('express');
const { randomInt } = require('crypto');
const { NODE_IDS, ISOLATION_LEVELS, LOCAL_NODE, pools, getIsolation, setIsolation } = require('../config/nodes');
const sim = require('../failure/simulator');
const rep = require('../replication/replicator');
const { replayPending, pendingSummary, recoverNode } = require('../replication/replay');
const { checkConsistency } = require('../db/consistency');
const { ownerNode } = require('../db/fragmentation');
const { SCENARIOS, reset } = require('../scenarios');

const router = express.Router();
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);

function originOf(req) {
  const o = Number((req.body && req.body.origin) || req.query.origin || LOCAL_NODE);
  if (!NODE_IDS.includes(o)) throw Object.assign(new Error('origin must be 1, 2 or 3'), { status: 400 });
  if (sim.isDown(o)) throw Object.assign(new Error(`Node ${o} (this site) is down. Use the web app of another node.`), { status: 503 });
  return o;
}

router.get('/status', wrap(async (req, res) => {
  const nodes = [];
  for (const id of NODE_IDS) {
    let reachable = true;
    try { await pools[id].query('SELECT 1'); } catch (_) { reachable = false; }
    nodes.push({ id, role: id === 1 ? 'central (all rows)' : `fragment (${id === 2 ? 'even' : 'odd'} keys)`, simulatedDown: sim.isDown(id), reachable });
  }
  res.json({ localNode: LOCAL_NODE, isolation: getIsolation(), isolationLevels: ISOLATION_LEVELS, nodes, pending: await pendingSummary(), events: sim.events() });
}));

router.get('/config', (req, res) => res.json({ isolation: getIsolation(), isolationLevels: ISOLATION_LEVELS }));
router.post('/config', (req, res) => res.json({ isolation: setIsolation(req.body.isolation) }));

router.get('/stats', wrap(async (req, res) => res.json(await checkConsistency())));
router.get('/consistency', wrap(async (req, res) => res.json(await checkConsistency())));

// Browse the rows physically stored on one node.
router.get('/rows', wrap(async (req, res) => {
  const node = Number(req.query.node || 1);
  if (!NODE_IDS.includes(node)) return res.status(400).json({ error: 'node must be 1, 2 or 3' });
  sim.assertUp(node);
  const limit = Math.min(Number(req.query.limit) || 20, 200);
  const offset = Number(req.query.offset) || 0;
  const [rows] = await pools[node].query('SELECT * FROM stop_event ORDER BY stop_event_key LIMIT ? OFFSET ?', [limit, offset]);
  res.json({ node, rows });
}));

router.get('/rows/:key', wrap(async (req, res) => {
  res.json(await rep.readRow(req.params.key, { origin: originOf(req), holdMs: Number(req.query.holdMs) || 0, isolation: req.query.isolation || getIsolation() }));
}));

router.post('/rows', wrap(async (req, res) => {
  const b = req.body || {};
  const key = b.stop_event_key || (Date.now() * 1000 + randomInt(0, 1000));
  res.status(201).json(await rep.writeRow({ op: 'INSERT', key, data: b, origin: originOf(req), holdMs: Number(b.holdMs) || 0 }));
}));

router.put('/rows/:key', wrap(async (req, res) => {
  res.json(await rep.writeRow({ op: 'UPDATE', key: req.params.key, data: req.body || {}, origin: originOf(req), holdMs: Number((req.body || {}).holdMs) || 0 }));
}));

router.delete('/rows/:key', wrap(async (req, res) => {
  res.json(await rep.writeRow({ op: 'DELETE', key: req.params.key, origin: originOf(req), holdMs: Number(req.query.holdMs) || 0 }));
}));

router.get('/owner/:key', (req, res) => res.json({ key: Number(req.params.key), owner: ownerNode(req.params.key), replicas: [1, ownerNode(req.params.key)] }));

// ---- failure simulation ----
router.post('/nodes/:id/crash', (req, res) => { sim.crash(req.params.id); res.json({ downNodes: sim.downNodes() }); });
router.post('/nodes/:id/recover', wrap(async (req, res) => res.json(await recoverNode(req.params.id))));
router.post('/crash-all', (req, res) => { sim.crashAll(); res.json({ downNodes: sim.downNodes() }); });
router.post('/recover-all', wrap(async (req, res) => { res.json({ pending: await reset() }); }));
router.post('/replay', wrap(async (req, res) => res.json(await replayPending())));

router.get('/log', wrap(async (req, res) => {
  const node = Number(req.query.node || 0);
  const ids = node ? [node] : NODE_IDS;
  const out = [];
  for (const n of ids) {
    try {
      const [rows] = await pools[n].query('SELECT * FROM replication_log ORDER BY log_id DESC LIMIT 50');
      out.push(...rows.map((r) => ({ ...r, stored_on: n })));
    } catch (_) { /* unreachable */ }
  }
  res.json(out);
}));

// ---- experiments ----
router.post('/scenarios/:name', wrap(async (req, res) => {
  const run = SCENARIOS[req.params.name];
  if (!run) return res.status(404).json({ error: `Unknown scenario. Available: ${Object.keys(SCENARIOS).join(', ')}` });
  res.json(await run({ ...req.query, ...(req.body || {}) }));
}));
router.get('/scenarios', (req, res) => res.json(Object.keys(SCENARIOS)));

router.use((err, req, res, next) => { // eslint-disable-line no-unused-vars
  const status = err.status || (err.code === 'NODE_DOWN' ? 503 : 500);
  if (status === 500) console.error(err);
  res.status(status).json({ error: err.message, code: err.code });
});

module.exports = router;
