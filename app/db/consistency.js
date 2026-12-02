// Consistency verification. This is an administrator check, so it reads the databases
// directly (ignoring simulated crashes) and compares fragments with the central node.
const { pools, NODE_IDS } = require('../config/nodes');
const sim = require('../failure/simulator');
const { fragmentPredicate } = require('./fragmentation');

const FINGERPRINT = `
  COUNT(*) AS n,
  COALESCE(BIT_XOR(CRC32(CONCAT_WS('|', stop_event_key, date_key, station_key,
    IFNULL(arrival_delay_min,'N'), IFNULL(arrival_cancelled,'N'), version))), 0) AS checksum`;

async function fingerprint(node, predicate) {
  const [rows] = await pools[node].query(`SELECT ${FINGERPRINT} FROM stop_event WHERE ${predicate}`);
  return { count: Number(rows[0].n), checksum: String(rows[0].checksum) };
}

async function violations(node) {
  if (node === 1) return 0;
  const [rows] = await pools[node].query(`SELECT COUNT(*) AS n FROM stop_event WHERE NOT (${fragmentPredicate(node)})`);
  return Number(rows[0].n);
}

async function checkConsistency() {
  const out = { consistent: true, simulatedDown: sim.downNodes(), nodes: {}, fragments: {}, overlapViolations: {}, errors: {} };
  try {
    for (const n of NODE_IDS) out.nodes[n] = await fingerprint(n, '1 = 1');
    for (const n of [2, 3]) {
      const central = await fingerprint(1, fragmentPredicate(n));
      const local = out.nodes[n];
      out.fragments[`node${n}`] = { central, local, match: central.count === local.count && central.checksum === local.checksum };
      out.overlapViolations[`node${n}`] = await violations(n);
    }
  } catch (e) {
    out.errors.message = e.message;
    out.consistent = false;
    return out;
  }
  out.totalMatch = out.nodes[1].count === out.nodes[2].count + out.nodes[3].count;
  out.consistent = out.fragments.node2.match && out.fragments.node3.match && out.totalMatch
    && out.overlapViolations.node2 === 0 && out.overlapViolations.node3 === 0;
  return out;
}

module.exports = { checkConsistency };
