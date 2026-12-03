#!/usr/bin/env node
// Brings the tables on all three nodes up to the shape the application code expects, WITHOUT losing data.
// Safe to run any number of times (it only adds what is missing).
//
//   replication_log needs:  attempts, applied_at, last_error, and status ENUM('PENDING','APPLIED','FAILED')
//   stop_event needs:       version, updated_at
//
//   node scripts/migrate_schema.js        (or: npm run migrate)
const { pools, NODE_IDS } = require('../app/config/nodes');

const LOG_ADD = [
  ['attempts', 'INT NOT NULL DEFAULT 0'],
  ['applied_at', 'TIMESTAMP(3) NULL'],
  ['last_error', 'VARCHAR(255) NULL'],
];
const EVENT_ADD = [
  ['version', 'INT NOT NULL DEFAULT 1'],
  ['updated_at', 'TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)'],
];

async function columns(node, table) {
  const [rows] = await pools[node].query(
    'SELECT COLUMN_NAME AS name, COLUMN_TYPE AS type FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?', [table]);
  return Object.fromEntries(rows.map((r) => [r.name, r.type]));
}

(async () => {
  let problems = 0;
  for (const n of NODE_IDS) {
    const say = (m) => console.log(`Node ${n}: ${m}`);
    try {
      const ev = await columns(n, 'stop_event'), log = await columns(n, 'replication_log');
      if (!Object.keys(ev).length || !Object.keys(log).length) { say('stop_event or replication_log is missing - run schema.sql on this node first'); problems++; continue; }
      let changed = 0;
      for (const [col, def] of EVENT_ADD) if (!ev[col]) { await pools[n].query(`ALTER TABLE stop_event ADD COLUMN ${col} ${def}`); say(`stop_event: added ${col}`); changed++; }
      for (const [col, def] of LOG_ADD) if (!log[col]) { await pools[n].query(`ALTER TABLE replication_log ADD COLUMN ${col} ${def}`); say(`replication_log: added ${col}`); changed++; }
      if (!/FAILED/.test(log.status || '')) {
        await pools[n].query("ALTER TABLE replication_log MODIFY status ENUM('PENDING','APPLIED','FAILED') NOT NULL DEFAULT 'PENDING'");
        say("replication_log: status now allows 'FAILED'"); changed++;
      }
      if (log.source_node) say('replication_log has a source_node column (fine, the code handles it)');
      say(changed ? `${changed} change(s) applied` : 'already up to date');
    } catch (e) { say(`FAILED: ${e.message}`); problems++; }
  }
  console.log(problems ? '\nSome nodes could not be migrated - see above.' : '\nAll nodes are up to date. Now run: node scripts/repair_replication_log.js --replay');
  process.exitCode = problems ? 1 : 0;
  for (const n of NODE_IDS) await pools[n].end();
})();
