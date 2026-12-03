#!/usr/bin/env node
// Repairs replication_log rows that were written with the wrong target_node / status (the symptom:
// "Recover All and Replay" finishes but the nodes stay inconsistent).
//
// A log row is stored on the node that WAS reachable and must target the OTHER replica of its row.
// Rows whose target_node is anything else are reset to the correct target and re-queued as PENDING.
// Replays are version-checked, so re-queueing a row that was in fact already applied is harmless.
//
//   node scripts/repair_replication_log.js          then press "Recover All and Replay" (or run with --replay)
//   node scripts/repair_replication_log.js --replay also calls POST /api/recover-all on the running app
const { pools, NODE_IDS } = require('../app/config/nodes');
const { replicasOf } = require('../app/db/fragmentation');

(async () => {
  let seen = 0, fixed = 0;
  try {
    for (const n of NODE_IDS) {
      let rows;
      try { [rows] = await pools[n].query('SELECT log_id, row_key, target_node FROM replication_log'); } catch (e) { console.log(`Node ${n}: skipped (${e.message})`); continue; }
      for (const r of rows) {
        seen++;
        const reps = replicasOf(r.row_key);
        if (!reps.includes(n)) continue;
        const want = reps.find((x) => x !== n);
        if (Number(r.target_node) === want) continue;
        await pools[n].query("UPDATE replication_log SET target_node = ?, status = 'PENDING', attempts = 0, applied_at = NULL, last_error = NULL WHERE log_id = ?", [want, r.log_id]);
        fixed++;
        console.log(`Node ${n}: log ${r.log_id} (row ${r.row_key}) target ${r.target_node} -> ${want}, re-queued`);
      }
    }
    console.log(`\nChecked ${seen} log rows, repaired ${fixed}.`);
    if (process.argv.includes('--replay')) {
      const url = process.env.APP_URL || 'http://localhost:3000';
      const res = await fetch(`${url}/api/recover-all`, { method: 'POST' });
      console.log('Recover all:', JSON.stringify(await res.json()));
    } else if (fixed) console.log('Now press "Recover All and Replay" in the web app (or re-run with --replay).');
  } catch (e) { console.error('Repair failed:', e.message); process.exitCode = 1; } finally { for (const n of NODE_IDS) await pools[n].end(); }
})();
