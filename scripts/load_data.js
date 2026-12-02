#!/usr/bin/env node
// Loads the distributed database.
//
//   node scripts/load_data.js --csv path/to/services-2025.csv [--limit 200000] [--reset]
//       Reads the raw Dutch railway CSV and writes ALL rows to Node 1 and each row's
//       fragment (even key -> Node 2, odd key -> Node 3) to the owning node.
//
//   node scripts/load_data.js --from-central [--reset]
//       Node 1 already holds the full stop_event table (e.g. loaded with full_table.sql);
//       copy each row to its owning fragment node.
//
// --limit 0 loads the whole file. --reset empties stop_event and replication_log on all nodes first.
const fs = require('fs');
const { parse } = require('csv-parse');
const { pools } = require('../app/config/nodes');
const { ownerNode } = require('../app/db/fragmentation');

const args = process.argv.slice(2);
const flag = (n) => args.includes(`--${n}`);
const opt = (n, d) => { const i = args.indexOf(`--${n}`); return i >= 0 ? args[i + 1] : d; };
const BATCH = 2000;
const COLS = '(stop_event_key, date_key, station_key, arrival_delay_min, arrival_cancelled, version)';

// Raw CSV column names (Dutch railway services dataset). Edit if your MCO1 export differs.
const MAP = { date: 'Service:Date', station: 'Stop:Station code', delay: 'Stop:Arrival delay', cancelled: 'Stop:Arrival cancelled' };

const toInt = (v) => { if (v === undefined || v === null || v === '') return null; const n = Math.round(Number(v)); return Number.isNaN(n) ? null : n; };
const toBool = (v) => { if (v === undefined || v === null || v === '') return null; return /^(true|1|yes)$/i.test(String(v).trim()) ? 1 : 0; };

async function insert(node, rows) {
  if (!rows.length) return;
  await pools[node].query(`INSERT IGNORE INTO stop_event ${COLS} VALUES ?`, [rows]);
}

async function flush(buffers, counts) {
  for (const n of [1, 2, 3]) { await insert(n, buffers[n]); counts[n] += buffers[n].length; buffers[n] = []; }
}

async function fromCsv(file, limit) {
  const stations = new Map();
  const buffers = { 1: [], 2: [], 3: [] };
  const counts = { 1: 0, 2: 0, 3: 0 };
  let key = 0;
  const parser = fs.createReadStream(file).pipe(parse({ columns: true, bom: true, skip_empty_lines: true, relax_column_count: true, trim: true }));
  for await (const rec of parser) {
    key++;
    let row;
    if (rec.stop_event_key !== undefined) {            // already in stop_event shape
      row = [Number(rec.stop_event_key), toInt(rec.date_key), toInt(rec.station_key), toInt(rec.arrival_delay_min), toBool(rec.arrival_cancelled), 1];
    } else {
      const code = rec[MAP.station];
      if (!stations.has(code)) stations.set(code, stations.size + 1);
      const date = String(rec[MAP.date] || '').replace(/-/g, '').slice(0, 8);
      row = [key, toInt(date), stations.get(code), toInt(rec[MAP.delay]), toBool(rec[MAP.cancelled]), 1];
    }
    if (row[1] === null || row[2] === null) { key--; continue; }
    buffers[1].push(row); buffers[ownerNode(row[0])].push(row);
    if (buffers[1].length >= BATCH) { await flush(buffers, counts); process.stdout.write(`\r  ${counts[1]} rows`); }
    if (limit && counts[1] + buffers[1].length >= limit) break;
  }
  await flush(buffers, counts);
  return counts;
}

async function fromCentral() {
  const counts = { 1: 0, 2: 0, 3: 0 };
  let last = -1;
  for (;;) {
    const [rows] = await pools[1].query(
      'SELECT stop_event_key, date_key, station_key, arrival_delay_min, arrival_cancelled, version FROM stop_event WHERE stop_event_key > ? ORDER BY stop_event_key LIMIT ?', [last, BATCH * 2]);
    if (!rows.length) break;
    const buf = { 2: [], 3: [] };
    for (const r of rows) buf[ownerNode(r.stop_event_key)].push([r.stop_event_key, r.date_key, r.station_key, r.arrival_delay_min, r.arrival_cancelled, r.version]);
    await insert(2, buf[2]); await insert(3, buf[3]);
    counts[1] += rows.length; counts[2] += buf[2].length; counts[3] += buf[3].length;
    last = rows[rows.length - 1].stop_event_key;
    process.stdout.write(`\r  ${counts[1]} rows`);
  }
  return counts;
}

(async () => {
  try {
    if (flag('reset')) {
      for (const n of [1, 2, 3]) { await pools[n].query('TRUNCATE TABLE stop_event'); await pools[n].query('TRUNCATE TABLE replication_log'); }
      console.log('Tables emptied on all nodes.');
    }
    let counts;
    if (flag('from-central')) counts = await fromCentral();
    else if (opt('csv')) counts = await fromCsv(opt('csv'), Number(opt('limit', 200000)));
    else { console.error('Usage: load_data.js --csv <file> [--limit N] [--reset]  |  --from-central [--reset]'); process.exit(1); }
    console.log(`\nLoaded. Node 1: ${counts[1]} rows (central, all)  Node 2: ${counts[2]} rows (even keys)  Node 3: ${counts[3]} rows (odd keys)`);
  } catch (e) { console.error('\nLoad failed:', e.message); process.exitCode = 1; } finally { for (const n of [1, 2, 3]) await pools[n].end(); }
})();
