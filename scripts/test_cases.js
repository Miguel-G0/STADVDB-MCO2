#!/usr/bin/env node
// Runs every experiment against the running web app, once per isolation level, and writes the
// evidence for the report to docs/results/ (JSON + Markdown tables).
//   node scripts/test_cases.js [--url http://localhost:3000] [--levels "READ COMMITTED,SERIALIZABLE"] [--clients 20] [--ops 200]
const fs = require('fs');
const path = require('path');

const args = process.argv.slice(2);
const opt = (n, d) => { const i = args.indexOf(`--${n}`); return i >= 0 ? args[i + 1] : d; };
const URL_ = opt('url', process.env.APP_URL || 'http://localhost:3000');
const LEVELS = opt('levels', 'READ UNCOMMITTED,READ COMMITTED,REPEATABLE READ,SERIALIZABLE').split(',').map((s) => s.trim());
const CLIENTS = Number(opt('clients', 20)); const OPS = Number(opt('ops', 200));

async function call(method, url, body) {
  const res = await fetch(URL_ + '/api' + url, { method, headers: { 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
  const data = await res.json();
  if (!res.ok) throw new Error(`${method} ${url}: ${data.error}`);
  return data;
}

const CASES = [
  ['concurrency-case1', ''], ['concurrency-case2', ''], ['concurrency-case3', ''],
  ['failure-case1', '?from=2'], ['failure-case1', '?from=3'], ['failure-case2', '?from=2'], ['failure-case2', '?from=3'],
  ['failure-case3', '?node=2'], ['failure-case3', '?node=3'], ['failure-case4', '?node=2'], ['failure-case4', '?node=3'],
  ['global-crash', ''],
];

(async () => {
  const all = [];
  for (const level of LEVELS) {
    await call('POST', '/recover-all');
    await call('POST', '/config', { isolation: level });
    console.log(`\n=== ${level} ===`);
    for (const [name, qs] of CASES) {
      const r = await call('POST', `/scenarios/${name}${qs}`);
      r.variant = qs.replace('?', '');
      all.push(r);
      const extra = r.anomalies ? `  anomalies: ${JSON.stringify(r.anomalies)}` : '';
      console.log(`${r.pass ? 'PASS' : 'FAIL'}  ${name}${qs}${extra}`);
    }
    const b = await call('POST', `/scenarios/benchmark?clients=${CLIENTS}&ops=${OPS}`);
    all.push(b);
    console.log(`${b.pass ? 'PASS' : 'FAIL'}  benchmark  ${b.metrics.throughputTps} tps, avg ${b.metrics.avgLatencyMs} ms, p95 ${b.metrics.p95LatencyMs} ms, deadlock retries ${b.metrics.deadlockRetries}`);
  }
  await call('POST', '/recover-all');

  const dir = path.join(__dirname, '..', 'docs', 'results');
  fs.mkdirSync(dir, { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  fs.writeFileSync(path.join(dir, `results-${stamp}.json`), JSON.stringify(all, null, 2));

  let md = `# Test results (${new Date().toISOString()})\n\n## Case outcomes\n\n| Isolation level | Scenario | Variant | Result |\n|---|---|---|---|\n`;
  for (const r of all.filter((x) => x.scenario !== 'benchmark')) md += `| ${r.isolation} | ${r.scenario} | ${r.variant || '-'} | ${r.pass ? 'Pass' : 'Fail'} |\n`;
  md += `\n## Concurrency anomalies (Case 2)\n\n| Isolation level | Dirty reads | Non-repeatable reads |\n|---|---|---|\n`;
  for (const r of all.filter((x) => x.scenario === 'concurrency-case2')) md += `| ${r.isolation} | ${r.anomalies.dirtyReads} | ${r.anomalies.nonRepeatableReads} |\n`;
  md += `\n## Throughput benchmark (${CLIENTS} clients, ${OPS} ops, 30% writes, 10 hot rows)\n\n| Isolation level | Throughput (tps) | Avg latency (ms) | p95 (ms) | Deadlock retries | Errors | Consistent |\n|---|---|---|---|---|---|---|\n`;
  for (const r of all.filter((x) => x.scenario === 'benchmark')) md += `| ${r.isolation} | ${r.metrics.throughputTps} | ${r.metrics.avgLatencyMs} | ${r.metrics.p95LatencyMs} | ${r.metrics.deadlockRetries} | ${r.metrics.errors} | ${r.consistency.consistent ? 'Yes' : 'No'} |\n`;
  fs.writeFileSync(path.join(dir, `results-${stamp}.md`), md);
  console.log(`\nSaved docs/results/results-${stamp}.{json,md}`);
  process.exit(all.every((r) => r.pass) ? 0 : 1);
})().catch((e) => { console.error('Test run failed:', e.message); process.exit(2); });
