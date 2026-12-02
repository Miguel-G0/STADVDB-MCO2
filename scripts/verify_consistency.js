#!/usr/bin/env node
// Prints the consistency report (row counts + checksums per fragment) and exits non-zero on mismatch.
const url = process.env.APP_URL || 'http://localhost:3000';
(async () => {
  const res = await fetch(`${url}/api/consistency`);
  const r = await res.json();
  console.log(JSON.stringify(r, null, 2));
  console.log(r.consistent ? '\nCONSISTENT: Node 1 = Node 2 + Node 3, fragments identical, no overlap.' : '\nINCONSISTENT');
  process.exit(r.consistent ? 0 : 1);
})().catch((e) => { console.error(e.message); process.exit(2); });
