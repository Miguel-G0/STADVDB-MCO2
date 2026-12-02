// Soft failure simulator. A "crashed" node refuses every new transaction and aborts
// in-flight ones at commit time, exactly as an unreachable server would from the app's view.
// The underlying MySQL container keeps running so the report can still inspect its state.
const down = new Set();
const events = [];

class NodeDownError extends Error {
  constructor(node) {
    super(`Node ${node} is down (simulated crash)`);
    this.code = 'NODE_DOWN';
    this.node = node;
    this.status = 503;
  }
}

const log = (type, node) => { events.push({ at: new Date().toISOString(), type, node }); if (events.length > 200) events.shift(); };

module.exports = {
  NodeDownError,
  crash(n) { down.add(Number(n)); log('crash', Number(n)); },
  recover(n) { down.delete(Number(n)); log('recover', Number(n)); },
  crashAll() { [1, 2, 3].forEach((n) => down.add(n)); log('crash-all', 0); },
  recoverAll() { down.clear(); log('recover-all', 0); },
  isDown(n) { return down.has(Number(n)); },
  assertUp(n) { if (down.has(Number(n))) throw new NodeDownError(Number(n)); },
  downNodes() { return [...down].sort(); },
  events() { return events.slice(-50); },
};
