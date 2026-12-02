// Horizontal fragmentation on the primary key (a key that is never updated):
//   even stop_event_key -> Node 2     odd stop_event_key -> Node 3
// Node 1 (central) holds every row, so each row has exactly two replicas: Node 1 and its owner.
function ownerNode(key) {
  return Number(key) % 2 === 0 ? 2 : 3;
}

// Replicas in the fixed lock-acquisition order (always central first -> no cross-node deadlocks).
function replicasOf(key) {
  return [1, ownerNode(key)];
}

function holdsRow(node, key) {
  return replicasOf(key).includes(Number(node));
}

// SQL predicate selecting the rows a node is supposed to hold.
function fragmentPredicate(node) {
  if (Number(node) === 2) return 'MOD(stop_event_key, 2) = 0';
  if (Number(node) === 3) return 'MOD(stop_event_key, 2) = 1';
  return '1 = 1';
}

module.exports = { ownerNode, replicasOf, holdsRow, fragmentPredicate };
