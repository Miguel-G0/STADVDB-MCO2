// Node definitions, connection pools and the (runtime-changeable) isolation level 
require('dotenv').config();
const mysql = require('mysql2/promise');

const NODE_IDS = [1, 2, 3];
const ISOLATION_LEVELS = ['READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'];
const LOCAL_NODE = Number(process.env.NODE_ID || 1);

const state = { isolation: process.env.ISOLATION_LEVEL || 'READ COMMITTED' };
if (!ISOLATION_LEVELS.includes(state.isolation)) state.isolation = 'READ COMMITTED';

const pools = {};
for (const id of NODE_IDS) {
  pools[id] = mysql.createPool({
    host: process.env[`NODE${id}_HOST`] || '127.0.0.1',
    port: Number(process.env[`NODE${id}_PORT`]) || 3306 + id,
    user: process.env[`NODE${id}_USER`] || process.env.DB_USER || 'root',
    password: process.env[`NODE${id}_PASSWORD`] || process.env.DB_PASSWORD || 'rootpw',
    database: process.env[`NODE${id}_DB`] || process.env.DB_NAME || 'MCO2',
    connectionLimit: 30,
    connectTimeout: 4000,
    dateStrings: true,
    waitForConnections: true,
  });
}

function getIsolation() { return state.isolation; }
function setIsolation(level) {
  const l = String(level || '').toUpperCase();
  if (!ISOLATION_LEVELS.includes(l)) throw Object.assign(new Error(`Invalid isolation level: ${level}`), { status: 400 });
  state.isolation = l;
  return l;
}

module.exports = { NODE_IDS, ISOLATION_LEVELS, LOCAL_NODE, pools, getIsolation, setIsolation };
