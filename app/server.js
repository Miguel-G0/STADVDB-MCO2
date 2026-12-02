const path = require('path');
const express = require('express');
const { LOCAL_NODE, getIsolation } = require('./config/nodes');
const { startReplayWorker } = require('./replication/replay');

const app = express();
app.use(express.json());
app.use('/api', require('./routes/api'));
app.use(express.static(path.join(__dirname, 'public')));

const port = Number(process.env.PORT) || 3000;
app.listen(port, () => {
  console.log(`MCO2 web app running as Node ${LOCAL_NODE} on http://localhost:${port} (isolation: ${getIsolation()})`);
  startReplayWorker(Number(process.env.REPLAY_INTERVAL_MS) || 5000);
});
