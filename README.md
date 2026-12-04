# STADVDB-MCO2
Distributed database web application for the 2025 Dutch Railway dataset

The web app runs a 3-node MySQL setup with horizontal fragmentation, replication, concurrency control, and failure/recovery simulation. Users can view and search stop events, insert, update, and delete a stop event from a chosen origin node, change the isolation level, crash and recover each node (or all of them), replay the replication log, run the experiment scenarios, and run a consistency check across the three nodes.

## Architecture

| Node | Role | Rows stored |
|------|------|-------------|
| Node 1 | Central | All rows |
| Node 2 | Fragment | Even `stop_event_key` |
| Node 3 | Fragment | Odd `stop_event_key` |

- Every row has two replicas: Node 1 and its owning fragment node.
- Writes that can't reach an unreachable replica are stored in a `replication_log` table (transactional outbox) and replayed automatically once the node is back.
- The isolation level can be changed at runtime from the web app.
- Node failures are simulated in the app (the MySQL containers keep running so you can still inspect their state).



##### Deployed Link (ngrok)
https://student-crown-unwoven.ngrok-free.dev/ 
> **Note:** The link only works while the ngrok tunnel is running, therefore if the tunnel is shut down, the link will not work.


#### Prerequisites
1. [Docker](https://docs.docker.com/get-docker/) and Docker Compose
2. [Node.js](https://nodejs.org/) 18 or newer
3. Add the `services-2025.csv` file in the main project folder. 

#### How to run
```bash
docker compose up -d --build
npm install
npm run load -- --csv ./services-2025.csv --limit 20000
npm run verify
```

Check that everything is running:
```bash
docker compose ps 
docker compose logs app
```
Then open the web app at http://localhost:3000

**Notes** 
- `npm run verify` needs the app to be running. It prints the consistency report and exits with an error if the nodes don't match.
- If a container name conflict error appears, remove the old containers and try again:
  ```bash
  docker compose down
  # or: docker rm -f node1 node2 node3 mco2-app
  ```
- To also wipe the database volumes (needed if `schema.sql` changed, since it only runs on first startup), use `docker compose down -v`.

#### How to run test script 
1. Run the app normally (follow above steps)
2. Run:
```bash
npm run test:concurrency
npm run test:failure
npm run test:cases 
```

Each script runs once per isolation level (READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, SERIALIZABLE) and writes (Markdown + JSON) to `docs/results/`. The tests use temporary rows and leave the loaded dataset untouched.


#### Troubleshooting 
If the nodes stay inconsistent after "Recover All and Replay", or the schema is out of date:
1. Make sure the app is running
2. Run: 
```bash
npm run migrate    # migrate schema 
npm run repair:log # repair replication log 
npm run verify 
```


## Project structure

```
STADVDB-MCO2/
├── app/
│   ├── config/
│   │   └── nodes.js
│   ├── db/
│   │   ├── consistency.js
│   │   ├── fragmentation.js
│   │   └── transaction.js
│   ├── failure/
│   │   └── simulator.js
│   ├── public/
│   │   ├── assets/
│   │   │   └── train.gif
│   │   ├── app.js
│   │   ├── index.html
│   │   └── styles.css
│   ├── replication/
│   │   ├── replay.js                 
│   │   └── replicator.js
│   ├── routes/
│   │   └── api.js                   
│   ├── scenarios.js
│   └── server.js
├── deploy/
│   └── docker-compose.node.yaml
├── docs/
│   └── results/
├── scripts/
│   ├── load_data.js
│   ├── migrate_schema.js
│   ├── repair_replication_log.js
│   ├── test_cases.js
│   ├── test_concurrency.js
│   ├── test_failure_recovery.js
│   └── verify_consistency.js
├── .env.example
├── Dockerfile
├── docker-compose.yaml                
├── package.json
└── schema.sql                         
```
