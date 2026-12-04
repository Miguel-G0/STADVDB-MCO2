# STADVDB-MCO2

##### Deployed Link (ngrok)
https://student-crown-unwoven.ngrok-free.dev/ 

#### Before you run 
1. Setup Docker and Docker Compose in your device 
2. Add the services-2025.csv file in the main project folder. 

#### How to run
```bash
docker compose up -d --build
npm install
npm run load -- --csv ./services-2025.csv --limit 20000
npm run verify
docker compose ps 
docker compose logs app
```
Note: If a conflict error appears, delete existing containers and try again. 

#### How to run test script 
1. Run the app normally (follow above steps)
2. Run:
```bash
npm run test:concurrency
npm run test:failure
npm run test:cases 
```

#### Troubleshooting 
1. Run the app 
2. Run: 
```bash
npm migrate    # migrate schema 
npm repair:log # repair replication log 
npm run verify 
```