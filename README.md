# STADVDB-MCO2

#### How to run
```bash
docker compose up -d --build
npm install
npm run load -- --csv ./services-2025.csv --limit 20000
npm run verify
docker compose ps 
docker compose logs app
```
Note: Add the services-2025.csv file in the main project folder. 