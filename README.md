# Dockerized Stock Data Pipeline with Airflow

## Overview
This project builds a Dockerized data pipeline that fetches stock market data daily using Alpha Vantage API and stores it in PostgreSQL via an Airflow DAG.

## Requirements
- Docker
- Docker Compose
- Alpha Vantage API Key (free: https://www.alphavantage.co/support/#api-key)

## Setup
1. Clone repo and set environment variable:
   ```bash
   export STOCK_API_KEY=your_api_key_here
   ```
2. Start services:
   ```bash
   docker-compose up --build
   ```
3. Access Airflow UI at [http://localhost:8080](http://localhost:8080)  
   Username: `admin`, Password: `admin`

4. Trigger DAG `stock_pipeline`.

## Database
Connect to PostgreSQL:
```bash
psql -h localhost -U airflow -d stockdb
```

Check table:
```sql
SELECT * FROM stock_data;
```
