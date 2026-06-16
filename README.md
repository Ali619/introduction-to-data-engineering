# Data Engineering 60-Minute Teaching Demo

This project is a compact end-to-end demo for a class video about Data Engineering.
It covers:

- Streaming data with Kafka
- Fake person and invoice events with Faker
- Raw database ingestion with Postgres
- Data Lake storage with MinIO/S3 + Parquet
- Data Warehouse modeling with DuckDB
- Data transformation and analysis with pandas
- Orchestration with Airflow

## Architecture

```text
Fake Producer ──> Kafka topics ──> Consumer ──> Postgres raw_events
                                      │
                                      └──────> MinIO Data Lake bronze/*.parquet

Airflow DAG ──> warehouse_job.py ──> DuckDB Warehouse
                                  └─> MinIO Data Lake gold/*.parquet

pandas_analysis.py ──> reads DuckDB warehouse and prints KPIs
```

```text
┌──────────────────────────────┐
│        Python Producer        │
│ fake person + fake invoice    │
└───────────────┬──────────────┘
                │
                ▼
┌──────────────────────────────┐
│            Kafka              │
│ person.events / invoice.events│
└───────────────┬──────────────┘
                │
                ▼
┌──────────────────────────────┐
│        Python Consumer        │
└───────┬────────────────┬─────┘
        │                │
        ▼                ▼
┌──────────────┐   ┌──────────────────┐
│   Postgres   │   │ MinIO Data Lake   │
│ raw_events   │   │ bronze parquet    │
└──────┬───────┘   └────────┬─────────┘
       │                    │
       └──────────┬─────────┘
                  ▼
┌──────────────────────────────┐
│           Airflow             │
│ runs warehouse_job.py DAG     │
└───────────────┬──────────────┘
                ▼
┌──────────────────────────────┐
│      DuckDB Warehouse         │
│ analytics.duckdb              │
└───────────────┬──────────────┘
                ▼
┌──────────────────────────────┐
│      pandas Analysis          │
│ reports / aggregation         │
└──────────────────────────────┘
```

## Services

| Service       | URL                   | Credentials             |
| ------------- | --------------------- | ----------------------- |
| Airflow       | http://localhost:8080 | admin / admin           |
| Kafka UI      | http://localhost:8081 | none                    |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Postgres      | localhost:5432        | de_user / de_password   |

## Quick start

```bash
cp .env.example .env
docker compose up --build
```

Wait 1-2 minutes until all containers are ready. The producer and consumer start automatically.

Open Kafka UI and observe the two topics:

- `person.events`
- `invoice.events`

Open Airflow, enable the DAG named `data_engineering_demo_pipeline`, and trigger it manually.

Run the warehouse job manually if you do not want to use Airflow:

```bash
docker compose run --rm consumer python -m app.warehouse_job
```

Run the pandas example:

```bash
docker compose run --rm consumer python -m app.pandas_analysis
```

## Suggested 60-minute video flow

1. 0-5 min: What a Data Engineer does and project architecture
2. 5-15 min: Kafka producer and event schema
3. 15-25 min: Kafka consumer and raw ingestion into Postgres
4. 25-35 min: Data Lake with MinIO and Parquet files
5. 35-45 min: pandas transformation and DuckDB warehouse tables
6. 45-55 min: Airflow DAG and scheduled orchestration
7. 55-60 min: Recap, production notes, and next steps

## Teaching talking points

- Kafka is for streams/events, not final analytics storage.
- Postgres raw table keeps a replayable event log for auditing.
- MinIO simulates S3 for local Data Lake practice.
- DuckDB is used as a lightweight local warehouse for a class demo.
- pandas is great for teaching batch transformations, joins, groupby, and KPIs.
- Airflow orchestrates batch jobs; it does not replace Kafka streaming.

## Stop and clean up

```bash
docker compose down
```
