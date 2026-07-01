# Retail Data Pipeline

An automated, daily ETL pipeline that ingests retail order data, models it
into a star schema, loads it into Postgres, and is fully orchestrated by
Apache Airflow.

## Why this project

Most portfolio projects stop at "I wrote a script that transforms a CSV."
This one demonstrates the part companies actually hire for: **automation**
— a pipeline that runs itself on a schedule, recovers from failures, and
alerts someone when it can't.

## Architecture

```
 Fake Store API                Faker (synthetic order generator)
        │                                  │
        ▼                                  ▼
   products.json                      orders.json
        └────────────────┬─────────────────┘
                          ▼
                data/raw/YYYY-MM-DD/          <- raw landing zone, never modified
                          │
                          ▼
                    transform.py
        (join, dedupe, data-quality checks)
                          │
                          ▼
        dim_products.csv / fact_orders.csv / agg_daily_sales.csv
                          │
                          ▼
                   load_postgres.py
              (idempotent upsert via ON CONFLICT)
                          │
                          ▼
                       Postgres
          dim_products | fact_orders | agg_daily_sales
```

All of the above is chained and scheduled by an **Airflow DAG**
(`dags/retail_pipeline_dag.py`) that runs daily, retries failed steps
automatically, and sends a Slack alert (or logs, if no webhook is set)
if a step ultimately fails.

## Tech stack

- **Python** (pandas, Faker, requests) — ingestion & transformation
- **PostgreSQL** — warehouse (star schema: fact + dimension tables)
- **Apache Airflow** — orchestration, scheduling, retries, alerting
- **Docker Compose** — reproducible local environment

## Data model

- `dim_products` — product catalog (id, title, category, price)
- `fact_orders` — one row per order line, joined to product info
- `agg_daily_sales` — daily revenue/units/order count per category

## Running it

### Option A: run each step locally (no Docker needed)

```bash
python -m venv venv
venv\Scripts\activate      # Windows
pip install -r requirements.txt

python src/fetch_products.py
python src/generate_orders.py
python src/transform.py
# load_postgres.py needs a running Postgres - see Option B for that
```

### Option B: full automated pipeline (Docker + Airflow)

```bash
cp .env.example .env
docker compose up -d --build
```

Then open the Airflow UI at http://localhost:8080 (user: `admin` / pass: `admin`),
unpause the `retail_pipeline` DAG, and trigger a run. It will also run
automatically every day going forward.

## Data quality & reliability

- `transform.py` fails loudly (raises `DataQualityError`) on duplicate
  order IDs, negative prices/quantities, or orders referencing unknown
  products — so bad data never silently reaches the warehouse.
- `load_postgres.py` uses `ON CONFLICT` upserts, making reruns for the
  same day safe (idempotent) — required since Airflow retries tasks
  automatically on failure.

## Possible extensions

- Swap Faker-generated orders for a real streaming source (Kafka) to
  demonstrate streaming ingestion
- Add `dbt` for the transformation layer instead of raw pandas
- Deploy Postgres to a managed cloud service (RDS / Cloud SQL) and
  Airflow to MWAA / Cloud Composer
