"""
Load step: push the transformed CSVs into Postgres.

Uses ON CONFLICT upserts so the pipeline is idempotent - re-running it
for the same day (e.g. after a retry) overwrites that day's rows instead
of duplicating them. Idempotency is a big deal in real pipelines: Airflow
retries failed tasks automatically, so a load step MUST be safe to run
twice.
"""
import os
from datetime import date
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()

PROCESSED_DIR = Path(__file__).resolve().parent.parent / "data" / "processed"
SCHEMA_PATH = Path(__file__).resolve().parent / "db" / "schema.sql"


def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "retail"),
        user=os.getenv("POSTGRES_USER", "retail_user"),
        password=os.getenv("POSTGRES_PASSWORD", "retail_pass"),
    )


def ensure_schema(conn):
    with conn.cursor() as cur:
        cur.execute(SCHEMA_PATH.read_text())
    conn.commit()


def upsert_dim_products(conn, df: pd.DataFrame):
    rows = list(df.itertuples(index=False, name=None))
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO dim_products (product_id, title, category, catalog_price)
            VALUES %s
            ON CONFLICT (product_id) DO UPDATE SET
                title = EXCLUDED.title,
                category = EXCLUDED.category,
                catalog_price = EXCLUDED.catalog_price
            """,
            rows,
        )
    conn.commit()


def upsert_fact_orders(conn, df: pd.DataFrame):
    rows = list(df.itertuples(index=False, name=None))
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO fact_orders (
                order_id, customer_name, customer_country, product_id,
                category, unit_price, quantity, line_total, order_ts
            )
            VALUES %s
            ON CONFLICT (order_id) DO NOTHING
            """,
            rows,
        )
    conn.commit()


def upsert_agg_daily_sales(conn, df: pd.DataFrame):
    rows = list(df.itertuples(index=False, name=None))
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO agg_daily_sales (run_date, category, total_revenue, total_units, order_count)
            VALUES %s
            ON CONFLICT (run_date, category) DO UPDATE SET
                total_revenue = EXCLUDED.total_revenue,
                total_units = EXCLUDED.total_units,
                order_count = EXCLUDED.order_count
            """,
            rows,
        )
    conn.commit()


def main():
    run_date = date.today().isoformat()
    in_dir = PROCESSED_DIR / run_date

    dim_products = pd.read_csv(in_dir / "dim_products.csv")
    fact_orders = pd.read_csv(in_dir / "fact_orders.csv")
    agg_daily_sales = pd.read_csv(in_dir / "agg_daily_sales.csv")

    conn = get_connection()
    try:
        ensure_schema(conn)
        upsert_dim_products(conn, dim_products)
        upsert_fact_orders(conn, fact_orders)
        upsert_agg_daily_sales(conn, agg_daily_sales)
    finally:
        conn.close()

    print(f"Loaded {len(fact_orders)} order lines into Postgres for {run_date}")


if __name__ == "__main__":
    main()
