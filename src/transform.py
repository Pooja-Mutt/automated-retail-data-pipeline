"""
Transform step: turn raw landed JSON into clean, modeled tables.

Produces three outputs (as CSV, ready for loading into the warehouse):
  - dim_products.csv    : one row per product (dimension table)
  - fact_orders.csv      : one row per order line (fact table)
  - agg_daily_sales.csv  : revenue/units per category for the run date

Also runs basic data-quality checks and raises if anything looks wrong,
so a bad run fails loudly instead of silently loading garbage data.
"""
from datetime import date
from pathlib import Path

import pandas as pd

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
PROCESSED_DIR = Path(__file__).resolve().parent.parent / "data" / "processed"


class DataQualityError(Exception):
    pass


def load_raw(run_date: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    products = pd.read_json(RAW_DIR / run_date / "products.json")
    orders = pd.read_json(RAW_DIR / run_date / "orders.json")
    return products, orders


def build_dim_products(products: pd.DataFrame) -> pd.DataFrame:
    dim = products[["id", "title", "category", "price"]].rename(
        columns={"id": "product_id", "price": "catalog_price"}
    )
    return dim.drop_duplicates(subset="product_id")


def build_fact_orders(orders: pd.DataFrame, dim_products: pd.DataFrame) -> pd.DataFrame:
    fact = orders.merge(dim_products, on="product_id", how="left")
    fact["line_total"] = fact["unit_price"] * fact["quantity"]
    return fact[
        [
            "order_id",
            "customer_name",
            "customer_country",
            "product_id",
            "category",
            "unit_price",
            "quantity",
            "line_total",
            "order_ts",
        ]
    ]


def build_agg_daily_sales(fact_orders: pd.DataFrame, run_date: str) -> pd.DataFrame:
    agg = (
        fact_orders.groupby("category")
        .agg(
            total_revenue=("line_total", "sum"),
            total_units=("quantity", "sum"),
            order_count=("order_id", "nunique"),
        )
        .reset_index()
    )
    agg.insert(0, "run_date", run_date)
    return agg


def run_data_quality_checks(fact_orders: pd.DataFrame) -> None:
    if fact_orders["order_id"].duplicated().any():
        raise DataQualityError("Duplicate order_id values found in fact_orders")
    if (fact_orders["unit_price"] < 0).any() or (fact_orders["quantity"] <= 0).any():
        raise DataQualityError("Found non-positive price or quantity")
    if fact_orders["category"].isna().any():
        raise DataQualityError("Found orders referencing an unknown product_id")


def main():
    run_date = date.today().isoformat()
    products, orders = load_raw(run_date)

    dim_products = build_dim_products(products)
    fact_orders = build_fact_orders(orders, dim_products)
    run_data_quality_checks(fact_orders)
    agg_daily_sales = build_agg_daily_sales(fact_orders, run_date)

    out_dir = PROCESSED_DIR / run_date
    out_dir.mkdir(parents=True, exist_ok=True)
    dim_products.to_csv(out_dir / "dim_products.csv", index=False)
    fact_orders.to_csv(out_dir / "fact_orders.csv", index=False)
    agg_daily_sales.to_csv(out_dir / "agg_daily_sales.csv", index=False)

    print(f"Transformed {len(fact_orders)} order lines -> {out_dir}")
    print(agg_daily_sales.to_string(index=False))


if __name__ == "__main__":
    main()
