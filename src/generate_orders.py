"""
Ingestion step 2: simulate a day's worth of e-commerce orders.

In a real company this step wouldn't exist - you'd pull orders straight
from the production orders database or an event stream (Kafka). Since we
don't have a live retail business, we generate realistic fake orders that
reference real products from the catalog we fetched in fetch_products.py.
This is a common technique for building/testing pipelines before the real
source system is available.
"""
import json
import random
from datetime import date, datetime, timezone
from pathlib import Path

from faker import Faker

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
ORDERS_PER_DAY = 200

fake = Faker()


def load_products(run_date: str) -> list[dict]:
    products_path = RAW_DIR / run_date / "products.json"
    if not products_path.exists():
        raise FileNotFoundError(
            f"{products_path} not found - run fetch_products.py first"
        )
    return json.loads(products_path.read_text())


def generate_orders(products: list[dict], run_date: str) -> list[dict]:
    orders = []
    for i in range(ORDERS_PER_DAY):
        product = random.choice(products)
        quantity = random.randint(1, 5)
        orders.append(
            {
                "order_id": f"{run_date}-{i:05d}",
                "customer_name": fake.name(),
                "customer_country": fake.country(),
                "product_id": product["id"],
                "unit_price": product["price"],
                "quantity": quantity,
                "order_ts": fake.date_time_between(
                    start_date=date.fromisoformat(run_date),
                    end_date=datetime.now(timezone.utc),
                ).isoformat(),
            }
        )
    return orders


def save_raw(orders: list[dict], run_date: str) -> Path:
    out_dir = RAW_DIR / run_date
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "orders.json"
    out_path.write_text(json.dumps(orders, indent=2))
    return out_path


def main():
    run_date = date.today().isoformat()
    products = load_products(run_date)
    orders = generate_orders(products, run_date)
    out_path = save_raw(orders, run_date)
    print(f"Generated {len(orders)} orders -> {out_path}")


if __name__ == "__main__":
    main()
