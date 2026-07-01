"""
Ingestion step 1: pull the product catalog from a real public API
(Fake Store API) and land it as a raw JSON file, partitioned by date.

This simulates pulling a "dimension" source (products don't change often)
from an upstream system - a common real-world pattern.
"""
import json
from datetime import date
from pathlib import Path

import requests

API_URL = "https://fakestoreapi.com/products"
RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"


def fetch_products() -> list[dict]:
    response = requests.get(API_URL, timeout=10)
    response.raise_for_status()
    return response.json()


def save_raw(products: list[dict], run_date: str) -> Path:
    out_dir = RAW_DIR / run_date
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "products.json"
    out_path.write_text(json.dumps(products, indent=2))
    return out_path


def main():
    run_date = date.today().isoformat()
    products = fetch_products()
    out_path = save_raw(products, run_date)
    print(f"Fetched {len(products)} products -> {out_path}")


if __name__ == "__main__":
    main()
