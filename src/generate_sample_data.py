"""Generate small CSV, JSON, and Parquet files for the demo pipeline."""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

CUSTOMERS = [
    {"customer_id": "C001", "customer_name": "Asha Rao", "email": "asha@example.com", "country": "IN"},
    {"customer_id": "C002", "customer_name": "Ben Carter", "email": "ben@example.com", "country": "US"},
    {"customer_id": "C003", "customer_name": "Maya Chen", "email": "maya@example.com", "country": "SG"},
]
PRODUCTS = [
    {"product_id": "P001", "product_name": "Notebook", "category": "Stationery", "unit_cost": 3.50},
    {"product_id": "P002", "product_name": "Water Bottle", "category": "Lifestyle", "unit_cost": 12.00},
    {"product_id": "P003", "product_name": "Desk Lamp", "category": "Home", "unit_cost": 28.00},
]
ORDERS = [
    {"order_id": "O1001", "customer_id": "C001", "product_id": "P001", "quantity": 3, "unit_price": 5.0, "order_ts": "2026-01-01T10:00:00Z"},
    {"order_id": "O1002", "customer_id": "C002", "product_id": "P002", "quantity": 1, "unit_price": 18.0, "order_ts": "2026-01-01T11:30:00Z"},
    {"order_id": "O1003", "customer_id": "C001", "product_id": "P003", "quantity": 2, "unit_price": 35.0, "order_ts": "2026-01-02T09:15:00Z"},
    {"order_id": "O1004", "customer_id": "C003", "product_id": "P001", "quantity": 5, "unit_price": 5.0, "order_ts": "2026-01-02T14:45:00Z"},
]

def write_inputs(output_dir: str | Path) -> None:
    path = Path(output_dir)
    path.mkdir(parents=True, exist_ok=True)
    with (path / "customers.json").open("w", encoding="utf-8") as file:
        json.dump(CUSTOMERS, file, indent=2)
    with (path / "products.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=PRODUCTS[0].keys())
        writer.writeheader()
        writer.writerows(PRODUCTS)
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise RuntimeError("Use PySpark on a Databricks cluster to create orders.parquet") from exc
    spark = SparkSession.builder.master("local[2]").appName("generate-demo-data").getOrCreate()
    try:
        spark.createDataFrame(ORDERS).write.mode("overwrite").parquet(str(path / "orders.parquet"))
    finally:
        spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", default="data/raw")
    write_inputs(parser.parse_args().output_dir)
