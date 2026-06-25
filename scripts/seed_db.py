"""
seed_db.py — Initializes the SQLite order database with sample historical data.

Run once before starting Airflow to pre-populate the database so the
dashboard has something to display immediately.

Usage:
    python scripts/seed_db.py
    python scripts/seed_db.py --count 100
"""

import argparse
import os
import random
import sys
import uuid
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dags"))

from utils.db_helper import init_db, upsert_order

PRODUCTS = [
    ("P001", "iPhone 15 Pro", 134_999.0),
    ("P002", "Samsung Galaxy S24", 79_999.0),
    ("P003", "Sony WH-1000XM5 Headphones", 24_990.0),
    ("P004", "Apple AirPods Pro", 24_900.0),
    ("P005", "Nike Air Max Shoes", 8_995.0),
    ("P006", "Levi's 501 Jeans", 3_499.0),
    ("P007", "HP Laptop 15s", 54_990.0),
    ("P008", "Kindle Paperwhite", 13_999.0),
    ("P009", "Instant Pot Duo", 9_995.0),
    ("P010", "Canon EOS R50 Camera", 64_999.0),
]

STATUSES = ["shipped", "shipped", "shipped", "cancelled", "fraud_flagged", "rejected"]
PAYMENT_METHODS = ["credit_card", "debit_card", "upi", "net_banking", "wallet", "cod"]


def seed(count: int):
    # Override DB path for local execution (outside Docker)
    import utils.db_helper as dbh
    local_db = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "data", "orders.db"
    )
    os.makedirs(os.path.dirname(local_db), exist_ok=True)
    dbh.DB_PATH = local_db

    init_db()
    print(f"🌱 Seeding {count} historical orders into {local_db} ...")

    for i in range(count):
        product_id, product_name, base_price = random.choice(PRODUCTS)
        qty = random.randint(1, 5)
        unit_price = round(base_price * random.uniform(0.9, 1.1), 2)
        total = round(unit_price * qty, 2)
        status = random.choice(STATUSES)
        fraud_score = round(random.uniform(0, 0.3), 3) if status not in ["fraud_flagged"] else round(random.uniform(0.5, 1.0), 3)
        dt = datetime.utcnow() - timedelta(hours=random.randint(0, 72))

        order = {
            "order_id":        f"SEED-{uuid.uuid4().hex[:8].upper()}",
            "customer_id":     f"CUST-{random.randint(1000, 9999)}",
            "customer_email":  f"user{random.randint(100, 9999)}@example.com",
            "product_id":      product_id,
            "product_name":    product_name,
            "quantity":        qty,
            "unit_price":      unit_price,
            "total_amount":    total,
            "payment_method":  random.choice(PAYMENT_METHODS),
            "shipping_address":f"{random.randint(1,999)} Main St, City, India",
            "order_timestamp": dt.isoformat(),
            "status":          status,
            "fraud_score":     fraud_score,
            "fraud_flagged":   status == "fraud_flagged",
            "validation_error":"",
            "shipment_id":     f"SHP-{uuid.uuid4().hex[:8].upper()}" if status == "shipped" else "",
            "fulfilled_at":    dt.isoformat() if status == "shipped" else "",
            "shipped_at":      (dt + timedelta(minutes=30)).isoformat() if status == "shipped" else "",
            "cancelled_at":    dt.isoformat() if status == "cancelled" else "",
            "cancel_reason":   "Failed order checks" if status == "cancelled" else "",
        }
        upsert_order(order, batch_id=f"seed_batch_{i // 20}")

    print(f"✅ Seeded {count} orders successfully.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Seed the order database with historical data.")
    parser.add_argument("--count", type=int, default=50, help="Number of seed orders")
    args = parser.parse_args()
    seed(args.count)
