"""
generate_orders.py — Sample order CSV generator for the Airflow POC.

Usage:
    python scripts/generate_orders.py                   # 20 random orders
    python scripts/generate_orders.py --count 50        # 50 orders
    python scripts/generate_orders.py --inject-bad      # Mix in invalid rows
    python scripts/generate_orders.py --inject-fraud    # Mix in suspicious orders

Drops the CSV into data/incoming/ for the FileSensor to pick up.
"""

import argparse
import csv
import os
import random
import sys
import uuid
from datetime import datetime, timedelta
from pathlib import Path

try:
    from faker import Faker
except ImportError:
    print("❌ Please install faker: pip install faker")
    sys.exit(1)

fake = Faker("en_IN")   # Indian locale for realistic data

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
    ("P011", "Yoga Mat Premium", 1_299.0),
    ("P012", "Gaming Chair DXRacer", 22_000.0),
    ("P013", "USB-C Hub 7-in-1", 2_499.0),
    ("P014", "Coffee Maker Philips", 6_499.0),
    ("P015", "Running Shoes Adidas", 7_499.0),
]

PAYMENT_METHODS = ["credit_card", "debit_card", "upi", "net_banking", "wallet", "cod"]

INCOMING_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "incoming"
)


def generate_order(inject_bad: bool = False, inject_fraud: bool = False) -> dict:
    product_id, product_name, base_price = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    unit_price = round(base_price * random.uniform(0.90, 1.10), 2)
    total_amount = round(unit_price * quantity, 2)

    order = {
        "order_id":        f"ORD-{uuid.uuid4().hex[:8].upper()}",
        "customer_id":     f"CUST-{random.randint(1000, 9999)}",
        "customer_email":  fake.email(),
        "product_id":      product_id,
        "product_name":    product_name,
        "quantity":        quantity,
        "unit_price":      unit_price,
        "total_amount":    total_amount,
        "order_timestamp": (datetime.utcnow() - timedelta(minutes=random.randint(0, 60))).isoformat(),
        "shipping_address": fake.address().replace("\n", ", "),
        "payment_method":  random.choice(PAYMENT_METHODS),
    }

    # ── Inject bad data (validation failures) ──────────────────────────────
    if inject_bad and random.random() < 0.25:
        flaw = random.choice(["bad_email", "neg_qty", "zero_price", "bad_payment", "no_address"])
        if flaw == "bad_email":
            order["customer_email"] = "not-an-email"
        elif flaw == "neg_qty":
            order["quantity"] = -random.randint(1, 10)
        elif flaw == "zero_price":
            order["unit_price"] = 0
            order["total_amount"] = 0
        elif flaw == "bad_payment":
            order["payment_method"] = "crypto_lol"
        elif flaw == "no_address":
            order["shipping_address"] = ""

    # ── Inject fraud signals ────────────────────────────────────────────────
    if inject_fraud and random.random() < 0.20:
        fraud_type = random.choice(["high_value", "bulk", "tempmail"])
        if fraud_type == "high_value":
            order["total_amount"] = round(random.uniform(75_000, 150_000), 2)
            order["unit_price"]   = order["total_amount"] / order["quantity"]
        elif fraud_type == "bulk":
            order["quantity"] = random.randint(25, 50)
            order["total_amount"] = round(order["unit_price"] * order["quantity"], 2)
        elif fraud_type == "tempmail":
            order["customer_email"] = f"user{random.randint(100,999)}@mailinator.com"

    return order


def generate_batch(count: int, inject_bad: bool, inject_fraud: bool) -> str:
    os.makedirs(INCOMING_DIR, exist_ok=True)
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"orders_{timestamp}.csv"
    filepath = os.path.join(INCOMING_DIR, filename)

    fieldnames = [
        "order_id", "customer_id", "customer_email",
        "product_id", "product_name", "quantity",
        "unit_price", "total_amount", "order_timestamp",
        "shipping_address", "payment_method",
    ]

    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for _ in range(count):
            writer.writerow(generate_order(inject_bad=inject_bad, inject_fraud=inject_fraud))

    print(f"[OK] Generated {count} orders -> {filepath}")
    return filepath


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate sample order CSVs for the Airflow POC.")
    parser.add_argument("--count",        type=int,  default=20,    help="Number of orders to generate")
    parser.add_argument("--inject-bad",   action="store_true",       help="Mix in invalid/bad rows")
    parser.add_argument("--inject-fraud", action="store_true",       help="Mix in high-risk/fraud orders")
    args = parser.parse_args()

    generate_batch(
        count=args.count,
        inject_bad=args.inject_bad,
        inject_fraud=args.inject_fraud,
    )
