"""
db_helper.py — SQLite-based order state persistence for the e-commerce pipeline.
Acts as the lightweight "database" layer — stores all order state transitions.
"""

import sqlite3
import logging
import os
import json
from datetime import datetime
from typing import Optional, List, Dict

logger = logging.getLogger(__name__)

DB_PATH = "/opt/airflow/data/orders.db"


def _get_conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    return sqlite3.connect(DB_PATH)


def init_db():
    """
    Creates the orders table if it doesn't already exist.
    Called once at pipeline startup.
    """
    conn = _get_conn()
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            order_id        TEXT PRIMARY KEY,
            customer_id     TEXT,
            customer_email  TEXT,
            product_id      TEXT,
            product_name    TEXT,
            quantity        INTEGER,
            unit_price      REAL,
            total_amount    REAL,
            payment_method  TEXT,
            shipping_address TEXT,
            order_timestamp TEXT,
            status          TEXT,
            fraud_score     REAL DEFAULT 0.0,
            fraud_flagged   INTEGER DEFAULT 0,
            validation_error TEXT,
            shipment_id     TEXT,
            fulfilled_at    TEXT,
            shipped_at      TEXT,
            cancelled_at    TEXT,
            cancel_reason   TEXT,
            batch_id        TEXT,
            created_at      TEXT,
            updated_at      TEXT
        )
    """)
    conn.commit()
    conn.close()
    logger.info(f"Database initialized at {DB_PATH}")


def upsert_order(order: Dict, batch_id: str = ""):
    """
    Inserts or updates a single order record.
    """
    now = datetime.utcnow().isoformat() + "Z"
    conn = _get_conn()
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO orders (
            order_id, customer_id, customer_email, product_id, product_name,
            quantity, unit_price, total_amount, payment_method, shipping_address,
            order_timestamp, status, fraud_score, fraud_flagged, validation_error,
            shipment_id, fulfilled_at, shipped_at, cancelled_at, cancel_reason,
            batch_id, created_at, updated_at
        ) VALUES (
            :order_id, :customer_id, :customer_email, :product_id, :product_name,
            :quantity, :unit_price, :total_amount, :payment_method, :shipping_address,
            :order_timestamp, :status, :fraud_score, :fraud_flagged, :validation_error,
            :shipment_id, :fulfilled_at, :shipped_at, :cancelled_at, :cancel_reason,
            :batch_id, :created_at, :updated_at
        )
        ON CONFLICT(order_id) DO UPDATE SET
            status          = excluded.status,
            fraud_score     = excluded.fraud_score,
            fraud_flagged   = excluded.fraud_flagged,
            shipment_id     = excluded.shipment_id,
            fulfilled_at    = excluded.fulfilled_at,
            shipped_at      = excluded.shipped_at,
            cancelled_at    = excluded.cancelled_at,
            cancel_reason   = excluded.cancel_reason,
            updated_at      = excluded.updated_at
    """, {
        "order_id":         str(order.get("order_id", "")),
        "customer_id":      str(order.get("customer_id", "")),
        "customer_email":   str(order.get("customer_email", "")),
        "product_id":       str(order.get("product_id", "")),
        "product_name":     str(order.get("product_name", "")),
        "quantity":         int(order.get("quantity", 0)),
        "unit_price":       float(order.get("unit_price", 0.0)),
        "total_amount":     float(order.get("total_amount", 0.0)),
        "payment_method":   str(order.get("payment_method", "")),
        "shipping_address": str(order.get("shipping_address", "")),
        "order_timestamp":  str(order.get("order_timestamp", "")),
        "status":           str(order.get("status", "")),
        "fraud_score":      float(order.get("fraud_score", 0.0)),
        "fraud_flagged":    int(bool(order.get("fraud_flagged", False))),
        "validation_error": str(order.get("validation_error", "")),
        "shipment_id":      str(order.get("shipment_id", "")),
        "fulfilled_at":     str(order.get("fulfilled_at", "")),
        "shipped_at":       str(order.get("shipped_at", "")),
        "cancelled_at":     str(order.get("cancelled_at", "")),
        "cancel_reason":    str(order.get("cancel_reason", "")),
        "batch_id":         batch_id,
        "created_at":       now,
        "updated_at":       now,
    })
    conn.commit()
    conn.close()


def bulk_upsert(orders_df, batch_id: str = ""):
    """
    Upserts all rows from a DataFrame into the orders table.
    """
    if orders_df is None or orders_df.empty:
        return
    for _, row in orders_df.iterrows():
        upsert_order(row.to_dict(), batch_id=batch_id)
    logger.info(f"Upserted {len(orders_df)} orders for batch {batch_id}")


def get_all_orders() -> List[Dict]:
    """
    Returns all orders as a list of dicts.
    """
    conn = _get_conn()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM orders ORDER BY updated_at DESC")
    rows = [dict(r) for r in cursor.fetchall()]
    conn.close()
    return rows


def get_order_stats() -> Dict:
    """
    Returns aggregate stats for the daily summary.
    """
    conn = _get_conn()
    cursor = conn.cursor()
    cursor.execute("""
        SELECT
            COUNT(*) as total_orders,
            SUM(total_amount) as total_revenue,
            SUM(CASE WHEN status = 'shipped' THEN 1 ELSE 0 END) as shipped,
            SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) as cancelled,
            SUM(CASE WHEN status = 'fraud_flagged' THEN 1 ELSE 0 END) as fraud_flagged,
            SUM(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END) as rejected,
            SUM(CASE WHEN fraud_flagged = 1 THEN 1 ELSE 0 END) as total_fraud,
            AVG(total_amount) as avg_order_value
        FROM orders
    """)
    row = cursor.fetchone()
    conn.close()
    return {
        "total_orders": row[0] or 0,
        "total_revenue": round(row[1] or 0.0, 2),
        "shipped": row[2] or 0,
        "cancelled": row[3] or 0,
        "fraud_flagged": row[4] or 0,
        "rejected": row[5] or 0,
        "total_fraud": row[6] or 0,
        "avg_order_value": round(row[7] or 0.0, 2),
    }
