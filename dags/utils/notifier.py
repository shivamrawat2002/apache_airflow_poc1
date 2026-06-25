"""
notifier.py — Notification helper for the e-commerce pipeline.
Writes structured notifications to a log file and Airflow logs.
All notifications are persisted to data/reports/notifications.jsonl
"""

import json
import logging
import os
from datetime import datetime
from typing import Optional

logger = logging.getLogger(__name__)

NOTIFICATION_LOG = "/opt/airflow/data/reports/notifications.jsonl"


def notify(
    event: str,
    message: str,
    order_id: Optional[str] = None,
    customer_email: Optional[str] = None,
    level: str = "INFO",
    extra: Optional[dict] = None,
):
    """
    Sends a structured notification.

    Args:
        event: Event type (e.g. "ORDER_CONFIRMED", "ORDER_CANCELLED", "FRAUD_ALERT")
        message: Human-readable message
        order_id: Optional order ID for tracing
        customer_email: Optional customer email
        level: Log level — INFO, WARNING, ERROR
        extra: Any additional key-value pairs to include
    """
    payload = {
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "event": event,
        "level": level,
        "message": message,
        "order_id": order_id,
        "customer_email": customer_email,
        **(extra or {}),
    }

    # ── Log to Airflow task log ──────────────────────────────────────────────
    log_line = (
        f"[{level}] [{event}] "
        f"order={order_id or '-'} | "
        f"customer={customer_email or '-'} | "
        f"{message}"
    )
    if level == "ERROR":
        logger.error(log_line)
    elif level == "WARNING":
        logger.warning(log_line)
    else:
        logger.info(log_line)

    # ── Persist to notification log file ────────────────────────────────────
    try:
        os.makedirs(os.path.dirname(NOTIFICATION_LOG), exist_ok=True)
        with open(NOTIFICATION_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(payload) + "\n")
    except Exception as e:
        logger.warning(f"Could not write notification to log file: {e}")

    return payload


def notify_batch(event: str, orders_df, level: str = "INFO"):
    """
    Sends a batch notification for all orders in a DataFrame.
    """
    if orders_df is None or orders_df.empty:
        return
    for _, row in orders_df.iterrows():
        notify(
            event=event,
            message=f"Order {row.get('order_id', '?')} — {event.replace('_', ' ').title()}",
            order_id=str(row.get("order_id", "")),
            customer_email=str(row.get("customer_email", "")),
            level=level,
            extra={"total_amount": str(row.get("total_amount", "")), "status": str(row.get("status", ""))},
        )
