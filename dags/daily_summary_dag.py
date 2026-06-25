"""
daily_summary_dag.py — Daily Order Summary Pipeline

Triggered by: order_processing_pipeline (TriggerDagRunOperator)
Also runs: @daily (scheduled)

Demonstrates:
  ✅ Triggered execution via TriggerDagRunOperator
  ✅ Data aggregation from SQLite
  ✅ Report generation (CSV + JSON)
  ✅ Summary notification
"""

import os
import sys
import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

sys.path.insert(0, "/opt/airflow/dags")

from utils.db_helper import init_db, get_all_orders, get_order_stats
from utils.notifier import notify

logger = logging.getLogger(__name__)

REPORTS_DIR = "/opt/airflow/data/reports"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# ═══════════════════════════════════════════════════════════════════════════
# TASK FUNCTIONS
# ═══════════════════════════════════════════════════════════════════════════

def task_aggregate_orders(**context):
    """
    Pulls all orders from the DB and computes summary statistics.
    Pushes stats via XCom.
    """
    init_db()  # Ensure DB exists
    stats = get_order_stats()
    orders = get_all_orders()

    context["ti"].xcom_push(key="stats",  value=json.dumps(stats))
    context["ti"].xcom_push(key="count",  value=len(orders))

    logger.info(
        f"📊 Aggregated {len(orders)} total orders | "
        f"Shipped: {stats['shipped']} | "
        f"Cancelled: {stats['cancelled']} | "
        f"Fraud: {stats['total_fraud']} | "
        f"Revenue: ₹{stats['total_revenue']:,.2f}"
    )
    return stats


def task_generate_report(**context):
    """
    Writes CSV and JSON summary reports to data/reports/.
    """
    import pandas as pd

    ti = context["ti"]
    stats_json = ti.xcom_pull(task_ids="aggregate_orders", key="stats")
    stats = json.loads(stats_json) if stats_json else {}

    os.makedirs(REPORTS_DIR, exist_ok=True)
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")

    # ── JSON report (read by dashboard) ─────────────────────────────────────
    report = {
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "summary": stats,
        "status_breakdown": {
            "shipped":      stats.get("shipped", 0),
            "cancelled":    stats.get("cancelled", 0),
            "fraud_flagged":stats.get("fraud_flagged", 0),
            "rejected":     stats.get("rejected", 0),
        }
    }

    json_path = os.path.join(REPORTS_DIR, "latest_summary.json")
    with open(json_path, "w") as f:
        json.dump(report, f, indent=2)

    # ── Versioned JSON copy ──────────────────────────────────────────────────
    versioned_path = os.path.join(REPORTS_DIR, f"summary_{timestamp}.json")
    with open(versioned_path, "w") as f:
        json.dump(report, f, indent=2)

    # ── CSV report ───────────────────────────────────────────────────────────
    orders = get_all_orders()
    if orders:
        df = pd.DataFrame(orders)
        csv_path = os.path.join(REPORTS_DIR, f"orders_{timestamp}.csv")
        df.to_csv(csv_path, index=False)

        # Also write the latest orders CSV (for dashboard)
        latest_csv = os.path.join(REPORTS_DIR, "latest_orders.csv")
        df.to_csv(latest_csv, index=False)
        logger.info(f"📄 Orders CSV written: {csv_path}")

    logger.info(f"📋 Reports written → {json_path}, {versioned_path}")
    context["ti"].xcom_push(key="report_path", value=json_path)


def task_send_summary(**context):
    """
    Sends a summary notification with key metrics.
    """
    ti = context["ti"]
    stats_json = ti.xcom_pull(task_ids="aggregate_orders", key="stats")
    stats = json.loads(stats_json) if stats_json else {}

    summary_msg = (
        f"📊 Daily Order Summary\n"
        f"{'─'*40}\n"
        f"Total Orders  : {stats.get('total_orders', 0)}\n"
        f"Shipped       : {stats.get('shipped', 0)}\n"
        f"Cancelled     : {stats.get('cancelled', 0)}\n"
        f"Fraud Flagged : {stats.get('total_fraud', 0)}\n"
        f"Rejected      : {stats.get('rejected', 0)}\n"
        f"Total Revenue : ₹{stats.get('total_revenue', 0):,.2f}\n"
        f"Avg Order Val : ₹{stats.get('avg_order_value', 0):,.2f}\n"
        f"{'─'*40}"
    )

    notify(
        event="DAILY_SUMMARY",
        message=summary_msg,
        level="INFO",
        extra=stats,
    )
    logger.info(summary_msg)


# ═══════════════════════════════════════════════════════════════════════════
# DAG DEFINITION
# ═══════════════════════════════════════════════════════════════════════════

with DAG(
    dag_id="daily_order_summary",
    description="Aggregates all order data and generates daily summary reports",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "reporting", "poc"],
) as dag:

    aggregate_orders = PythonOperator(
        task_id="aggregate_orders",
        python_callable=task_aggregate_orders,
    )

    generate_report = PythonOperator(
        task_id="generate_report",
        python_callable=task_generate_report,
    )

    send_summary = PythonOperator(
        task_id="send_summary_notification",
        python_callable=task_send_summary,
    )

    aggregate_orders >> generate_report >> send_summary
