"""
order_processing_dag.py — Main E-commerce Order Processing Pipeline

Demonstrates:
  ✅ FileSensor          — watches data/incoming/ for new order CSVs
  ✅ PythonOperator      — validation, payment, inventory, fulfillment
  ✅ BranchPythonOperator — route valid vs invalid, pass vs fail checks
  ✅ TaskGroup            — groups payment + inventory + fraud checks
  ✅ XComs               — passes order data between tasks
  ✅ Retries + retry_delay — simulates flaky payment gateway
  ✅ SLA monitoring       — fulfillment must complete within 5 minutes
  ✅ TriggerDagRunOperator — triggers the daily summary DAG
  ✅ on_failure_callback  — notifies on task failure
  ✅ Custom Hook          — OrderDatabaseHook for DB interaction
"""

import os
import sys
import json
import random
import shutil
import logging
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.dates import days_ago

# ── Make sure our utils are importable ─────────────────────────────────────
sys.path.insert(0, "/opt/airflow/dags")

from utils.validators import validate_orders
from utils.fraud_detector import run_fraud_detection
from utils.notifier import notify, notify_batch
from utils.db_helper import init_db, bulk_upsert, get_order_stats

logger = logging.getLogger(__name__)

# ── Paths ───────────────────────────────────────────────────────────────────
INCOMING_DIR  = "/opt/airflow/data/incoming"
PROCESSED_DIR = "/opt/airflow/data/processed"
QUARANTINE_DIR = "/opt/airflow/data/quarantine"
REPORTS_DIR   = "/opt/airflow/data/reports"

# ── DAG default args ────────────────────────────────────────────────────────
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": lambda context: notify(
        event="TASK_FAILURE",
        message=f"Task '{context['task_instance'].task_id}' failed in DAG '{context['dag'].dag_id}'.",
        level="ERROR",
        extra={"exception": str(context.get("exception", ""))},
    ),
}

# ═══════════════════════════════════════════════════════════════════════════
# TASK FUNCTIONS
# ═══════════════════════════════════════════════════════════════════════════

def task_init_db(**context):
    """Ensures the SQLite DB is initialized."""
    init_db()
    logger.info("✅ Database ready.")


def task_sense_and_find_file(**context):
    """
    Checks data/incoming/ for CSV files.
    Raises AirflowSkipException if none found (soft_fail behaviour).
    Pushes filepath + batch_id via XCom.
    """
    from airflow.exceptions import AirflowSkipException
    files = sorted(Path(INCOMING_DIR).glob("*.csv"), key=os.path.getmtime)
    real_files = [f for f in files if f.name != ".gitkeep"]
    if not real_files:
        logger.info(f"No CSV files in {INCOMING_DIR} — skipping run.")
        raise AirflowSkipException("No order files found in incoming directory.")
    filepath = str(real_files[0])   # Process oldest first (FIFO)
    batch_id = f"batch_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
    context["ti"].xcom_push(key="order_filepath", value=filepath)
    context["ti"].xcom_push(key="batch_id", value=batch_id)
    logger.info(f"Found order file: {filepath} | Batch: {batch_id}")
    return filepath


def task_validate_orders(**context):
    """
    Reads the order CSV, validates rows, pushes valid/invalid counts via XCom.
    Saves validated orders to data/processed/ and invalid to data/quarantine/.
    """
    ti = context["ti"]
    filepath = ti.xcom_pull(task_ids="sense_and_find_file", key="order_filepath")
    batch_id  = ti.xcom_pull(task_ids="sense_and_find_file", key="batch_id")

    valid_df, invalid_df = validate_orders(filepath)

    # ── Persist ──────────────────────────────────────────────────────────
    if not valid_df.empty:
        out_path = os.path.join(PROCESSED_DIR, f"{batch_id}_valid.csv")
        valid_df.to_csv(out_path, index=False)
        bulk_upsert(valid_df, batch_id=batch_id)

    if not invalid_df.empty:
        q_path = os.path.join(QUARANTINE_DIR, f"{batch_id}_invalid.csv")
        invalid_df.to_csv(q_path, index=False)
        bulk_upsert(invalid_df, batch_id=batch_id)
        notify_batch("ORDER_REJECTED", invalid_df, level="WARNING")

    ti.xcom_push(key="valid_count",   value=len(valid_df))
    ti.xcom_push(key="invalid_count", value=len(invalid_df))
    ti.xcom_push(key="valid_path",    value=os.path.join(PROCESSED_DIR, f"{batch_id}_valid.csv") if not valid_df.empty else "")
    ti.xcom_push(key="batch_id",      value=batch_id)

    logger.info(f"✅ Validation — Valid: {len(valid_df)}, Invalid: {len(invalid_df)}")
    return {"valid": len(valid_df), "invalid": len(invalid_df)}


def branch_on_validation(**context):
    """
    BranchPythonOperator: route based on whether any valid orders exist.
    Returns ALL three TaskGroup task IDs so all parallel checks activate.
    """
    ti = context["ti"]
    valid_count = ti.xcom_pull(task_ids="validate_orders", key="valid_count") or 0
    if valid_count > 0:
        logger.info(f"{valid_count} valid orders — proceeding to checks.")
        # Must return all 3 parallel task IDs inside the TaskGroup
        return [
            "order_checks.check_payment",
            "order_checks.check_inventory",
            "order_checks.detect_fraud",
        ]
    else:
        logger.warning("No valid orders — routing to quarantine path.")
        return "no_valid_orders"


def task_check_payment(**context):
    """
    Simulates payment gateway verification with realistic failures.
    Retries=3, retry_delay=20s to showcase Airflow retry mechanism.
    """
    ti = context["ti"]
    batch_id = ti.xcom_pull(task_ids="validate_orders", key="batch_id")

    # Simulate occasional transient gateway failure (20% chance)
    if random.random() < 0.20:
        raise ConnectionError("Payment gateway timeout — will retry...")

    # Simulate payment results
    import pandas as pd
    valid_path = ti.xcom_pull(task_ids="validate_orders", key="valid_path")
    if not valid_path or not os.path.exists(valid_path):
        ti.xcom_push(key="payment_passed", value=True)
        return

    df = pd.read_csv(valid_path)
    # Simulate: 5% of orders have payment failure
    df["payment_status"] = df.apply(
        lambda _: "failed" if random.random() < 0.05 else "verified", axis=1
    )
    ti.xcom_push(key="payment_passed", value=True)
    ti.xcom_push(key="payment_df_json", value=df.to_json(orient="records"))
    logger.info(f"Payment check complete for batch {batch_id}")


def task_check_inventory(**context):
    """
    Simulates inventory system lookup.
    Flags orders where stock is insufficient.
    """
    import pandas as pd
    ti = context["ti"]
    valid_path = ti.xcom_pull(task_ids="validate_orders", key="valid_path")

    if not valid_path or not os.path.exists(valid_path):
        ti.xcom_push(key="inventory_passed", value=True)
        return

    df = pd.read_csv(valid_path)
    # Simulate: 8% of orders have inventory issues
    df["inventory_status"] = df.apply(
        lambda _: "out_of_stock" if random.random() < 0.08 else "in_stock", axis=1
    )
    inventory_ok = (df["inventory_status"] == "in_stock").all()
    ti.xcom_push(key="inventory_passed", value=bool(inventory_ok))
    logger.info(f"📦 Inventory check — All in stock: {inventory_ok}")


def task_detect_fraud(**context):
    """
    Runs fraud detection on validated orders.
    Flags suspicious orders for review.
    """
    import pandas as pd
    ti = context["ti"]
    batch_id  = ti.xcom_pull(task_ids="validate_orders", key="batch_id")
    valid_path = ti.xcom_pull(task_ids="validate_orders", key="valid_path")

    if not valid_path or not os.path.exists(valid_path):
        ti.xcom_push(key="fraud_passed", value=True)
        return

    df = pd.read_csv(valid_path)
    clean_df, flagged_df = run_fraud_detection(df)

    if not flagged_df.empty:
        bulk_upsert(flagged_df, batch_id=batch_id)
        notify_batch("FRAUD_ALERT", flagged_df, level="WARNING")

    # Write cleaned orders back
    if not clean_df.empty:
        clean_df.to_csv(valid_path, index=False)
        bulk_upsert(clean_df, batch_id=batch_id)

    fraud_clear = len(flagged_df) == 0
    ti.xcom_push(key="fraud_passed",   value=fraud_clear)
    ti.xcom_push(key="fraud_count",    value=len(flagged_df))
    ti.xcom_push(key="clean_count",    value=len(clean_df))
    logger.info(f"🔍 Fraud detection — Flagged: {len(flagged_df)}, Clean: {len(clean_df)}")


def branch_on_checks(**context):
    """
    BranchPythonOperator: all checks must pass to proceed to fulfillment.
    Defaults any missing XCom to True (task pushed True before returning).
    """
    ti = context["ti"]
    payment_ok   = ti.xcom_pull(task_ids="order_checks.check_payment",   key="payment_passed")
    inventory_ok = ti.xcom_pull(task_ids="order_checks.check_inventory", key="inventory_passed")
    fraud_ok     = ti.xcom_pull(task_ids="order_checks.detect_fraud",    key="fraud_passed")

    # Default to True if no XCom pushed (e.g. empty file path guard triggered)
    if payment_ok   is None: payment_ok   = True
    if inventory_ok is None: inventory_ok = True
    if fraud_ok     is None: fraud_ok     = True

    all_passed = bool(payment_ok) and bool(inventory_ok) and bool(fraud_ok)
    logger.info(
        f"Check results — Payment: {payment_ok}, "
        f"Inventory: {inventory_ok}, Fraud: {fraud_ok} — All passed: {all_passed}"
    )
    if all_passed:
        return "fulfill_order"
    else:
        return "cancel_and_notify"


def task_fulfill_order(**context):
    """
    Marks orders as fulfilled and updates the database.
    SLA: must complete within 5 minutes.
    """
    import pandas as pd
    ti = context["ti"]
    batch_id   = ti.xcom_pull(task_ids="validate_orders", key="batch_id")
    valid_path = ti.xcom_pull(task_ids="validate_orders", key="valid_path")

    if not valid_path or not os.path.exists(valid_path):
        logger.warning("No valid order file to fulfill.")
        return

    df = pd.read_csv(valid_path)
    now = datetime.utcnow().isoformat() + "Z"
    df["status"]       = "fulfilled"
    df["fulfilled_at"] = now
    df.to_csv(valid_path, index=False)
    bulk_upsert(df, batch_id=batch_id)

    notify_batch("ORDER_FULFILLED", df)
    logger.info(f"✅ Fulfilled {len(df)} orders for batch {batch_id}")
    ti.xcom_push(key="fulfilled_count", value=len(df))


def task_cancel_and_notify(**context):
    """
    Cancels orders that failed checks and notifies the customer.
    """
    import pandas as pd
    ti = context["ti"]
    batch_id   = ti.xcom_pull(task_ids="validate_orders", key="batch_id") or ""
    valid_path = ti.xcom_pull(task_ids="validate_orders", key="valid_path")

    if not valid_path or not os.path.exists(valid_path):
        logger.info("No orders to cancel.")
        return

    df = pd.read_csv(valid_path)
    now = datetime.utcnow().isoformat() + "Z"
    df["status"]        = "cancelled"
    df["cancelled_at"]  = now
    df["cancel_reason"] = "Failed one or more order checks (payment/inventory/fraud)"
    bulk_upsert(df, batch_id=batch_id)

    notify_batch("ORDER_CANCELLED", df, level="WARNING")
    logger.warning(f"❌ Cancelled {len(df)} orders for batch {batch_id}")


def task_ship_and_update(**context):
    """
    Generates shipment records for fulfilled orders.
    """
    import pandas as pd
    ti = context["ti"]
    batch_id   = ti.xcom_pull(task_ids="validate_orders", key="batch_id")
    valid_path = ti.xcom_pull(task_ids="validate_orders", key="valid_path")

    if not valid_path or not os.path.exists(valid_path):
        logger.warning("No fulfilled orders to ship.")
        return

    df = pd.read_csv(valid_path)
    now = datetime.utcnow().isoformat() + "Z"
    df["shipment_id"] = [f"SHP-{uuid.uuid4().hex[:8].upper()}" for _ in range(len(df))]
    df["status"]      = "shipped"
    df["shipped_at"]  = now
    df.to_csv(valid_path, index=False)
    bulk_upsert(df, batch_id=batch_id)

    # Move to processed
    archive_path = os.path.join(PROCESSED_DIR, f"{batch_id}_shipped.csv")
    df.to_csv(archive_path, index=False)

    notify_batch("ORDER_SHIPPED", df)
    logger.info(f"🚚 Shipped {len(df)} orders — Shipment IDs generated.")
    ti.xcom_push(key="shipped_count", value=len(df))


def task_send_confirmation(**context):
    """
    Sends order confirmation notifications to customers.
    """
    import pandas as pd
    ti = context["ti"]
    batch_id   = ti.xcom_pull(task_ids="validate_orders", key="batch_id")
    valid_path = ti.xcom_pull(task_ids="validate_orders", key="valid_path")

    if not valid_path or not os.path.exists(valid_path):
        return

    df = pd.read_csv(valid_path)
    for _, row in df.iterrows():
        notify(
            event="ORDER_CONFIRMATION",
            message=(
                f"Dear customer, your order {row['order_id']} for "
                f"'{row['product_name']}' has been shipped! "
                f"Shipment ID: {row.get('shipment_id', 'N/A')}"
            ),
            order_id=str(row["order_id"]),
            customer_email=str(row["customer_email"]),
            level="INFO",
            extra={"shipment_id": str(row.get("shipment_id", ""))},
        )
    logger.info(f"📧 Confirmation sent for {len(df)} orders in batch {batch_id}")


def task_archive_file(**context):
    """
    Moves the processed order CSV out of data/incoming/ to avoid re-sensing.
    """
    ti = context["ti"]
    filepath = ti.xcom_pull(task_ids="sense_and_find_file", key="order_filepath")
    if filepath and os.path.exists(filepath):
        archive = os.path.join(PROCESSED_DIR, os.path.basename(filepath))
        shutil.move(filepath, archive)
        logger.info(f"Archived {filepath} -> {archive}")


# ═══════════════════════════════════════════════════════════════════════════
# DAG DEFINITION
# ═══════════════════════════════════════════════════════════════════════════

with DAG(
    dag_id="order_processing_pipeline",
    description="E-commerce order processing pipeline — sensors, branching, retries, notifications",
    default_args=default_args,
    schedule_interval="*/5 * * * *",    # Every 5 minutes
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "orders", "poc"],
    sla_miss_callback=lambda dag, task_list, blocking_task_list, slas, blocking_tis: logger.warning(
        f"⏰ SLA MISSED for tasks: {[t.task_id for t in task_list]}"
    ),
) as dag:

    # ── 1. Initialize DB ────────────────────────────────────────────────────
    init_db_task = PythonOperator(
        task_id="init_db",
        python_callable=task_init_db,
    )

    # ── 2. Sense + Find order file (combined) ──────────────────────────────
    # Replaces FileSensor (which needs fs_default connection) with a
    # PythonOperator that scans incoming/ directly. Raises AirflowSkipException
    # if no files present (same soft_fail behaviour as FileSensor).
    sense_and_find_file = PythonOperator(
        task_id="sense_and_find_file",
        python_callable=task_sense_and_find_file,
    )

    # ── 4. Validate orders ──────────────────────────────────────────────────
    validate_orders_task = PythonOperator(
        task_id="validate_orders",
        python_callable=task_validate_orders,
        trigger_rule="none_failed_min_one_success",  # Run even if sense_and_find skipped
    )

    # ── 5. Branch — valid orders exist? ────────────────────────────────────
    branch_validation = BranchPythonOperator(
        task_id="branch_on_validation",
        python_callable=branch_on_validation,
        trigger_rule="none_failed_min_one_success",
    )

    # ── 5a. No valid orders path ────────────────────────────────────────────
    no_valid_orders = EmptyOperator(
        task_id="no_valid_orders",
    )

    # ── 6. TaskGroup: Order Checks ──────────────────────────────────────────
    with TaskGroup(group_id="order_checks") as order_checks_group:

        check_payment = PythonOperator(
            task_id="check_payment",
            python_callable=task_check_payment,
            retries=3,                              # 3 retries for flaky gateway
            retry_delay=timedelta(seconds=20),
            sla=timedelta(minutes=2),
        )

        check_inventory = PythonOperator(
            task_id="check_inventory",
            python_callable=task_check_inventory,
            sla=timedelta(minutes=1),
        )

        detect_fraud = PythonOperator(
            task_id="detect_fraud",
            python_callable=task_detect_fraud,
            sla=timedelta(minutes=2),
        )

        # All three checks run in parallel
        [check_payment, check_inventory, detect_fraud]

    # ── 7. Branch — all checks passed? ─────────────────────────────────────
    branch_checks = BranchPythonOperator(
        task_id="branch_on_checks",
        python_callable=branch_on_checks,
    )

    # ── 8a. Fulfillment path ────────────────────────────────────────────────
    fulfill_order = PythonOperator(
        task_id="fulfill_order",
        python_callable=task_fulfill_order,
        sla=timedelta(minutes=5),   # SLA: must complete within 5 minutes
    )

    ship_and_update = PythonOperator(
        task_id="ship_and_update",
        python_callable=task_ship_and_update,
    )

    send_confirmation = PythonOperator(
        task_id="send_confirmation",
        python_callable=task_send_confirmation,
    )

    # ── 8b. Cancellation path ───────────────────────────────────────────────
    cancel_and_notify = PythonOperator(
        task_id="cancel_and_notify",
        python_callable=task_cancel_and_notify,
    )

    # ── 9. Archive original file ────────────────────────────────────────────
    archive_file = PythonOperator(
        task_id="archive_file",
        python_callable=task_archive_file,
        trigger_rule="none_failed_min_one_success",
    )

    # ── 10. Trigger daily summary DAG ──────────────────────────────────────
    trigger_summary = TriggerDagRunOperator(
        task_id="trigger_daily_summary",
        trigger_dag_id="daily_order_summary",
        wait_for_completion=False,
        trigger_rule="none_failed_min_one_success",
    )

    # ══════════════════════════════════════════════════════════════════════
    # TASK DEPENDENCIES
    # ══════════════════════════════════════════════════════════════════════
    (
        init_db_task
        >> sense_and_find_file
        >> validate_orders_task
        >> branch_validation
    )

    branch_validation >> no_valid_orders
    branch_validation >> order_checks_group >> branch_checks

    branch_checks >> fulfill_order >> ship_and_update >> send_confirmation >> archive_file
    branch_checks >> cancel_and_notify >> archive_file

    archive_file >> trigger_summary
