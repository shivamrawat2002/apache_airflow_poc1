"""
validators.py — Order validation logic for the e-commerce pipeline.
Validates CSV rows for required fields, types, and business rules.
"""

import pandas as pd
import logging
from typing import Tuple

logger = logging.getLogger(__name__)

REQUIRED_COLUMNS = [
    "order_id", "customer_id", "customer_email",
    "product_id", "product_name", "quantity",
    "unit_price", "total_amount", "order_timestamp",
    "shipping_address", "payment_method"
]

VALID_PAYMENT_METHODS = ["credit_card", "debit_card", "upi", "net_banking", "wallet", "cod"]


def validate_orders(filepath: str) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Reads a CSV file and separates valid and invalid orders.

    Returns:
        (valid_df, invalid_df) — DataFrames of valid and invalid orders.
    """
    try:
        df = pd.read_csv(filepath)
    except Exception as e:
        logger.error(f"Failed to read order file {filepath}: {e}")
        return pd.DataFrame(), pd.DataFrame()

    logger.info(f"Loaded {len(df)} orders from {filepath}")

    errors = []

    # ── Check required columns ──────────────────────────────────────────────
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_cols:
        logger.error(f"Missing required columns: {missing_cols}")
        df["validation_error"] = f"Missing columns: {missing_cols}"
        return pd.DataFrame(), df

    # ── Row-level validation ─────────────────────────────────────────────────
    df["validation_error"] = ""

    def validate_row(row):
        row_errors = []

        # order_id must be non-empty string
        if pd.isna(row["order_id"]) or str(row["order_id"]).strip() == "":
            row_errors.append("missing order_id")

        # customer_email basic check
        if pd.isna(row["customer_email"]) or "@" not in str(row["customer_email"]):
            row_errors.append("invalid customer_email")

        # quantity must be positive integer
        try:
            qty = int(row["quantity"])
            if qty <= 0:
                row_errors.append("quantity must be > 0")
        except (ValueError, TypeError):
            row_errors.append("invalid quantity")

        # unit_price must be positive float
        try:
            price = float(row["unit_price"])
            if price <= 0:
                row_errors.append("unit_price must be > 0")
        except (ValueError, TypeError):
            row_errors.append("invalid unit_price")

        # total_amount must be positive float
        try:
            total = float(row["total_amount"])
            if total <= 0:
                row_errors.append("total_amount must be > 0")
        except (ValueError, TypeError):
            row_errors.append("invalid total_amount")

        # payment_method must be valid
        if str(row["payment_method"]).lower() not in VALID_PAYMENT_METHODS:
            row_errors.append(f"invalid payment_method: {row['payment_method']}")

        # shipping_address must be non-empty
        if pd.isna(row["shipping_address"]) or str(row["shipping_address"]).strip() == "":
            row_errors.append("missing shipping_address")

        return "; ".join(row_errors)

    df["validation_error"] = df.apply(validate_row, axis=1)

    valid_df = df[df["validation_error"] == ""].copy()
    invalid_df = df[df["validation_error"] != ""].copy()

    valid_df["status"] = "validated"
    invalid_df["status"] = "rejected"

    logger.info(f"Validation complete — Valid: {len(valid_df)}, Invalid: {len(invalid_df)}")
    return valid_df, invalid_df
