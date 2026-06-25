"""
fraud_detector.py — Rule-based fraud detection for the e-commerce pipeline.
Assigns a fraud risk score to each order and flags high-risk ones.
"""

import pandas as pd
import logging
from typing import Tuple

logger = logging.getLogger(__name__)

# ── Fraud thresholds ────────────────────────────────────────────────────────
HIGH_VALUE_THRESHOLD = 50_000.0   # INR — orders above this get scrutiny
HIGH_QUANTITY_THRESHOLD = 20       # Bulk orders flagged
SUSPICIOUS_EMAILS = ["@tempmail", "@mailinator", "@guerrillamail", "@throwam"]
RISKY_PAYMENT_METHODS = ["cod"]    # Cash on delivery gets extra scrutiny


def compute_fraud_score(row: pd.Series) -> float:
    """
    Returns a fraud score between 0.0 (clean) and 1.0 (very suspicious).
    Weighted combination of rule signals.
    """
    score = 0.0

    # High order value
    try:
        total = float(row["total_amount"])
        if total > HIGH_VALUE_THRESHOLD:
            score += 0.35
        elif total > HIGH_VALUE_THRESHOLD / 2:
            score += 0.15
    except (ValueError, TypeError):
        pass

    # Bulk quantity
    try:
        qty = int(row["quantity"])
        if qty > HIGH_QUANTITY_THRESHOLD:
            score += 0.25
        elif qty > HIGH_QUANTITY_THRESHOLD / 2:
            score += 0.10
    except (ValueError, TypeError):
        pass

    # Suspicious email domain
    email = str(row.get("customer_email", "")).lower()
    if any(domain in email for domain in SUSPICIOUS_EMAILS):
        score += 0.30

    # Risky payment method
    payment = str(row.get("payment_method", "")).lower()
    if payment in RISKY_PAYMENT_METHODS:
        score += 0.15

    # Round-number amount (potential synthetic order)
    try:
        total = float(row["total_amount"])
        if total % 1000 == 0 and total >= 10_000:
            score += 0.10
    except (ValueError, TypeError):
        pass

    return round(min(score, 1.0), 3)


def run_fraud_detection(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Runs fraud detection on valid orders.

    Returns:
        (clean_df, flagged_df) — Orders split by fraud risk.
    """
    if df.empty:
        logger.warning("No orders to run fraud detection on.")
        return pd.DataFrame(), pd.DataFrame()

    df = df.copy()
    df["fraud_score"] = df.apply(compute_fraud_score, axis=1)
    df["fraud_flagged"] = df["fraud_score"] >= 0.50

    clean_df = df[~df["fraud_flagged"]].copy()
    flagged_df = df[df["fraud_flagged"]].copy()

    clean_df["status"] = "fraud_cleared"
    flagged_df["status"] = "fraud_flagged"

    logger.info(
        f"Fraud detection complete — Clean: {len(clean_df)}, "
        f"Flagged: {len(flagged_df)} "
        f"(avg score: {df['fraud_score'].mean():.3f})"
    )
    return clean_df, flagged_df
