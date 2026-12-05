"""Data-quality checks for TelecomX 2.0.

Checks run on the cleaned (silver) frame, before anything is written
to the gold layer. They are deliberately strict about the things that
would silently corrupt the churn aggregates: duplicate customers,
missing churn labels, impossible charges, and a churn rate outside a
plausible band.
"""
from __future__ import annotations

import pandas as pd


class DataQualityError(ValueError):
    """Raised when one or more data-quality checks fail."""


REQUIRED_COLUMNS = [
    "customer_id",
    "churn",
    "churn_flag",
    "tenure",
    "contract",
    "payment_method",
    "internet_service",
    "monthly_charges",
    "total_charges",
]


def check_quality(df: pd.DataFrame) -> list[str]:
    """Return a list of failures (empty = all checks passed)."""
    failures: list[str] = []

    if df.empty:
        return ["dataset is empty after cleaning"]

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        failures.append(f"missing required columns: {missing}")

    if "customer_id" in df.columns:
        dups = int(df["customer_id"].duplicated().sum())
        if dups:
            failures.append(f"{dups} duplicate customer_id values")
        if df["customer_id"].isna().any():
            failures.append("null customer_id values")

    if "churn" in df.columns:
        bad = sorted(set(df["churn"].dropna().unique()) - {"Yes", "No"})
        if bad:
            failures.append(f"unexpected churn values: {bad}")
        if df["churn"].isna().any():
            failures.append("null churn values")

    if "churn_flag" in df.columns:
        bad = sorted(set(df["churn_flag"].dropna().unique()) - {0, 1})
        if bad:
            failures.append(f"churn_flag outside {{0, 1}}: {bad}")

    for col in ("monthly_charges", "total_charges", "tenure"):
        if col in df.columns:
            if df[col].isna().any():
                failures.append(f"null values in {col}")
            if (df[col] < 0).any():
                failures.append(f"negative values in {col}")

    if "churn_flag" in df.columns:
        rate = float(df["churn_flag"].mean())
        if not 0.05 <= rate <= 0.50:
            failures.append(f"churn rate {rate:.3f} outside plausible band 0.05-0.50")

    return failures


def validate_or_raise(df: pd.DataFrame) -> pd.DataFrame:
    """Raise DataQualityError if any check fails; otherwise return df."""
    failures = check_quality(df)
    if failures:
        raise DataQualityError("; ".join(failures))
    return df
