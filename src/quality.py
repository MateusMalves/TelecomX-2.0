"""Data-quality checks for TelecomX 2.0.

Checks run on the cleaned (silver) frame, before anything is written
to the gold layer. They are deliberately strict about the things that
would silently corrupt the churn aggregates: duplicate customers,
missing churn labels, inconsistent churn flags, impossible charges,
and a churn rate outside a plausible band.

Rules are configurable through :class:`QualityConfig`; the defaults
preserve the behaviour the pipeline shipped with, plus the explicit
plausible-range limits documented on the dataclass.
"""
from __future__ import annotations

from dataclasses import dataclass

import pandas as pd


class DataQualityError(ValueError):
    """Raised when one or more data-quality checks fail."""


@dataclass(frozen=True)
class QualityConfig:
    """Configurable data-quality rules.

    Defaults (and why):

    * ``min_churn_rate`` / ``max_churn_rate`` (0.05 / 0.50): the
      observed churn rate is 26.6%. A rate outside 5%-50% almost
      certainly means a broken label or a partial extract, not a real
      customer base.
    * ``max_tenure_months`` (72): the source extract is capped at
      72 months (6 years) and the tenure bands end at 72. A larger
      value means the source schema or unit changed; fail loudly
      instead of silently bucketing it as a missing band.
    * ``max_monthly_charges`` (1000.0): observed monthly charges top
      out at 118.75. 1000 leaves generous headroom for price rises
      while still catching unit errors (e.g. cents instead of
      dollars).
    * ``max_total_charges`` (100_000.0): observed total charges top
      out at 8,684.80 over at most 72 months. 100k is far above any
      plausible lifetime bill for this product and catches the same
      unit errors at lifetime scale.
    """

    min_churn_rate: float = 0.05
    max_churn_rate: float = 0.50
    max_tenure_months: int = 72
    max_monthly_charges: float = 1000.0
    max_total_charges: float = 100_000.0

    def __post_init__(self) -> None:
        if not 0.0 <= self.min_churn_rate <= self.max_churn_rate <= 1.0:
            raise ValueError(
                "churn-rate band must satisfy "
                "0 <= min_churn_rate <= max_churn_rate <= 1, got "
                f"{self.min_churn_rate}-{self.max_churn_rate}"
            )
        if self.max_tenure_months < 0:
            raise ValueError("max_tenure_months must be >= 0")
        if self.max_monthly_charges < 0 or self.max_total_charges < 0:
            raise ValueError("charge limits must be >= 0")


DEFAULT_CONFIG = QualityConfig()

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


def check_quality(
    df: pd.DataFrame, config: QualityConfig | None = None
) -> list[str]:
    """Return a list of failures (empty = all checks passed)."""
    cfg = config if config is not None else DEFAULT_CONFIG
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
        bad = sorted(
            set(df["churn"].dropna().unique()) - {"Yes", "No"}, key=str
        )
        if bad:
            failures.append(f"unexpected churn values: {bad}")
        if df["churn"].isna().any():
            failures.append("null churn values")

    # Numeric columns: report non-numeric values instead of letting a
    # comparison raise or silently pass.
    numeric: dict[str, pd.Series] = {}
    for col in ("churn_flag", "tenure", "monthly_charges", "total_charges"):
        if col not in df.columns:
            continue
        coerced = pd.to_numeric(df[col], errors="coerce")
        numeric[col] = coerced
        invalid = int((coerced.isna() & df[col].notna()).sum())
        if invalid:
            failures.append(f"{invalid} non-numeric values in {col}")
        if df[col].isna().any():
            failures.append(f"null values in {col}")

    if "churn_flag" in numeric:
        bad = sorted(set(numeric["churn_flag"].dropna().unique()) - {0, 1})
        if bad:
            failures.append(f"churn_flag outside {{0, 1}}: {bad}")

    # churn and churn_flag must agree row by row (Yes <-> 1, No <-> 0).
    if "churn" in df.columns and "churn_flag" in numeric:
        expected = df["churn"].map({"Yes": 1, "No": 0})
        comparable = expected.notna() & numeric["churn_flag"].notna()
        mismatches = int(
            (expected[comparable] != numeric["churn_flag"][comparable]).sum()
        )
        if mismatches:
            failures.append(
                f"{mismatches} rows where churn and churn_flag disagree"
            )

    if "tenure" in numeric:
        tenure = numeric["tenure"]
        if (tenure < 0).any():
            failures.append("negative values in tenure")
        if (tenure > cfg.max_tenure_months).any():
            failures.append(
                f"tenure above plausible limit {cfg.max_tenure_months} months"
            )

    for col, limit in (
        ("monthly_charges", cfg.max_monthly_charges),
        ("total_charges", cfg.max_total_charges),
    ):
        if col in numeric:
            values = numeric[col]
            if (values < 0).any():
                failures.append(f"negative values in {col}")
            if (values > limit).any():
                failures.append(f"{col} above plausible limit {limit:g}")

    if "churn_flag" in numeric and numeric["churn_flag"].notna().any():
        rate = float(numeric["churn_flag"].mean())
        if not cfg.min_churn_rate <= rate <= cfg.max_churn_rate:
            failures.append(
                f"churn rate {rate:.3f} outside plausible band "
                f"{cfg.min_churn_rate:g}-{cfg.max_churn_rate:g}"
            )

    return failures


def validate_or_raise(
    df: pd.DataFrame, config: QualityConfig | None = None
) -> pd.DataFrame:
    """Raise DataQualityError if any check fails; otherwise return df."""
    failures = check_quality(df, config=config)
    if failures:
        raise DataQualityError("; ".join(failures))
    return df
