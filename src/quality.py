"""Data-quality checks for TelecomX 2.0.

Checks run on the cleaned (silver) frame, before anything is written
to the gold layer. Two categories of rule, deliberately separated:

* **Structural** rules describe data that cannot be trusted at all:
  missing columns, null/non-numeric/non-finite values, duplicate
  ``customer_id``, churn labels outside {Yes, No}, ``churn`` /
  ``churn_flag`` disagreement, negative or implausibly large values
  (unit/schema errors). Structural failures fail the pipeline.
* **Business** rules describe a population that merely looks
  different from this extract — currently only the churn-rate band.
  A dataset is not invalid just because its churn rate differs, so
  business-rule failures are reported as *warnings*, never raised.

Every finding carries the rule name, the number of affected records
and up to three example ``customer_id`` values (or row indexes), so a
failure can be diagnosed without re-running anything by hand.
Use :func:`check_quality_report` for the structured report;
:func:`check_quality` keeps the simple list-of-messages interface
(structural failures only).
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import pandas as pd


class DataQualityError(ValueError):
    """Raised when one or more structural quality checks fail."""

    def __init__(self, message: str, report: QualityReport | None = None):
        super().__init__(message)
        self.report = report


@dataclass(frozen=True)
class QualityConfig:
    """Configurable data-quality rules.

    Defaults (and why):

    * ``min_churn_rate`` / ``max_churn_rate`` (0.05 / 0.50): the
      observed churn rate is 26.6%. A rate outside 5%-50% suggests a
      broken label or a partial extract — but it is a *business*
      rule, so it warns instead of failing the pipeline.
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


@dataclass(frozen=True)
class RuleFailure:
    """One quality-rule finding, with diagnostics."""

    rule: str
    category: str  # "structural" (fails) or "business" (warns)
    count: int
    message: str
    examples: tuple[str, ...] = ()

    def __str__(self) -> str:
        text = f"[{self.category}:{self.rule}] {self.message}"
        if self.examples:
            text += f" (e.g. {', '.join(self.examples)})"
        return text


@dataclass(frozen=True)
class QualityReport:
    """Structured result of :func:`check_quality_report`."""

    failures: tuple[RuleFailure, ...] = field(default_factory=tuple)
    warnings: tuple[RuleFailure, ...] = field(default_factory=tuple)

    @property
    def ok(self) -> bool:
        """True when no structural rule failed (warnings may exist)."""
        return not self.failures


def _examples(df: pd.DataFrame, mask: pd.Series) -> tuple[str, ...]:
    if "customer_id" in df.columns:
        values = df.loc[mask, "customer_id"].astype(str).unique()[:3]
    else:
        values = df.index[mask].astype(str).unique()[:3]
    return tuple(values.tolist())


def check_quality_report(
    df: pd.DataFrame, config: QualityConfig | None = None
) -> QualityReport:
    """Run all rules and return failures (structural) + warnings."""
    cfg = config if config is not None else DEFAULT_CONFIG
    failures: list[RuleFailure] = []
    warnings: list[RuleFailure] = []

    def fail(
        rule: str, count: int, message: str, mask: pd.Series | None = None
    ) -> None:
        failures.append(
            RuleFailure(
                rule=rule,
                category="structural",
                count=count,
                message=message,
                examples=_examples(df, mask) if mask is not None else (),
            )
        )

    if df.empty:
        fail("empty_dataset", 0, "dataset is empty after cleaning")
        return QualityReport(failures=tuple(failures))

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        fail("missing_columns", len(missing), f"missing required columns: {missing}")

    if "customer_id" in df.columns:
        dup_mask = df["customer_id"].duplicated(keep=False) & df["customer_id"].notna()
        dups = int(df["customer_id"].duplicated().sum())
        if dups:
            fail(
                "duplicate_customer_id",
                dups,
                f"{dups} duplicate customer_id values",
                dup_mask,
            )
        null_mask = df["customer_id"].isna()
        if null_mask.any():
            fail(
                "null_customer_id",
                int(null_mask.sum()),
                "null customer_id values",
                null_mask,
            )

    if "churn" in df.columns:
        bad_mask = df["churn"].notna() & ~df["churn"].isin(["Yes", "No"])
        if bad_mask.any():
            bad = sorted(set(df.loc[bad_mask, "churn"].unique()), key=str)
            fail(
                "unexpected_churn",
                int(bad_mask.sum()),
                f"unexpected churn values: {bad}",
                bad_mask,
            )
        null_mask = df["churn"].isna()
        if null_mask.any():
            fail("null_churn", int(null_mask.sum()), "null churn values", null_mask)

    # Numeric columns: report non-numeric / null / non-finite values
    # instead of letting a comparison raise or silently pass.
    numeric: dict[str, pd.Series] = {}
    for col in ("churn_flag", "tenure", "monthly_charges", "total_charges"):
        if col not in df.columns:
            continue
        coerced = pd.to_numeric(df[col], errors="coerce")
        numeric[col] = coerced
        invalid_mask = coerced.isna() & df[col].notna()
        if invalid_mask.any():
            fail(
                f"non_numeric_{col}",
                int(invalid_mask.sum()),
                f"{int(invalid_mask.sum())} non-numeric values in {col}",
                invalid_mask,
            )
        null_mask = df[col].isna()
        if null_mask.any():
            fail(
                f"null_{col}", int(null_mask.sum()), f"null values in {col}", null_mask
            )
        finite_mask = coerced.map(lambda v: math.isfinite(v) if pd.notna(v) else True)
        if not finite_mask.all():
            bad_mask = ~finite_mask
            fail(
                f"non_finite_{col}",
                int(bad_mask.sum()),
                f"{int(bad_mask.sum())} non-finite values in {col}",
                bad_mask,
            )

    if "churn_flag" in numeric:
        bad_mask = numeric["churn_flag"].notna() & ~numeric["churn_flag"].isin([0, 1])
        if bad_mask.any():
            bad = sorted(set(numeric["churn_flag"][bad_mask].unique()))
            fail(
                "churn_flag_domain",
                int(bad_mask.sum()),
                f"churn_flag outside {{0, 1}}: {bad}",
                bad_mask,
            )

    # churn and churn_flag must agree row by row (Yes <-> 1, No <-> 0).
    if "churn" in df.columns and "churn_flag" in numeric:
        expected = df["churn"].map({"Yes": 1, "No": 0})
        comparable = expected.notna() & numeric["churn_flag"].notna()
        mismatch_mask = comparable & (expected != numeric["churn_flag"])
        if mismatch_mask.any():
            fail(
                "churn_flag_consistency",
                int(mismatch_mask.sum()),
                f"{int(mismatch_mask.sum())} rows where churn and churn_flag disagree",
                mismatch_mask,
            )

    def range_checks(col: str, limit: float, limit_label: str) -> None:
        if col not in numeric:
            return
        values = numeric[col]
        finite = values.map(lambda v: math.isfinite(v) if pd.notna(v) else False)
        negative_mask = finite & (values < 0)
        if negative_mask.any():
            fail(
                f"negative_{col}",
                int(negative_mask.sum()),
                f"negative values in {col}",
                negative_mask,
            )
        above_mask = finite & (values > limit)
        if above_mask.any():
            fail(
                f"above_limit_{col}",
                int(above_mask.sum()),
                f"{col} above plausible limit {limit_label}",
                above_mask,
            )

    range_checks("tenure", cfg.max_tenure_months, f"{cfg.max_tenure_months} months")
    range_checks(
        "monthly_charges", cfg.max_monthly_charges, f"{cfg.max_monthly_charges:g}"
    )
    range_checks("total_charges", cfg.max_total_charges, f"{cfg.max_total_charges:g}")

    # Business rule: warn, never fail, on an unusual churn rate.
    if "churn_flag" in numeric and numeric["churn_flag"].notna().any():
        rate = float(numeric["churn_flag"].mean())
        if not cfg.min_churn_rate <= rate <= cfg.max_churn_rate:
            warnings.append(
                RuleFailure(
                    rule="churn_rate_band",
                    category="business",
                    count=int(numeric["churn_flag"].notna().sum()),
                    message=(
                        f"churn rate {rate:.3f} outside plausible band "
                        f"{cfg.min_churn_rate:g}-{cfg.max_churn_rate:g} "
                        "(business rule: warning only)"
                    ),
                )
            )

    return QualityReport(failures=tuple(failures), warnings=tuple(warnings))


def check_quality(df: pd.DataFrame, config: QualityConfig | None = None) -> list[str]:
    """Return structural failure messages (empty = pipeline may run).

    Business-rule findings are warnings and are not returned here;
    use :func:`check_quality_report` to see them.
    """
    report = check_quality_report(df, config=config)
    return [f.message for f in report.failures]


def validate_or_raise(
    df: pd.DataFrame, config: QualityConfig | None = None
) -> pd.DataFrame:
    """Raise DataQualityError on structural failures; return df.

    Business-rule warnings do not raise.
    """
    report = check_quality_report(df, config=config)
    if report.failures:
        raise DataQualityError(
            "; ".join(str(f) for f in report.failures), report=report
        )
    return df
