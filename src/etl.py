"""TelecomX 2.0 — local ETL: raw JSON -> silver Parquet -> gold aggregates.

Layout (local lake, mirrored 1:1 by the Terraform S3 layout):
    data/raw/TelecomX_Data.json        bronze — source file, untouched
    data/silver/customers.parquet      silver — one clean row per customer
    data/gold/churn_by_*.parquet       gold — churn aggregates for the dashboard
    data/gold/summary.json             gold — overall counts / churn rate

Cleaning reuses the v1 logic (TelecomX_Preprocessamento.py):
  * drop rows whose Churn is not Yes/No
  * coerce account.Charges.Total to numeric and drop rows where it is blank
  * drop exact duplicates
Plus: strict input-schema validation, snake_case column names, a
churn_flag (1/0), avg_historical_monthly_charges (total_charges /
tenure — tenure is in months, so this is a historical *monthly*
average, falling back to monthly_charges when tenure is 0), and
tenure / monthly-charge bands used by the aggregates. Bands are
upper-inclusive: tenure 12 is in "0-12", monthly_charges 35.00 is
in "<35", 65.00 in "35-65" and 90.00 in "65-90".

Run:  python -m src.etl   (from the repo root)
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import pandas as pd

from src.quality import DataQualityError, QualityConfig, check_quality_report

ROOT = Path(__file__).resolve().parents[1]
RAW_FILE = ROOT / "data" / "raw" / "TelecomX_Data.json"
SILVER_DIR = ROOT / "data" / "silver"
GOLD_DIR = ROOT / "data" / "gold"

# Original (json_normalize) column -> clean snake_case column.
COLUMN_MAP = {
    "customerID": "customer_id",
    "Churn": "churn",
    "customer.gender": "gender",
    "customer.SeniorCitizen": "senior_citizen",
    "customer.Partner": "partner",
    "customer.Dependents": "dependents",
    "customer.tenure": "tenure",
    "phone.PhoneService": "phone_service",
    "phone.MultipleLines": "multiple_lines",
    "internet.InternetService": "internet_service",
    "internet.OnlineSecurity": "online_security",
    "internet.OnlineBackup": "online_backup",
    "internet.DeviceProtection": "device_protection",
    "internet.TechSupport": "tech_support",
    "internet.StreamingTV": "streaming_tv",
    "internet.StreamingMovies": "streaming_movies",
    "account.Contract": "contract",
    "account.PaperlessBilling": "paperless_billing",
    "account.PaymentMethod": "payment_method",
    "account.Charges.Monthly": "monthly_charges",
    "account.Charges.Total": "total_charges",
}

EXPECTED_INPUT_COLUMNS = frozenset(COLUMN_MAP)
DERIVED_COLUMNS = [
    "churn_flag",
    "avg_historical_monthly_charges",
    "tenure_band",
    "monthly_band",
]


class InputSchemaError(ValueError):
    """Raised when the raw input does not match the expected schema."""


def validate_input_schema(df: pd.DataFrame) -> pd.DataFrame:
    """Fail clearly if flattened input columns are missing or unexpected.

    The schema is strict on purpose: a missing column would crash (or
    worse, silently mislead) downstream, and an extra column means
    the source changed shape and a human should look before the new
    field is silently dropped.
    """
    actual = set(df.columns)
    missing = sorted(EXPECTED_INPUT_COLUMNS - actual)
    extra = sorted(actual - EXPECTED_INPUT_COLUMNS)
    problems = []
    if missing:
        problems.append(f"missing input columns: {missing}")
    if extra:
        problems.append(f"unexpected input columns: {extra}")
    if problems:
        raise InputSchemaError("; ".join(problems))
    return df


def extract(path: Path = RAW_FILE) -> pd.DataFrame:
    """Load the raw JSON and flatten it (bronze -> DataFrame).

    Raises FileNotFoundError for a missing file and InputSchemaError
    for corrupt JSON, a non-list top level, non-object records, or a
    flattened schema that does not match EXPECTED_INPUT_COLUMNS.
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"raw data file not found: {path}")
    if not path.is_file():
        raise InputSchemaError(f"raw data path is not a file: {path}")
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except json.JSONDecodeError as exc:
        raise InputSchemaError(f"corrupt JSON in raw data file {path}: {exc}") from exc
    except UnicodeDecodeError as exc:
        raise InputSchemaError(
            f"raw data file {path} is not valid UTF-8 JSON: {exc}"
        ) from exc
    if not isinstance(data, list):
        raise InputSchemaError(
            "raw JSON top level must be a list of customer records, "
            f"got {type(data).__name__} in {path}"
        )
    if not all(isinstance(record, dict) for record in data):
        raise InputSchemaError(f"every raw JSON record must be an object in {path}")
    return validate_input_schema(pd.json_normalize(data))


def _is_blank(value: object) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def _coerce_numeric(
    df: pd.DataFrame, column: str, *, integer: bool = False
) -> pd.Series:
    """Coerce a column to numeric, failing clearly on bad values.

    Nulls, blanks, non-numeric strings, non-finite values and (for
    integer columns) fractional values are input errors here — the
    only blanks the pipeline tolerates are Churn and Total charges,
    and those rows are dropped before this is called.
    """
    original = df[column]
    if original.map(lambda v: isinstance(v, bool)).any():
        raise InputSchemaError(f"boolean values in numeric column {column}")
    coerced = pd.to_numeric(original, errors="coerce")
    bad_mask = coerced.isna() | ~coerced.map(
        lambda v: math.isfinite(v) if pd.notna(v) else False
    )
    if bad_mask.any():
        examples = original[bad_mask].astype(str).unique()[:3].tolist()
        raise InputSchemaError(
            f"invalid numeric values in {column}: "
            f"{int(bad_mask.sum())} row(s), e.g. {examples}"
        )
    if integer:
        fractional = coerced % 1 != 0
        if fractional.any():
            examples = original[fractional].astype(str).unique()[:3].tolist()
            raise InputSchemaError(
                f"non-integer values in {column}: "
                f"{int(fractional.sum())} row(s), e.g. {examples}"
            )
        return coerced.astype(int)
    return coerced.astype(float)


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """Clean the flattened frame (v1 logic + snake_case + derived fields).

    Validates the input schema before touching any column. Rows with
    a blank/non-Yes/No Churn label or blank total charges are dropped
    (v1 behaviour); every other null, blank or invalid-typed value is
    an InputSchemaError naming the column. Numeric columns (tenure,
    monthly_charges, senior_citizen, total_charges) are converted
    explicitly via _coerce_numeric, so invalid values fail naming the
    column instead of surfacing as a bare astype() error.

    Duplicate policy: *exact* duplicate rows (every field identical)
    are dropped here, as in v1 — they carry no new information. A
    repeated customer_id with *divergent* data is not an exact
    duplicate, survives clean(), and is rejected by the structural
    duplicate_customer_id quality rule, because silently picking one
    version would corrupt the aggregates.
    """
    validate_input_schema(df)
    df = df.rename(columns=COLUMN_MAP).copy()

    # Keep only rows with a usable churn label (v1 behaviour).
    df = df[df["churn"].isin(["Yes", "No"])].copy()

    # Total charges arrive as a string and are blank for some
    # customers (dropped, as in v1). A non-blank value that does not
    # parse as a number is a schema error, not a silent drop.
    blank_total = df["total_charges"].isna() | df["total_charges"].map(_is_blank)
    df = df[~blank_total].copy()
    df["total_charges"] = _coerce_numeric(df, "total_charges")

    df = df.drop_duplicates().reset_index(drop=True)

    # Everything else must be present and non-blank.
    for column in COLUMN_MAP.values():
        if column in ("churn", "total_charges"):
            continue
        nulls = df[column].isna() | df[column].map(_is_blank)
        if nulls.any():
            raise InputSchemaError(
                f"null or blank values in {column}: {int(nulls.sum())} row(s)"
            )

    df["churn_flag"] = df["churn"].map({"Yes": 1, "No": 0}).astype(int)
    df["tenure"] = _coerce_numeric(df, "tenure", integer=True)
    df["senior_citizen"] = _coerce_numeric(df, "senior_citizen", integer=True)
    bad_senior = sorted(set(df["senior_citizen"].unique()) - {0, 1})
    if bad_senior:
        raise InputSchemaError(f"senior_citizen values outside {{0, 1}}: {bad_senior}")
    df["monthly_charges"] = _coerce_numeric(df, "monthly_charges")

    # Historical average monthly charges: total / tenure, where tenure
    # is in MONTHS. (v1 called this Contas_Diarias / "daily"; it is
    # not a daily figure.) Tenure 0 falls back to the current monthly
    # charge, the only monthly figure available for a new customer.
    df["avg_historical_monthly_charges"] = df.apply(
        lambda r: (
            r["total_charges"] / r["tenure"]
            if r["tenure"] > 0
            else r["monthly_charges"]
        ),
        axis=1,
    )

    # Upper-inclusive bands: (-1, 12], (12, 24], (24, 48], (48, 72].
    df["tenure_band"] = pd.cut(
        df["tenure"],
        bins=[-1, 12, 24, 48, 72],
        labels=["0-12", "13-24", "25-48", "49-72"],
    ).astype(str)
    # Upper-inclusive bands: (-0.01, 35], (35, 65], (65, 90], (90, inf).
    df["monthly_band"] = pd.cut(
        df["monthly_charges"],
        bins=[-0.01, 35, 65, 90, float("inf")],
        labels=["<35", "35-65", "65-90", ">90"],
    ).astype(str)

    # Deterministic silver schema regardless of input column order.
    return df[[*COLUMN_MAP.values(), *DERIVED_COLUMNS]]


def aggregate(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Churn aggregates (gold) by the dimensions the dashboard uses."""

    def by(col: str) -> pd.DataFrame:
        out = (
            df.groupby(col, dropna=False)
            .agg(customers=("customer_id", "count"), churned=("churn_flag", "sum"))
            .reset_index()
            .rename(columns={col: "dimension"})
        )
        out["churn_rate"] = (out["churned"] / out["customers"]).round(4)
        # Secondary sort keeps output identical across repeated runs
        # even when churn rates tie.
        return out.sort_values(
            ["churn_rate", "dimension"], ascending=[False, True]
        ).reset_index(drop=True)

    # Cross aggregation behind the dashboard's fiber recommendation:
    # internet_service x online_security x tech_support, with counts
    # so rates are never read without their denominators.
    cross = (
        df.groupby(
            ["internet_service", "online_security", "tech_support"],
            dropna=False,
        )
        .agg(customers=("customer_id", "count"), churned=("churn_flag", "sum"))
        .reset_index()
    )
    cross["churn_rate"] = (cross["churned"] / cross["customers"]).round(4)
    cross = cross.sort_values(
        ["churn_rate", "internet_service", "online_security", "tech_support"],
        ascending=[False, True, True, True],
    ).reset_index(drop=True)

    return {
        "churn_by_contract": by("contract"),
        "churn_by_payment_method": by("payment_method"),
        "churn_by_internet_service": by("internet_service"),
        "churn_by_tenure_band": by("tenure_band"),
        "churn_by_monthly_band": by("monthly_band"),
        "churn_by_internet_security_support": cross,
    }


def summary(df: pd.DataFrame) -> dict:
    """Overall counts for data/gold/summary.json."""
    return {
        "customers": len(df),
        "churned": int(df["churn_flag"].sum()),
        "churn_rate": round(float(df["churn_flag"].mean()), 4),
        "avg_tenure_months": round(float(df["tenure"].mean()), 2),
        "avg_monthly_charges": round(float(df["monthly_charges"].mean()), 2),
        "avg_total_charges": round(float(df["total_charges"].mean()), 2),
    }


def run(
    raw_file: Path = RAW_FILE,
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
    quality_config: QualityConfig | None = None,
) -> dict:
    """Run the full pipeline and write silver + gold outputs.

    ``silver_dir`` / ``gold_dir`` default to the repo lake layout and
    exist so tests (and other callers) can run against isolated
    directories without touching the real outputs.
    """
    raw_file, silver_dir, gold_dir = Path(raw_file), Path(silver_dir), Path(gold_dir)
    raw = extract(raw_file)
    n_raw = len(raw)
    silver = clean(raw)
    report = check_quality_report(silver, config=quality_config)
    if report.failures:
        raise DataQualityError(
            "; ".join(str(f) for f in report.failures), report=report
        )

    silver_dir.mkdir(parents=True, exist_ok=True)
    gold_dir.mkdir(parents=True, exist_ok=True)
    silver.to_parquet(silver_dir / "customers.parquet", index=False)

    gold = aggregate(silver)
    # Remove gold aggregates from earlier runs that this run no
    # longer produces, so a repeat run never leaves stale outputs
    # behind for the dashboard to pick up.
    expected = {f"{name}.{ext}" for name in gold for ext in ("parquet", "csv")}
    for stale in gold_dir.glob("churn_by_*.*"):
        if stale.name not in expected and stale.suffix in (".parquet", ".csv"):
            stale.unlink()
    for name, frame in gold.items():
        frame.to_parquet(gold_dir / f"{name}.parquet", index=False)
        frame.to_csv(gold_dir / f"{name}.csv", index=False)

    # Build the complete result BEFORE writing summary.json, so the
    # file on disk and the returned dict are the same thing.
    result = summary(silver)
    result["rows_raw"] = n_raw
    result["rows_clean"] = len(silver)
    result["rows_dropped"] = n_raw - len(silver)
    # Business-rule findings (e.g. churn rate outside the expected
    # band) warn instead of failing; they travel with the summary so
    # a reader of the gold layer can see them.
    result["quality_warnings"] = [str(w) for w in report.warnings]
    (gold_dir / "summary.json").write_text(
        json.dumps(result, indent=2) + "\n", encoding="utf-8"
    )
    return result


def main() -> int:
    try:
        result = run()
    except Exception as exc:
        print(f"ETL failed: {exc}", file=sys.stderr)
        return 1
    for warning in result["quality_warnings"]:
        print(f"ETL warning: {warning}", file=sys.stderr)
    print(
        f"ETL ok: {result['rows_raw']} raw -> {result['rows_clean']} clean "
        f"({result['rows_dropped']} dropped), "
        f"churn rate {result['churn_rate']:.1%}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
