"""TelecomX 2.0 — local ETL: raw JSON -> silver Parquet -> gold aggregates.

Layout (local lake, mirrored 1:1 by the Terraform S3 layout):
    data/raw/TelecomX_Data.json        bronze — source file, untouched
    data/silver/customers.parquet      silver — one clean row per customer
    data/gold/churn_by_*.parquet       gold — churn aggregates for the dashboard
    data/gold/summary.json             gold — overall counts / churn rate

Cleaning reuses the v1 logic (TelecomX_Preprocessamento.py):
  * drop rows whose Churn is not Yes/No
  * coerce account.Charges.Total to numeric and drop rows where it is missing
  * drop exact duplicates
Plus: snake_case column names, a churn_flag (1/0), daily_charges
(total_charges / tenure, falling back to monthly_charges when tenure
is 0), and tenure / monthly-charge bands used by the aggregates.

Run:  python -m src.etl   (from the repo root)
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

from src.quality import validate_or_raise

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


def extract(path: Path = RAW_FILE) -> pd.DataFrame:
    """Load the raw JSON and flatten it (bronze -> DataFrame)."""
    if not path.exists():
        raise FileNotFoundError(f"raw data not found: {path}")
    with open(path, encoding="utf-8") as fh:
        data = json.load(fh)
    return pd.json_normalize(data)


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """Clean the flattened frame (v1 logic + snake_case + derived fields)."""
    df = df.rename(columns=COLUMN_MAP)

    # Keep only rows with a usable churn label (v1 behaviour).
    df = df[df["churn"].isin(["Yes", "No"])].copy()

    # Total charges arrive as a string and are blank for some customers.
    df["total_charges"] = pd.to_numeric(df["total_charges"], errors="coerce")
    df = df.dropna(subset=["total_charges"])

    df = df.drop_duplicates().reset_index(drop=True)

    df["churn_flag"] = df["churn"].map({"Yes": 1, "No": 0}).astype(int)
    df["tenure"] = df["tenure"].astype(int)
    df["senior_citizen"] = df["senior_citizen"].astype(int)
    df["monthly_charges"] = df["monthly_charges"].astype(float)
    df["total_charges"] = df["total_charges"].astype(float)

    # Daily charges, as in v1 (Contas_Diarias): total / tenure.
    df["daily_charges"] = df.apply(
        lambda r: r["total_charges"] / r["tenure"]
        if r["tenure"] > 0
        else r["monthly_charges"],
        axis=1,
    )

    df["tenure_band"] = pd.cut(
        df["tenure"],
        bins=[-1, 12, 24, 48, 72],
        labels=["0-12", "13-24", "25-48", "49-72"],
    ).astype(str)
    df["monthly_band"] = pd.cut(
        df["monthly_charges"],
        bins=[-0.01, 35, 65, 90, float("inf")],
        labels=["<35", "35-65", "65-90", ">90"],
    ).astype(str)
    return df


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
        return out.sort_values("churn_rate", ascending=False)

    return {
        "churn_by_contract": by("contract"),
        "churn_by_payment_method": by("payment_method"),
        "churn_by_internet_service": by("internet_service"),
        "churn_by_tenure_band": by("tenure_band"),
        "churn_by_monthly_band": by("monthly_band"),
    }


def summary(df: pd.DataFrame) -> dict:
    """Overall counts for data/gold/summary.json."""
    return {
        "customers": int(len(df)),
        "churned": int(df["churn_flag"].sum()),
        "churn_rate": round(float(df["churn_flag"].mean()), 4),
        "avg_tenure_months": round(float(df["tenure"].mean()), 2),
        "avg_monthly_charges": round(float(df["monthly_charges"].mean()), 2),
        "avg_total_charges": round(float(df["total_charges"].mean()), 2),
    }


def run(raw_file: Path = RAW_FILE) -> dict:
    """Run the full pipeline and write silver + gold outputs."""
    raw = extract(raw_file)
    n_raw = len(raw)
    silver = clean(raw)
    validate_or_raise(silver)

    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    GOLD_DIR.mkdir(parents=True, exist_ok=True)
    silver.to_parquet(SILVER_DIR / "customers.parquet", index=False)

    gold = aggregate(silver)
    for name, frame in gold.items():
        frame.to_parquet(GOLD_DIR / f"{name}.parquet", index=False)
        frame.to_csv(GOLD_DIR / f"{name}.csv", index=False)

    result = summary(silver)
    (GOLD_DIR / "summary.json").write_text(
        json.dumps(result, indent=2), encoding="utf-8"
    )
    result["rows_raw"] = n_raw
    result["rows_clean"] = int(len(silver))
    result["rows_dropped"] = n_raw - int(len(silver))
    return result


def main() -> int:
    try:
        result = run()
    except Exception as exc:  # noqa: BLE001 - surface the failure plainly
        print(f"ETL failed: {exc}", file=sys.stderr)
        return 1
    print(
        f"ETL ok: {result['rows_raw']} raw -> {result['rows_clean']} clean "
        f"({result['rows_dropped']} dropped), "
        f"churn rate {result['churn_rate']:.1%}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
