"""Tests for the TelecomX 2.0 ETL transforms."""
import pandas as pd
import pytest

from src.etl import aggregate, clean, extract, summary
from src.quality import DataQualityError, check_quality, validate_or_raise


def _raw_frame() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "customerID": "0001-AAA",
                "Churn": "Yes",
                "customer.gender": "Female",
                "customer.SeniorCitizen": 0,
                "customer.Partner": "No",
                "customer.Dependents": "No",
                "customer.tenure": 2,
                "phone.PhoneService": "Yes",
                "phone.MultipleLines": "No",
                "internet.InternetService": "Fiber optic",
                "internet.OnlineSecurity": "No",
                "internet.OnlineBackup": "No",
                "internet.DeviceProtection": "No",
                "internet.TechSupport": "No",
                "internet.StreamingTV": "No",
                "internet.StreamingMovies": "No",
                "account.Contract": "Month-to-month",
                "account.PaperlessBilling": "Yes",
                "account.PaymentMethod": "Electronic check",
                "account.Charges.Monthly": 80.0,
                "account.Charges.Total": "160.0",
            },
            {
                "customerID": "0002-BBB",
                "Churn": "No",
                "customer.gender": "Male",
                "customer.SeniorCitizen": 0,
                "customer.Partner": "Yes",
                "customer.Dependents": "No",
                "customer.tenure": 60,
                "phone.PhoneService": "Yes",
                "phone.MultipleLines": "Yes",
                "internet.InternetService": "DSL",
                "internet.OnlineSecurity": "Yes",
                "internet.OnlineBackup": "Yes",
                "internet.DeviceProtection": "Yes",
                "internet.TechSupport": "Yes",
                "internet.StreamingTV": "Yes",
                "internet.StreamingMovies": "Yes",
                "account.Contract": "Two year",
                "account.PaperlessBilling": "No",
                "account.PaymentMethod": "Bank transfer (automatic)",
                "account.Charges.Monthly": 50.0,
                "account.Charges.Total": "3000.0",
            },
            # Blank churn label -> dropped, as in v1.
            {
                "customerID": "0003-CCC",
                "Churn": "",
                "customer.gender": "Male",
                "customer.SeniorCitizen": 0,
                "customer.Partner": "No",
                "customer.Dependents": "No",
                "customer.tenure": 1,
                "phone.PhoneService": "Yes",
                "phone.MultipleLines": "No",
                "internet.InternetService": "DSL",
                "internet.OnlineSecurity": "No",
                "internet.OnlineBackup": "No",
                "internet.DeviceProtection": "No",
                "internet.TechSupport": "No",
                "internet.StreamingTV": "No",
                "internet.StreamingMovies": "No",
                "account.Contract": "Month-to-month",
                "account.PaperlessBilling": "Yes",
                "account.PaymentMethod": "Electronic check",
                "account.Charges.Monthly": 70.0,
                "account.Charges.Total": "70.0",
            },
            # Blank total charges -> dropped, as in v1.
            {
                "customerID": "0004-DDD",
                "Churn": "No",
                "customer.gender": "Female",
                "customer.SeniorCitizen": 1,
                "customer.Partner": "No",
                "customer.Dependents": "No",
                "customer.tenure": 0,
                "phone.PhoneService": "No",
                "phone.MultipleLines": "No internet service",
                "internet.InternetService": "No",
                "internet.OnlineSecurity": "No internet service",
                "internet.OnlineBackup": "No internet service",
                "internet.DeviceProtection": "No internet service",
                "internet.TechSupport": "No internet service",
                "internet.StreamingTV": "No internet service",
                "internet.StreamingMovies": "No internet service",
                "account.Contract": "Month-to-month",
                "account.PaperlessBilling": "Yes",
                "account.PaymentMethod": "Mailed check",
                "account.Charges.Monthly": 20.0,
                "account.Charges.Total": " ",
            },
        ]
    )


def test_clean_drops_blank_churn_and_blank_total():
    cleaned = clean(_raw_frame())
    assert set(cleaned["customer_id"]) == {"0001-AAA", "0002-BBB"}
    assert cleaned["churn_flag"].tolist() == [1, 0]


def test_clean_derives_daily_charges_and_bands():
    cleaned = clean(_raw_frame())
    first = cleaned[cleaned["customer_id"] == "0001-AAA"].iloc[0]
    assert first["daily_charges"] == pytest.approx(80.0)  # 160 / 2 months
    assert first["tenure_band"] == "0-12"
    assert first["monthly_band"] == "65-90"


def test_aggregate_churn_rate_by_contract():
    cleaned = clean(_raw_frame())
    by_contract = aggregate(cleaned)["churn_by_contract"]
    monthly = by_contract[by_contract["dimension"] == "Month-to-month"].iloc[0]
    assert monthly["customers"] == 1 and monthly["churn_rate"] == 1.0
    two_year = by_contract[by_contract["dimension"] == "Two year"].iloc[0]
    assert two_year["churn_rate"] == 0.0


def test_summary_counts():
    cleaned = clean(_raw_frame())
    result = summary(cleaned)
    assert result["customers"] == 2
    assert result["churned"] == 1
    assert result["churn_rate"] == 0.5


def test_quality_flags_duplicates_and_bad_churn():
    cleaned = clean(_raw_frame())
    assert check_quality(cleaned) == []
    dup = pd.concat([cleaned, cleaned.iloc[[0]]], ignore_index=True)
    assert any("duplicate" in f for f in check_quality(dup))
    bad = cleaned.copy()
    bad.loc[0, "churn_flag"] = 2
    with pytest.raises(DataQualityError):
        validate_or_raise(bad)


def test_quality_rejects_empty_frame():
    assert check_quality(pd.DataFrame()) == ["dataset is empty after cleaning"]


def test_extract_reads_real_raw_file(tmp_path):
    # Smoke test against the real dataset bundled in data/raw/.
    from pathlib import Path

    raw = extract(Path(__file__).resolve().parents[1] / "data" / "raw" / "TelecomX_Data.json")
    assert len(raw) == 7267
    assert "Churn" in raw.columns
