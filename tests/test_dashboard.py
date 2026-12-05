"""Dashboard helper tests (no Streamlit server needed)."""

import json

import pandas as pd
import pytest

from app import (
    GoldDataError,
    fiber_finding,
    format_currency,
    format_percent,
    load_summary,
    load_table,
    order_categories,
)
from src.etl import aggregate, clean
from tests.test_etl import _raw_frame


def test_cross_aggregation_counts_and_rate():
    cross = aggregate(clean(_raw_frame()))["churn_by_internet_security_support"]
    assert list(cross.columns) == [
        "internet_service",
        "online_security",
        "tech_support",
        "customers",
        "churned",
        "churn_rate",
    ]
    fiber = cross[cross["internet_service"] == "Fiber optic"].iloc[0]
    assert fiber["online_security"] == "No"
    assert fiber["tech_support"] == "No"
    assert fiber["customers"] == 1 and fiber["churned"] == 1
    assert fiber["churn_rate"] == 1.0
    assert cross["customers"].sum() == 2


def test_fiber_finding_uses_counts_from_cross_table():
    cross = pd.DataFrame(
        [
            {
                "internet_service": "Fiber optic",
                "online_security": "No",
                "tech_support": "No",
                "customers": 1765,
                "churned": 971,
                "churn_rate": 0.5501,
            },
            {
                "internet_service": "DSL",
                "online_security": "Yes",
                "tech_support": "Yes",
                "customers": 722,
                "churned": 46,
                "churn_rate": 0.0637,
            },
        ]
    )
    text = fiber_finding(cross)
    assert "55.0%" in text
    assert "971 de 1,765" in text
    assert "maior churn" in text


def test_fiber_finding_without_fiber_group_makes_no_claim():
    cross = pd.DataFrame(
        [
            {
                "internet_service": "DSL",
                "online_security": "Yes",
                "tech_support": "Yes",
                "customers": 10,
                "churned": 1,
                "churn_rate": 0.1,
            },
        ]
    )
    assert "nenhuma recomendação" in fiber_finding(cross)


def test_load_table_missing_invalid_and_incomplete(tmp_path):
    with pytest.raises(GoldDataError, match="não encontrada"):
        load_table(tmp_path, "churn_by_contract")

    (tmp_path / "churn_by_contract.parquet").write_bytes(b"not parquet")
    with pytest.raises(GoldDataError, match="Não foi possível ler"):
        load_table(tmp_path, "churn_by_contract")

    pd.DataFrame([{"dimension": "x"}]).to_csv(
        tmp_path / "churn_by_contract.csv", index=False
    )
    (tmp_path / "churn_by_contract.parquet").unlink()
    with pytest.raises(GoldDataError, match="incompleta"):
        load_table(tmp_path, "churn_by_contract")


def test_load_summary_missing_invalid_and_incomplete(tmp_path):
    with pytest.raises(GoldDataError, match=r"summary\.json ausente"):
        load_summary(tmp_path)
    (tmp_path / "summary.json").write_text("{broken", encoding="utf-8")
    with pytest.raises(GoldDataError, match="inválido"):
        load_summary(tmp_path)
    (tmp_path / "summary.json").write_text(
        json.dumps({"customers": 1}), encoding="utf-8"
    )
    with pytest.raises(GoldDataError, match="incompleto"):
        load_summary(tmp_path)


def test_band_ordering_and_formatting():
    df = pd.DataFrame(
        [
            {"dimension": "49-72", "customers": 1, "churned": 0, "churn_rate": 0.0},
            {"dimension": "0-12", "customers": 1, "churned": 1, "churn_rate": 1.0},
            {"dimension": "13-24", "customers": 1, "churned": 0, "churn_rate": 0.0},
        ]
    )
    ordered = order_categories(df, "churn_by_tenure_band")
    assert ordered["dimension"].tolist() == ["0-12", "13-24", "49-72"]
    assert format_percent(0.266) == "26.6%"
    assert format_currency(64.8) == "US$ 64.80"
