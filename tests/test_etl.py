"""Tests for the TelecomX 2.0 ETL transforms and pipeline.

Unit tests cover clean()/aggregate()/summary()/quality in isolation;
integration tests exercise run() end to end (extract -> clean ->
validate -> silver/gold writes) against temporary directories.
"""

import json
from pathlib import Path

import pandas as pd
import pytest

from src.etl import (
    InputSchemaError,
    aggregate,
    clean,
    extract,
    run,
    summary,
    validate_input_schema,
)
from src.quality import (
    DataQualityError,
    QualityConfig,
    check_quality,
    check_quality_report,
    validate_or_raise,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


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


def _record(
    customer_id="0001-AAA",
    churn="Yes",
    tenure=2,
    monthly=80.0,
    total="160.0",
    contract="Month-to-month",
):
    """One nested raw JSON record, as in TelecomX_Data.json."""
    return {
        "customerID": customer_id,
        "Churn": churn,
        "customer": {
            "gender": "Female",
            "SeniorCitizen": 0,
            "Partner": "No",
            "Dependents": "No",
            "tenure": tenure,
        },
        "phone": {"PhoneService": "Yes", "MultipleLines": "No"},
        "internet": {
            "InternetService": "Fiber optic",
            "OnlineSecurity": "No",
            "OnlineBackup": "No",
            "DeviceProtection": "No",
            "TechSupport": "No",
            "StreamingTV": "No",
            "StreamingMovies": "No",
        },
        "account": {
            "Contract": contract,
            "PaperlessBilling": "Yes",
            "PaymentMethod": "Electronic check",
            "Charges": {"Monthly": monthly, "Total": total},
        },
    }


def _write_raw(tmp_path, records, name="raw.json"):
    path = tmp_path / name
    path.write_text(json.dumps(records), encoding="utf-8")
    return path


def _valid_records():
    # 1 churned of 4 -> 25% churn, inside the default quality band.
    return [
        _record("0001-AAA", churn="Yes"),
        _record(
            "0002-BBB",
            churn="No",
            tenure=60,
            monthly=50.0,
            total="3000.0",
            contract="Two year",
        ),
        _record(
            "0003-CCC",
            churn="No",
            tenure=24,
            monthly=60.0,
            total="1440.0",
            contract="One year",
        ),
        _record("0004-DDD", churn="No", tenure=12, monthly=40.0, total="480.0"),
        _record("0005-EEE", churn="", tenure=1),  # dropped: blank churn
    ]


# --- clean() transforms -------------------------------------------------


def test_clean_drops_blank_churn_and_blank_total():
    cleaned = clean(_raw_frame())
    assert set(cleaned["customer_id"]) == {"0001-AAA", "0002-BBB"}
    assert cleaned["churn_flag"].tolist() == [1, 0]


def test_clean_derives_avg_historical_monthly_charges_and_bands():
    cleaned = clean(_raw_frame())
    first = cleaned[cleaned["customer_id"] == "0001-AAA"].iloc[0]
    # total 160 over tenure 2 MONTHS -> 80/month historical average.
    assert first["avg_historical_monthly_charges"] == pytest.approx(80.0)
    assert "daily_charges" not in cleaned.columns
    assert first["tenure_band"] == "0-12"
    assert first["monthly_band"] == "65-90"


def test_avg_historical_monthly_charges_falls_back_when_tenure_zero():
    frame = _raw_frame().iloc[[0]].copy()
    frame["customer.tenure"] = 0
    cleaned = clean(frame)
    assert cleaned.iloc[0]["avg_historical_monthly_charges"] == pytest.approx(80.0)


@pytest.mark.parametrize(
    "tenure,band",
    [
        (0, "0-12"),
        (12, "0-12"),
        (13, "13-24"),
        (24, "13-24"),
        (25, "25-48"),
        (48, "25-48"),
        (49, "49-72"),
        (72, "49-72"),
    ],
)
def test_tenure_band_exact_boundaries(tenure, band):
    frame = _raw_frame().iloc[[0]].copy()
    frame["customer.tenure"] = tenure
    assert clean(frame).iloc[0]["tenure_band"] == band


@pytest.mark.parametrize(
    "monthly,band",
    [
        (0.0, "<35"),
        (35.0, "<35"),
        (35.01, "35-65"),
        (65.0, "35-65"),
        (65.01, "65-90"),
        (90.0, "65-90"),
        (90.01, ">90"),
    ],
)
def test_monthly_band_exact_boundaries(monthly, band):
    frame = _raw_frame().iloc[[0]].copy()
    frame["account.Charges.Monthly"] = monthly
    assert clean(frame).iloc[0]["monthly_band"] == band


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


# --- input schema validation --------------------------------------------


def test_clean_rejects_missing_column_naming_it():
    frame = _raw_frame().drop(columns=["account.Contract"])
    with pytest.raises(
        InputSchemaError, match=r"missing input columns.*account\.Contract"
    ):
        clean(frame)


def test_clean_rejects_extra_column_naming_it():
    frame = _raw_frame().assign(**{"surprise.field": 1})
    with pytest.raises(
        InputSchemaError, match=r"unexpected input columns.*surprise\.field"
    ):
        clean(frame)


def test_validate_input_schema_accepts_exact_schema():
    validate_input_schema(_raw_frame())  # no raise


@pytest.mark.parametrize(
    "column", ["customerID", "customer.tenure", "account.Contract"]
)
def test_clean_rejects_null_values(column):
    frame = _raw_frame()
    frame.loc[0, column] = None
    with pytest.raises(InputSchemaError, match="null or blank"):
        clean(frame)


def test_clean_rejects_blank_categorical_value():
    frame = _raw_frame()
    frame.loc[0, "account.Contract"] = "  "
    with pytest.raises(InputSchemaError, match="contract"):
        clean(frame)


@pytest.mark.parametrize(
    "column,value",
    [
        ("customer.tenure", "abc"),
        ("customer.tenure", 2.5),
        ("customer.tenure", True),
        ("customer.SeniorCitizen", "yes"),
        ("customer.SeniorCitizen", 2),
        ("account.Charges.Monthly", "free"),
        ("account.Charges.Total", "not-a-number"),
    ],
)
def test_clean_rejects_invalid_types(column, value):
    frame = _raw_frame()
    frame[column] = frame[column].astype(object)
    frame.loc[0, column] = value
    with pytest.raises(InputSchemaError):
        clean(frame)


# --- extract() errors ----------------------------------------------------


def test_extract_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError, match="raw data file not found"):
        extract(tmp_path / "does-not-exist.json")


def test_extract_corrupt_json(tmp_path):
    path = tmp_path / "raw.json"
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(InputSchemaError, match="corrupt JSON"):
        extract(path)


def test_extract_rejects_non_list_top_level(tmp_path):
    path = _write_raw(tmp_path, {"customerID": "0001-AAA"})
    with pytest.raises(InputSchemaError, match="must be a list"):
        extract(path)


def test_extract_rejects_incomplete_schema(tmp_path):
    record = _record()
    del record["account"]["Contract"]
    path = _write_raw(tmp_path, [record])
    with pytest.raises(
        InputSchemaError, match=r"missing input columns.*account\.Contract"
    ):
        extract(path)


def test_extract_reads_real_raw_file():
    # Smoke test against the real dataset bundled in data/raw/.
    raw = extract(REPO_ROOT / "data" / "raw" / "TelecomX_Data.json")
    assert len(raw) == 7267
    assert "Churn" in raw.columns


# --- quality checks ------------------------------------------------------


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


def test_quality_flags_churn_flag_inconsistency():
    cleaned = clean(_raw_frame())
    flipped = cleaned.copy()
    flipped.loc[0, "churn_flag"] = 0  # churn says "Yes"
    assert any("disagree" in f for f in check_quality(flipped))


def test_quality_flags_null_and_non_numeric():
    cleaned = clean(_raw_frame())
    nulled = cleaned.copy()
    nulled.loc[0, "monthly_charges"] = None
    assert any("null values in monthly_charges" in f for f in check_quality(nulled))
    typed = cleaned.copy()
    typed["tenure"] = typed["tenure"].astype(object)
    typed.loc[0, "tenure"] = "abc"
    assert any("non-numeric values in tenure" in f for f in check_quality(typed))


@pytest.mark.parametrize(
    "column,value,needle",
    [
        ("tenure", 73, "tenure above plausible limit 72"),
        ("tenure", -1, "negative values in tenure"),
        ("monthly_charges", 1000.01, "monthly_charges above plausible limit"),
        ("monthly_charges", -0.01, "negative values in monthly_charges"),
        ("total_charges", 100_000.01, "total_charges above plausible limit"),
        ("total_charges", -1.0, "negative values in total_charges"),
    ],
)
def test_quality_plausible_limits(column, value, needle):
    cleaned = clean(_raw_frame())
    cleaned.loc[0, column] = value
    assert any(needle in f for f in check_quality(cleaned))


def test_quality_config_custom_churn_band():
    cleaned = clean(_raw_frame())  # churn rate 0.5
    assert check_quality(cleaned) == []  # default band includes 0.5
    # The churn band is a BUSINESS rule: outside it warns, never fails.
    strict = QualityConfig(max_churn_rate=0.40)
    report = check_quality_report(cleaned, strict)
    assert report.ok and report.failures == ()
    assert len(report.warnings) == 1
    warning = report.warnings[0]
    assert warning.rule == "churn_rate_band"
    assert warning.category == "business"
    assert "outside plausible band" in warning.message
    assert check_quality(cleaned, strict) == []
    validate_or_raise(cleaned, strict)  # must not raise
    permissive = QualityConfig(
        min_churn_rate=0.0, max_churn_rate=1.0, max_tenure_months=120
    )
    cleaned.loc[0, "tenure"] = 100
    assert check_quality(cleaned, permissive) == []


def test_quality_config_rejects_invalid_band():
    with pytest.raises(ValueError, match="churn-rate band"):
        QualityConfig(min_churn_rate=0.6, max_churn_rate=0.5)


# --- run() integration ---------------------------------------------------


def test_run_end_to_end_writes_silver_gold_and_summary(tmp_path):
    raw_file = _write_raw(tmp_path, _valid_records())
    silver_dir, gold_dir = tmp_path / "silver", tmp_path / "gold"

    result = run(raw_file=raw_file, silver_dir=silver_dir, gold_dir=gold_dir)

    assert result["rows_raw"] == 5
    assert result["rows_clean"] == 4
    assert result["rows_dropped"] == 1
    assert result["customers"] == 4
    assert result["churn_rate"] == 0.25

    # The summary FILE must contain the row counts, not just the return.
    on_disk = json.loads((gold_dir / "summary.json").read_text(encoding="utf-8"))
    assert on_disk == result
    assert on_disk["rows_raw"] == 5
    assert on_disk["rows_clean"] == 4
    assert on_disk["rows_dropped"] == 1

    silver = pd.read_parquet(silver_dir / "customers.parquet")
    assert len(silver) == 4
    assert "avg_historical_monthly_charges" in silver.columns
    assert "daily_charges" not in silver.columns

    for name in (
        "churn_by_contract",
        "churn_by_payment_method",
        "churn_by_internet_service",
        "churn_by_tenure_band",
        "churn_by_monthly_band",
        "churn_by_internet_security_support",
    ):
        assert (gold_dir / f"{name}.parquet").exists()
        assert (gold_dir / f"{name}.csv").exists()


def test_run_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        run(
            raw_file=tmp_path / "nope.json",
            silver_dir=tmp_path / "silver",
            gold_dir=tmp_path / "gold",
        )


def test_run_corrupt_json(tmp_path):
    path = tmp_path / "raw.json"
    path.write_text("[{broken", encoding="utf-8")
    with pytest.raises(InputSchemaError, match="corrupt JSON"):
        run(raw_file=path, silver_dir=tmp_path / "silver", gold_dir=tmp_path / "gold")


def test_run_incomplete_schema(tmp_path):
    record = _record()
    del record["customer"]["tenure"]
    path = _write_raw(tmp_path, [record])
    with pytest.raises(InputSchemaError, match="missing input columns"):
        run(raw_file=path, silver_dir=tmp_path / "silver", gold_dir=tmp_path / "gold")


def test_run_duplicate_customer_id_fails_quality(tmp_path):
    records = _valid_records()[:4]
    # Same customer_id, different contract -> not an exact duplicate,
    # so clean() keeps both and quality must reject the run.
    records.append(_record("0001-AAA", churn="No", contract="Two year"))
    path = _write_raw(tmp_path, records)
    with pytest.raises(DataQualityError, match="duplicate customer_id"):
        run(raw_file=path, silver_dir=tmp_path / "silver", gold_dir=tmp_path / "gold")


def test_run_is_idempotent_and_removes_stale_gold(tmp_path):
    raw_file = _write_raw(tmp_path, _valid_records())
    silver_dir, gold_dir = tmp_path / "silver", tmp_path / "gold"

    first = run(raw_file=raw_file, silver_dir=silver_dir, gold_dir=gold_dir)
    summary_bytes = (gold_dir / "summary.json").read_bytes()
    csv_bytes = {p.name: p.read_bytes() for p in sorted(gold_dir.glob("*.csv"))}
    silver_first = pd.read_parquet(silver_dir / "customers.parquet")
    gold_first = {
        p.name: pd.read_parquet(p) for p in sorted(gold_dir.glob("*.parquet"))
    }

    # Plant stale aggregates an earlier pipeline version might have left.
    (gold_dir / "churn_by_legacy.parquet").write_bytes(b"stale")
    (gold_dir / "churn_by_legacy.csv").write_text("stale", encoding="utf-8")

    second = run(raw_file=raw_file, silver_dir=silver_dir, gold_dir=gold_dir)

    assert second == first
    assert (gold_dir / "summary.json").read_bytes() == summary_bytes
    assert {p.name: p.read_bytes() for p in sorted(gold_dir.glob("*.csv"))} == csv_bytes
    pd.testing.assert_frame_equal(
        pd.read_parquet(silver_dir / "customers.parquet"), silver_first
    )
    for name, frame in gold_first.items():
        pd.testing.assert_frame_equal(pd.read_parquet(gold_dir / name), frame)
    assert not (gold_dir / "churn_by_legacy.parquet").exists()
    assert not (gold_dir / "churn_by_legacy.csv").exists()


# --- quality diagnostics, duplicate policy, artifact schemas --------------


def test_quality_report_diagnostics_count_and_examples():
    cleaned = clean(_raw_frame())
    bad = cleaned.copy()
    bad.loc[0, "monthly_charges"] = -5.0
    bad.loc[1, "monthly_charges"] = -1.0
    report = check_quality_report(bad)
    assert not report.ok
    failure = next(f for f in report.failures if f.rule == "negative_monthly_charges")
    assert failure.category == "structural"
    assert failure.count == 2
    assert set(failure.examples) == {"0001-AAA", "0002-BBB"}
    assert "0001-AAA" in str(failure)
    with pytest.raises(DataQualityError) as excinfo:
        validate_or_raise(bad)
    assert excinfo.value.report is not None
    assert excinfo.value.report.failures == report.failures


def test_exact_duplicates_dropped_divergent_duplicates_rejected():
    frame = _raw_frame()
    exact = pd.concat([frame, frame.iloc[[0]]], ignore_index=True)
    cleaned = clean(exact)
    assert cleaned["customer_id"].tolist().count("0001-AAA") == 1
    assert check_quality(cleaned) == []

    divergent = _raw_frame()
    twin = divergent.iloc[[0]].copy()
    twin["account.Contract"] = "Two year"  # same id, different data
    divergent = pd.concat([divergent, twin], ignore_index=True)
    cleaned = clean(divergent)
    assert cleaned["customer_id"].tolist().count("0001-AAA") == 2
    report = check_quality_report(cleaned)
    failure = next(f for f in report.failures if f.rule == "duplicate_customer_id")
    assert failure.count == 1
    assert failure.examples == ("0001-AAA",)


@pytest.mark.parametrize(
    "column,value,needle",
    [
        ("monthly_charges", float("nan"), "null values in monthly_charges"),
        ("monthly_charges", float("inf"), "non-finite values in monthly_charges"),
        ("monthly_charges", float("-inf"), "non-finite values in monthly_charges"),
        ("total_charges", float("inf"), "non-finite values in total_charges"),
        ("tenure", float("nan"), "null values in tenure"),
        ("tenure", float("inf"), "non-finite values in tenure"),
        ("churn_flag", float("nan"), "null values in churn_flag"),
    ],
)
def test_quality_flags_nan_and_infinities(column, value, needle):
    cleaned = clean(_raw_frame())
    cleaned[column] = cleaned[column].astype(float)
    cleaned.loc[0, column] = value
    assert any(needle in f for f in check_quality(cleaned))


def test_run_records_business_warning_without_failing(tmp_path):
    # 3 of 4 churned -> 75% churn, outside the default 5%-50% band.
    records = [
        _record("0001-AAA", churn="Yes"),
        _record("0002-BBB", churn="Yes"),
        _record("0003-CCC", churn="Yes"),
        _record("0004-DDD", churn="No"),
    ]
    path = _write_raw(tmp_path, records)
    result = run(
        raw_file=path, silver_dir=tmp_path / "silver", gold_dir=tmp_path / "gold"
    )
    assert result["churn_rate"] == 0.75
    assert len(result["quality_warnings"]) == 1
    assert "churn_rate_band" in result["quality_warnings"][0]
    on_disk = json.loads(
        (tmp_path / "gold" / "summary.json").read_text(encoding="utf-8")
    )
    assert on_disk == result


def test_generated_artifact_schemas_and_content(tmp_path):
    raw_file = _write_raw(tmp_path, _valid_records())
    silver_dir, gold_dir = tmp_path / "silver", tmp_path / "gold"
    result = run(raw_file=raw_file, silver_dir=silver_dir, gold_dir=gold_dir)

    silver = pd.read_parquet(silver_dir / "customers.parquet")
    expected_silver = {
        "customer_id",
        "churn",
        "churn_flag",
        "gender",
        "senior_citizen",
        "partner",
        "dependents",
        "tenure",
        "phone_service",
        "multiple_lines",
        "internet_service",
        "online_security",
        "online_backup",
        "device_protection",
        "tech_support",
        "streaming_tv",
        "streaming_movies",
        "contract",
        "paperless_billing",
        "payment_method",
        "monthly_charges",
        "total_charges",
        "avg_historical_monthly_charges",
        "tenure_band",
        "monthly_band",
    }
    assert set(silver.columns) == expected_silver
    assert silver["customer_id"].is_unique
    assert set(silver["churn_flag"].unique()) <= {0, 1}
    assert silver["tenure"].dtype.kind == "i"
    assert silver["monthly_charges"].dtype.kind == "f"
    assert not silver.isna().any().any()

    for name in (
        "churn_by_contract",
        "churn_by_payment_method",
        "churn_by_internet_service",
        "churn_by_tenure_band",
        "churn_by_monthly_band",
    ):
        parquet = pd.read_parquet(gold_dir / f"{name}.parquet")
        csv = pd.read_csv(gold_dir / f"{name}.csv")
        assert list(parquet.columns) == [
            "dimension",
            "customers",
            "churned",
            "churn_rate",
        ]
        pd.testing.assert_frame_equal(parquet, csv)
        assert parquet["customers"].sum() == result["customers"]
        assert parquet["churned"].sum() == result["churned"]
        assert parquet["churn_rate"].between(0, 1).all()

    on_disk = json.loads((gold_dir / "summary.json").read_text(encoding="utf-8"))
    assert set(on_disk) == {
        "customers",
        "churned",
        "churn_rate",
        "avg_tenure_months",
        "avg_monthly_charges",
        "avg_total_charges",
        "rows_raw",
        "rows_clean",
        "rows_dropped",
        "quality_warnings",
    }
    assert isinstance(on_disk["customers"], int)
    assert isinstance(on_disk["churn_rate"], float)
    assert on_disk["quality_warnings"] == []
    assert on_disk["rows_raw"] == on_disk["rows_clean"] + on_disk["rows_dropped"]


# --- contract: summary <-> aggregates, exact silver schema, repeat runs ---


def test_summary_consistent_with_every_gold_aggregate(tmp_path):
    raw_file = _write_raw(tmp_path, _valid_records())
    silver_dir, gold_dir = tmp_path / "silver", tmp_path / "gold"
    result = run(raw_file=raw_file, silver_dir=silver_dir, gold_dir=gold_dir)
    on_disk = json.loads((gold_dir / "summary.json").read_text(encoding="utf-8"))
    assert on_disk == result

    gold_files = sorted(gold_dir.glob("churn_by_*.parquet"))
    # Five 1-D aggregates plus the internet x security x support cross.
    assert len(gold_files) == 6
    for gold_file in gold_files:
        gold = pd.read_parquet(gold_file)
        assert gold["customers"].sum() == result["customers"]
        assert gold["churned"].sum() == result["churned"]
        assert gold["customers"].dtype.kind == "i"
        assert gold["churned"].dtype.kind == "i"
        assert gold["churn_rate"].dtype.kind == "f"
        expected_rate = (gold["churned"] / gold["customers"]).round(4)
        pd.testing.assert_series_equal(
            gold["churn_rate"], expected_rate, check_names=False
        )

    cross = pd.read_parquet(gold_dir / "churn_by_internet_security_support.parquet")
    assert list(cross.columns) == [
        "internet_service",
        "online_security",
        "tech_support",
        "customers",
        "churned",
        "churn_rate",
    ]
    cross_csv = pd.read_csv(gold_dir / "churn_by_internet_security_support.csv")
    pd.testing.assert_frame_equal(cross, cross_csv)


def test_silver_exact_column_order_and_logical_types(tmp_path):
    raw_file = _write_raw(tmp_path, _valid_records())
    run(
        raw_file=raw_file,
        silver_dir=tmp_path / "silver",
        gold_dir=tmp_path / "gold",
    )
    silver = pd.read_parquet(tmp_path / "silver" / "customers.parquet")
    assert list(silver.columns) == [
        "customer_id",
        "churn",
        "gender",
        "senior_citizen",
        "partner",
        "dependents",
        "tenure",
        "phone_service",
        "multiple_lines",
        "internet_service",
        "online_security",
        "online_backup",
        "device_protection",
        "tech_support",
        "streaming_tv",
        "streaming_movies",
        "contract",
        "paperless_billing",
        "payment_method",
        "monthly_charges",
        "total_charges",
        "churn_flag",
        "avg_historical_monthly_charges",
        "tenure_band",
        "monthly_band",
    ]
    for column in ("senior_citizen", "tenure", "churn_flag"):
        assert silver[column].dtype.kind == "i", column
    for column in ("monthly_charges", "total_charges"):
        assert silver[column].dtype.kind == "f", column
    assert silver["avg_historical_monthly_charges"].dtype.kind == "f"


def test_run_idempotent_across_three_runs(tmp_path):
    raw_file = _write_raw(tmp_path, _valid_records())
    silver_dir, gold_dir = tmp_path / "silver", tmp_path / "gold"
    results = [
        run(raw_file=raw_file, silver_dir=silver_dir, gold_dir=gold_dir)
        for _ in range(3)
    ]
    assert results[0] == results[1] == results[2]
    silver = pd.read_parquet(silver_dir / "customers.parquet")
    assert len(silver) == results[0]["rows_clean"]
