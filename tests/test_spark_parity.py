"""Pandas <-> PySpark parity tests for the Glue ETL port.

The Spark implementation (terraform/files/glue_etl.py) must produce
the same silver schema/rows, the same gold aggregates and the same
summary as the Pandas source of truth (src/etl.py) — otherwise the
"AWS pipeline" claim would be exactly the kind of promise this
project refuses to make.

These tests need Java 17 + PySpark (requirements-spark.txt), so
they are marked ``spark`` and skip cleanly when either is absent:
the default test job stays fast, and CI runs them in a dedicated
spark job with a JDK installed.
"""

import copy
import importlib.util
import json
import os
import shutil
import sys
import uuid
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("pyspark", reason="pyspark not installed (requirements-spark.txt)")

if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
    pytest.skip("Java not available for Spark", allow_module_level=True)

pytestmark = pytest.mark.spark

REPO_ROOT = Path(__file__).resolve().parents[1]
RAW_FILE = REPO_ROOT / "data" / "raw" / "TelecomX_Data.json"

_spec = importlib.util.spec_from_file_location(
    "glue_etl", REPO_ROOT / "terraform" / "files" / "glue_etl.py"
)
glue_etl = importlib.util.module_from_spec(_spec)
sys.modules["glue_etl"] = glue_etl  # dataclasses resolve via sys.modules
_spec.loader.exec_module(glue_etl)

from src.etl import run as pandas_run  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("telecomx-parity-tests")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def both_runs(spark, tmp_path_factory):
    """One real-data run of each implementation, shared by parity tests."""
    base = tmp_path_factory.mktemp("parity")
    pandas_result = pandas_run(
        raw_file=RAW_FILE,
        silver_dir=base / "pandas" / "silver",
        gold_dir=base / "pandas" / "gold",
    )
    spark_result = glue_etl.run(
        spark,
        str(RAW_FILE),
        str(base / "spark" / "silver"),
        str(base / "spark" / "gold"),
    )
    return base, pandas_result, spark_result


def _record(customer_id="0001-AAA", churn="Yes", **overrides):
    record = {
        "customerID": customer_id,
        "Churn": churn,
        "customer": {
            "gender": "Female",
            "SeniorCitizen": 0,
            "Partner": "No",
            "Dependents": "No",
            "tenure": 2,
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
            "Contract": "Month-to-month",
            "PaperlessBilling": "Yes",
            "PaymentMethod": "Electronic check",
            "Charges": {"Monthly": 80.0, "Total": "160.0"},
        },
    }
    for dotted, value in overrides.items():
        target = record
        parts = dotted.split(".")
        for part in parts[:-1]:
            target = target[part]
        target[parts[-1]] = value
    return record


def _write(tmp_path, records, name="raw.json"):
    path = tmp_path / name
    path.write_text(json.dumps(records), encoding="utf-8")
    return path


def _spark_run(spark, tmp_path, records):
    # Unique filename per run: Spark may serve a stale read for a
    # path overwritten within the same session.
    path = _write(tmp_path, records, name=f"raw-{uuid.uuid4().hex}.json")
    return glue_etl.run(
        spark, str(path), str(tmp_path / "silver"), str(tmp_path / "gold")
    )


# ------------------------------------------------------------ real-data parity


def test_summary_parity_on_real_data(both_runs):
    _base, pandas_result, spark_result = both_runs
    assert spark_result == pandas_result
    assert spark_result["rows_raw"] == 7267
    assert spark_result["rows_clean"] == 7032
    assert spark_result["rows_dropped"] == 235
    assert spark_result["churned"] == 1869
    assert spark_result["churn_rate"] == pytest.approx(0.2658)


def test_silver_schema_and_rows_parity_on_real_data(both_runs):
    base, _pandas_result, _spark_result = both_runs
    pandas_silver = pd.read_parquet(base / "pandas" / "silver" / "customers.parquet")
    spark_silver = pd.read_parquet(base / "spark" / "silver" / "customers.parquet")
    # Same columns, same order.
    assert list(spark_silver.columns) == list(pandas_silver.columns)
    # Same logical types (Spark int32 vs Pandas int64 is the only
    # width difference; both are integer, charges are float64).
    for column in pandas_silver.columns:
        assert spark_silver[column].dtype.kind == pandas_silver[column].dtype.kind, (
            column
        )
    pandas_sorted = pandas_silver.sort_values("customer_id").reset_index(drop=True)
    spark_sorted = spark_silver.sort_values("customer_id").reset_index(drop=True)
    pd.testing.assert_frame_equal(spark_sorted, pandas_sorted, check_dtype=False)


def test_gold_aggregates_parity_on_real_data(both_runs):
    base, _pandas_result, _spark_result = both_runs
    gold_names = sorted(p.name for p in (base / "pandas" / "gold").glob("*.parquet"))
    assert "churn_by_internet_security_support.parquet" in gold_names
    for name in gold_names:
        pandas_gold = pd.read_parquet(base / "pandas" / "gold" / name)
        spark_gold = pd.read_parquet(base / "spark" / "gold" / name)
        pd.testing.assert_frame_equal(spark_gold, pandas_gold, check_dtype=False)
        # The CSV rendering is byte-identical too.
        csv_name = name.replace(".parquet", ".csv")
        assert (base / "spark" / "gold" / csv_name).read_bytes() == (
            base / "pandas" / "gold" / csv_name
        ).read_bytes()
    assert (base / "spark" / "gold" / "summary.json").read_bytes() == (
        base / "pandas" / "gold" / "summary.json"
    ).read_bytes()


# ------------------------------------------------------- invalid input parity


def test_spark_rejects_missing_and_extra_columns(spark, tmp_path):
    missing = _record()
    del missing["account"]["Contract"]
    with pytest.raises(glue_etl.InputSchemaError, match=r"account\.Contract"):
        _spark_run(spark, tmp_path, [missing])

    extra = _record()
    extra["surprise"] = "field"
    with pytest.raises(glue_etl.InputSchemaError, match="surprise"):
        _spark_run(spark, tmp_path, [extra])


def test_spark_rejects_corrupt_and_non_list_json(spark, tmp_path):
    corrupt = tmp_path / "corrupt.json"
    corrupt.write_text("[{not json", encoding="utf-8")
    with pytest.raises(glue_etl.InputSchemaError):
        glue_etl.run(spark, str(corrupt), str(tmp_path / "s"), str(tmp_path / "g"))

    not_list = _write(tmp_path, _record(), name="object.json")
    with pytest.raises(glue_etl.InputSchemaError, match="list"):
        glue_etl.run(spark, str(not_list), str(tmp_path / "s"), str(tmp_path / "g"))


def test_spark_rejects_invalid_numeric_values(spark, tmp_path):
    fractional = _record(**{"customer.tenure": 2.5})
    with pytest.raises(glue_etl.InputSchemaError, match="tenure"):
        _spark_run(spark, tmp_path, [fractional])

    boolean = _record(**{"customer.tenure": True})
    with pytest.raises(glue_etl.InputSchemaError, match="tenure"):
        _spark_run(spark, tmp_path, [boolean])

    non_numeric_total = _record(**{"account.Charges.Total": "abc"})
    with pytest.raises(glue_etl.InputSchemaError, match="total_charges"):
        _spark_run(spark, tmp_path, [non_numeric_total])


def test_spark_duplicate_policy_and_business_warning(spark, tmp_path):
    # Exact duplicate dropped; divergent duplicate rejected by quality.
    exact = [_record(), copy.deepcopy(_record())]
    result = _spark_run(spark, tmp_path, exact)
    assert result["rows_raw"] == 2
    assert result["rows_clean"] == 1
    # 100% churn is a business warning, not a failure.
    assert result["churn_rate"] == 1.0
    assert any("churn_rate_band" in w for w in result["quality_warnings"])

    divergent = [
        _record(),
        _record(**{"account.Contract": "Two year"}),
    ]
    with pytest.raises(glue_etl.DataQualityError, match="duplicate_customer_id"):
        _spark_run(spark, tmp_path, divergent)


def test_spark_run_is_idempotent_and_removes_stale_gold(spark, tmp_path):
    records = [
        _record("0001-AAA", churn="Yes"),
        _record("0002-BBB", churn="No"),
    ]
    first = _spark_run(spark, tmp_path, records)
    summary_bytes = (tmp_path / "gold" / "summary.json").read_bytes()
    (tmp_path / "gold" / "churn_by_legacy.parquet").mkdir()
    (tmp_path / "gold" / "churn_by_legacy.csv").write_text("stale", encoding="utf-8")

    second = _spark_run(spark, tmp_path, records)
    assert second == first
    assert (tmp_path / "gold" / "summary.json").read_bytes() == summary_bytes
    assert not (tmp_path / "gold" / "churn_by_legacy.parquet").exists()
    assert not (tmp_path / "gold" / "churn_by_legacy.csv").exists()
