"""Glue ETL for TelecomX 2.0 — PySpark port of ``src/etl.py``.

This is a real implementation, not a skeleton: it applies the same
cleaning rules, the same structural/business data-quality semantics
and the same aggregates as the Pandas ETL, and it is proven against
the Pandas outputs by parity tests (``tests/test_spark_parity.py``).

It runs in two places, with no code change:

* **AWS Glue** — Terraform passes ``--JOB_NAME``, ``--RAW_BUCKET``
  and ``--CURATED_BUCKET``; input/output default to the S3 lake
  layout (``raw/TelecomX_Data.json`` -> ``silver/`` + ``gold/``).
  Glue itself has never been provisioned for this project (ADR
  0004): the job is implemented and tested locally, not deployed.
* **Locally with plain Spark** — no AWS account, no idle cost::

      python terraform/files/glue_etl.py \
          --input data/raw/TelecomX_Data.json \
          --silver-path /tmp/spark-lake/silver \
          --gold-path /tmp/spark-lake/gold

  Requires Java 17 and PySpark 3.5 (``requirements-spark.txt``),
  mirroring the Glue 5.0 runtime (Spark 3.5).

Differences from the Pandas output layout, by Spark convention:
silver/gold Parquet are *directories* (``customers.parquet/`` with
part files) instead of single files. Schema, rows and values are
identical; ``summary.json`` and the gold CSVs are single files with
the same content as the Pandas run.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Original (nested JSON) column path -> clean snake_case column.
# Same map, same order as src/etl.py COLUMN_MAP.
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

DERIVED_COLUMNS = [
    "churn_flag",
    "avg_historical_monthly_charges",
    "tenure_band",
    "monthly_band",
]

# Leaf fields that must be numeric in the source. Total charges
# arrive as a string in the source extract, so it may be either.
NUMERIC_SOURCE_COLUMNS = {
    "customer.SeniorCitizen",
    "customer.tenure",
    "account.Charges.Monthly",
    "account.Charges.Total",
}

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


class InputSchemaError(ValueError):
    """Raised when the raw input does not match the expected schema."""


class DataQualityError(ValueError):
    """Raised when one or more structural quality checks fail."""


@dataclass(frozen=True)
class QualityConfig:
    """Same defaults and rationale as src/quality.py QualityConfig."""

    min_churn_rate: float = 0.05
    max_churn_rate: float = 0.50
    max_tenure_months: int = 72
    max_monthly_charges: float = 1000.0
    max_total_charges: float = 100_000.0


@dataclass(frozen=True)
class RuleFailure:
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


# ---------------------------------------------------------------- extract


def _leaf_paths(schema: StructType, prefix: str = "") -> dict[str, object]:
    """Flatten a Spark schema to {dotted.path: dataType} for leaves."""
    leaves: dict[str, object] = {}
    for field in schema.fields:
        path = f"{prefix}{field.name}"
        if isinstance(field.dataType, StructType):
            leaves.update(_leaf_paths(field.dataType, f"{path}."))
        else:
            leaves[path] = field.dataType
    return leaves


def _string_schema() -> StructType:
    """Explicit nested schema with every leaf as string.

    Reading numbers as strings lets clean() apply exactly the same
    coercion/validation rules as the Pandas ETL (blank handling,
    non-numeric detection, fractional tenure) instead of letting
    Spark's inference silently null out bad values.
    """

    def s(name: str) -> StructField:
        return StructField(name, StringType(), True)

    return StructType(
        [
            s("customerID"),
            s("Churn"),
            StructField(
                "customer",
                StructType(
                    [
                        s("gender"),
                        s("SeniorCitizen"),
                        s("Partner"),
                        s("Dependents"),
                        s("tenure"),
                    ]
                ),
                True,
            ),
            StructField(
                "phone",
                StructType([s("PhoneService"), s("MultipleLines")]),
                True,
            ),
            StructField(
                "internet",
                StructType(
                    [
                        s("InternetService"),
                        s("OnlineSecurity"),
                        s("OnlineBackup"),
                        s("DeviceProtection"),
                        s("TechSupport"),
                        s("StreamingTV"),
                        s("StreamingMovies"),
                    ]
                ),
                True,
            ),
            StructField(
                "account",
                StructType(
                    [
                        s("Contract"),
                        s("PaperlessBilling"),
                        s("PaymentMethod"),
                        StructField(
                            "Charges",
                            StructType([s("Monthly"), s("Total")]),
                            True,
                        ),
                    ]
                ),
                True,
            ),
        ]
    )


def _read_first_bytes(spark: SparkSession, path: str, limit: int = 4096) -> bytes:
    """Read the head of a local or s3:// file via the Hadoop FS API."""
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    stream = fs.open(hadoop_path)
    try:
        buffer = bytearray()
        while len(buffer) < limit:
            chunk = stream.read()
            if chunk == -1:
                break
            buffer.append(chunk)
        return bytes(buffer)
    finally:
        stream.close()


def extract(spark: SparkSession, path: str) -> DataFrame:
    """Load the raw JSON array and flatten it to snake_case strings.

    Strict like the Pandas extract: the top level must be a JSON
    array, and the flattened schema must match COLUMN_MAP exactly —
    missing or unexpected columns fail naming them, before any
    column is touched.
    """
    try:
        head = _read_first_bytes(spark, path)
    except Exception as exc:  # missing file, unreadable path, ...
        raise InputSchemaError(f"cannot read raw data file {path}: {exc}") from exc
    if not head.strip():
        raise InputSchemaError(f"raw data file is empty: {path}")
    if not head.lstrip().startswith(b"["):
        raise InputSchemaError(
            f"raw JSON top level must be a list of customer records in {path}"
        )

    try:
        inferred = (
            spark.read.option("multiLine", "true").option("mode", "FAILFAST").json(path)
        )
        leaves = _leaf_paths(inferred.schema)
    except Exception as exc:
        raise InputSchemaError(f"corrupt JSON in raw data file {path}: {exc}") from exc

    if "_corrupt_record" in leaves:
        raise InputSchemaError(f"corrupt JSON records in raw data file {path}")
    missing = sorted(set(COLUMN_MAP) - set(leaves))
    extra = sorted(set(leaves) - set(COLUMN_MAP))
    problems = []
    if missing:
        problems.append(f"missing input columns: {missing}")
    if extra:
        problems.append(f"unexpected input columns: {extra}")
    if problems:
        raise InputSchemaError("; ".join(problems))

    # Booleans / arrays / nested objects where a scalar belongs are
    # schema errors (the Pandas ETL rejects them too); numeric
    # fields may arrive as numbers or numeric strings.
    for source_path, data_type in leaves.items():
        if source_path in NUMERIC_SOURCE_COLUMNS:
            allowed = (StringType, LongType, DoubleType, IntegerType)
        else:
            allowed = (StringType,)
        if not isinstance(data_type, allowed):
            raise InputSchemaError(
                f"unexpected type for input column {source_path}: "
                f"{data_type.simpleString()}"
            )

    raw = (
        spark.read.option("multiLine", "true")
        .option("mode", "FAILFAST")
        .schema(_string_schema())
        .json(path)
    )
    return raw.select(
        *[
            F.col(f"`{source.replace('.', '`.`')}`").alias(clean)
            for source, clean in COLUMN_MAP.items()
        ]
    )


# ------------------------------------------------------------------ clean


def _is_blank(column: str):
    return F.col(column).isNull() | (F.trim(F.col(column)) == "")


def _is_finite(column: str):
    value = F.col(column).cast("double")
    return value.isNotNull() & ~F.isnan(value) & (F.abs(value) != float("inf"))


def _count_where(df: DataFrame, condition) -> int:
    return df.where(condition).count()


def _coerce_numeric(df: DataFrame, column: str, *, integer: bool = False) -> DataFrame:
    """Cast a string column to numeric, failing clearly on bad values.

    Mirrors src/etl.py _coerce_numeric: nulls, blanks, non-numeric
    strings, non-finite values and fractional integers are errors
    naming the column. (Blank Churn / total charges are dropped
    before this is called, as in v1.)
    """
    casted = F.col(column).cast("double")
    bad = (
        _is_blank(column)
        | casted.isNull()
        | F.isnan(casted)
        | (F.abs(casted) == float("inf"))
    )
    n_bad = _count_where(df, bad)
    if n_bad:
        examples = [
            str(row[0])
            for row in df.where(bad).select(column).distinct().limit(3).collect()
        ]
        raise InputSchemaError(
            f"invalid numeric values in {column}: {n_bad} row(s), e.g. {examples}"
        )
    if integer:
        fractional = casted % 1 != 0
        n_fractional = _count_where(df, fractional)
        if n_fractional:
            examples = [
                str(row[0])
                for row in df.where(fractional)
                .select(column)
                .distinct()
                .limit(3)
                .collect()
            ]
            raise InputSchemaError(
                f"non-integer values in {column}: "
                f"{n_fractional} row(s), e.g. {examples}"
            )
        return df.withColumn(column, casted.cast("int"))
    return df.withColumn(column, casted)


def clean(df: DataFrame) -> DataFrame:
    """Clean the flattened frame — same rules as src/etl.py clean().

    Rows with a blank/non-Yes/No Churn label or blank total charges
    are dropped (v1 behaviour); every other null, blank or
    invalid-typed value is an InputSchemaError naming the column.
    Exact duplicates are dropped; a repeated customer_id with
    divergent data survives and is rejected by quality.
    """
    missing = sorted(set(COLUMN_MAP.values()) - set(df.columns))
    extra = sorted(set(df.columns) - set(COLUMN_MAP.values()))
    if missing or extra:
        problems = []
        if missing:
            problems.append(f"missing input columns: {missing}")
        if extra:
            problems.append(f"unexpected input columns: {extra}")
        raise InputSchemaError("; ".join(problems))

    df = df.where(F.col("churn").isin("Yes", "No"))
    df = df.where(~_is_blank("total_charges"))
    df = _coerce_numeric(df, "total_charges")
    df = df.dropDuplicates()

    checked = [c for c in COLUMN_MAP.values() if c not in ("churn", "total_charges")]
    null_counts = df.agg(
        *[F.sum(F.when(_is_blank(c), 1).otherwise(0)).alias(c) for c in checked]
    ).collect()[0]
    for column in checked:
        n_null = int(null_counts[column] or 0)
        if n_null:
            raise InputSchemaError(f"null or blank values in {column}: {n_null} row(s)")

    df = df.withColumn(
        "churn_flag", F.when(F.col("churn") == "Yes", 1).otherwise(0).cast("int")
    )
    df = _coerce_numeric(df, "tenure", integer=True)
    df = _coerce_numeric(df, "senior_citizen", integer=True)
    bad_senior = [
        row[0]
        for row in df.where(~F.col("senior_citizen").isin(0, 1))
        .select("senior_citizen")
        .distinct()
        .collect()
    ]
    if bad_senior:
        raise InputSchemaError(
            f"senior_citizen values outside {{0, 1}}: {sorted(bad_senior)}"
        )
    df = _coerce_numeric(df, "monthly_charges")

    # Historical average monthly charges: total / tenure, tenure in
    # MONTHS (not a daily figure). Tenure 0 falls back to monthly.
    df = df.withColumn(
        "avg_historical_monthly_charges",
        F.when(
            F.col("tenure") > 0,
            F.col("total_charges") / F.col("tenure"),
        ).otherwise(F.col("monthly_charges")),
    )
    # Upper-inclusive bands, same edges as the Pandas pd.cut calls.
    df = df.withColumn(
        "tenure_band",
        F.when((F.col("tenure") > -1) & (F.col("tenure") <= 12), "0-12")
        .when((F.col("tenure") > 12) & (F.col("tenure") <= 24), "13-24")
        .when((F.col("tenure") > 24) & (F.col("tenure") <= 48), "25-48")
        .when((F.col("tenure") > 48) & (F.col("tenure") <= 72), "49-72"),
    )
    df = df.withColumn(
        "monthly_band",
        F.when(
            (F.col("monthly_charges") > -0.01) & (F.col("monthly_charges") <= 35),
            "<35",
        )
        .when(
            (F.col("monthly_charges") > 35) & (F.col("monthly_charges") <= 65),
            "35-65",
        )
        .when(
            (F.col("monthly_charges") > 65) & (F.col("monthly_charges") <= 90),
            "65-90",
        )
        .when(F.col("monthly_charges") > 90, ">90"),
    )
    return df.select(*COLUMN_MAP.values(), *DERIVED_COLUMNS)


# ---------------------------------------------------------------- quality


def check_quality_report(
    df: DataFrame, config: QualityConfig | None = None
) -> tuple[list[RuleFailure], list[RuleFailure]]:
    """Structural failures + business warnings, as in src/quality.py."""
    cfg = config if config is not None else QualityConfig()
    failures: list[RuleFailure] = []
    warnings: list[RuleFailure] = []

    def examples(condition) -> tuple[str, ...]:
        if "customer_id" not in df.columns:
            return ()
        rows = df.where(condition).select("customer_id").distinct().limit(3).collect()
        return tuple(str(row[0]) for row in rows)

    def fail(rule: str, count: int, message: str, condition=None) -> None:
        failures.append(
            RuleFailure(
                rule=rule,
                category="structural",
                count=count,
                message=message,
                examples=examples(condition) if condition is not None else (),
            )
        )

    if df.limit(1).count() == 0:
        fail("empty_dataset", 0, "dataset is empty after cleaning")
        return failures, warnings

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        fail("missing_columns", len(missing), f"missing required columns: {missing}")

    if "customer_id" in df.columns:
        dup_ids = (
            df.where(F.col("customer_id").isNotNull())
            .groupBy("customer_id")
            .count()
            .where(F.col("count") > 1)
        )
        n_dup_rows = dup_ids.agg(F.sum("count")).collect()[0][0] or 0
        n_dups = int(n_dup_rows) - dup_ids.count()
        if n_dups:
            dup_condition = F.col("customer_id").isin(
                [row[0] for row in dup_ids.select("customer_id").collect()]
            )
            fail(
                "duplicate_customer_id",
                n_dups,
                f"{n_dups} duplicate customer_id values",
                dup_condition,
            )
        null_id = F.col("customer_id").isNull()
        n_null = _count_where(df, null_id)
        if n_null:
            fail("null_customer_id", n_null, "null customer_id values", null_id)

    if "churn" in df.columns:
        bad = F.col("churn").isNotNull() & ~F.col("churn").isin("Yes", "No")
        n_bad = _count_where(df, bad)
        if n_bad:
            values = sorted(
                str(row[0])
                for row in df.where(bad).select("churn").distinct().collect()
            )
            fail(
                "unexpected_churn",
                n_bad,
                f"unexpected churn values: {values}",
                bad,
            )
        null_churn = F.col("churn").isNull()
        n_null = _count_where(df, null_churn)
        if n_null:
            fail("null_churn", n_null, "null churn values", null_churn)

    for column in ("churn_flag", "tenure", "monthly_charges", "total_charges"):
        if column not in df.columns:
            continue
        null_mask = F.col(column).isNull()
        n_null = _count_where(df, null_mask)
        if n_null:
            fail(f"null_{column}", n_null, f"null values in {column}", null_mask)
        non_finite = F.col(column).isNotNull() & ~_is_finite(column)
        n_non_finite = _count_where(df, non_finite)
        if n_non_finite:
            fail(
                f"non_finite_{column}",
                n_non_finite,
                f"{n_non_finite} non-finite values in {column}",
                non_finite,
            )

    if "churn_flag" in df.columns:
        bad_flag = F.col("churn_flag").isNotNull() & ~F.col("churn_flag").isin(0, 1)
        n_bad = _count_where(df, bad_flag)
        if n_bad:
            values = sorted(
                row[0]
                for row in df.where(bad_flag).select("churn_flag").distinct().collect()
            )
            fail(
                "churn_flag_domain",
                n_bad,
                f"churn_flag outside {{0, 1}}: {values}",
                bad_flag,
            )

    if "churn" in df.columns and "churn_flag" in df.columns:
        expected = (
            F.when(F.col("churn") == "Yes", 1)
            .when(F.col("churn") == "No", 0)
            .otherwise(F.lit(None).cast("int"))
        )
        mismatch = (
            expected.isNotNull()
            & F.col("churn_flag").isNotNull()
            & (expected != F.col("churn_flag"))
        )
        n_mismatch = _count_where(df, mismatch)
        if n_mismatch:
            fail(
                "churn_flag_consistency",
                n_mismatch,
                f"{n_mismatch} rows where churn and churn_flag disagree",
                mismatch,
            )

    def range_checks(column: str, limit: float, limit_label: str) -> None:
        if column not in df.columns:
            return
        finite = _is_finite(column)
        negative = finite & (F.col(column) < 0)
        n_negative = _count_where(df, negative)
        if n_negative:
            fail(
                f"negative_{column}",
                n_negative,
                f"negative values in {column}",
                negative,
            )
        above = finite & (F.col(column) > limit)
        n_above = _count_where(df, above)
        if n_above:
            fail(
                f"above_limit_{column}",
                n_above,
                f"{column} above plausible limit {limit_label}",
                above,
            )

    range_checks("tenure", cfg.max_tenure_months, f"{cfg.max_tenure_months} months")
    range_checks(
        "monthly_charges", cfg.max_monthly_charges, f"{cfg.max_monthly_charges:g}"
    )
    range_checks("total_charges", cfg.max_total_charges, f"{cfg.max_total_charges:g}")

    # Business rule: warn, never fail, on an unusual churn rate.
    if "churn_flag" in df.columns:
        row = df.agg(
            F.avg("churn_flag").alias("rate"),
            F.count("churn_flag").alias("n"),
        ).collect()[0]
        if row["n"]:
            rate = float(row["rate"])
            if not cfg.min_churn_rate <= rate <= cfg.max_churn_rate:
                warnings.append(
                    RuleFailure(
                        rule="churn_rate_band",
                        category="business",
                        count=int(row["n"]),
                        message=(
                            f"churn rate {rate:.3f} outside plausible band "
                            f"{cfg.min_churn_rate:g}-{cfg.max_churn_rate:g} "
                            "(business rule: warning only)"
                        ),
                    )
                )
    return failures, warnings


# -------------------------------------------------------------- aggregate


def aggregate(df: DataFrame) -> dict[str, DataFrame]:
    """Gold churn aggregates — same tables/order as src/etl.py."""

    def by(column: str) -> DataFrame:
        out = (
            df.groupBy(F.col(column).alias("dimension"))
            .agg(
                F.count("customer_id").cast("long").alias("customers"),
                F.sum("churn_flag").cast("long").alias("churned"),
            )
            .withColumn(
                "churn_rate",
                F.round(F.col("churned") / F.col("customers"), 4),
            )
        )
        return out.orderBy(F.desc("churn_rate"), F.asc("dimension"))

    cross = (
        df.groupBy("internet_service", "online_security", "tech_support")
        .agg(
            F.count("customer_id").cast("long").alias("customers"),
            F.sum("churn_flag").cast("long").alias("churned"),
        )
        .withColumn("churn_rate", F.round(F.col("churned") / F.col("customers"), 4))
        .orderBy(
            F.desc("churn_rate"),
            F.asc("internet_service"),
            F.asc("online_security"),
            F.asc("tech_support"),
        )
    )
    return {
        "churn_by_contract": by("contract"),
        "churn_by_payment_method": by("payment_method"),
        "churn_by_internet_service": by("internet_service"),
        "churn_by_tenure_band": by("tenure_band"),
        "churn_by_monthly_band": by("monthly_band"),
        "churn_by_internet_security_support": cross,
    }


def summary(df: DataFrame) -> dict:
    row = df.agg(
        F.count("*").alias("customers"),
        F.sum("churn_flag").alias("churned"),
        F.avg("churn_flag").alias("churn_rate"),
        F.avg("tenure").alias("avg_tenure_months"),
        F.avg("monthly_charges").alias("avg_monthly_charges"),
        F.avg("total_charges").alias("avg_total_charges"),
    ).collect()[0]
    return {
        "customers": int(row["customers"]),
        "churned": int(row["churned"]),
        "churn_rate": round(float(row["churn_rate"]), 4),
        "avg_tenure_months": round(float(row["avg_tenure_months"]), 2),
        "avg_monthly_charges": round(float(row["avg_monthly_charges"]), 2),
        "avg_total_charges": round(float(row["avg_total_charges"]), 2),
    }


# -------------------------------------------------------------------- run


def _write_text(spark: SparkSession, path: str, text: str) -> None:
    """Write a small text file on local disk or S3 via Hadoop FS."""
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    stream = fs.create(hadoop_path, True)
    try:
        stream.write(bytearray(text.encode("utf-8")))
    finally:
        stream.close()


def _remove_stale_gold(
    spark: SparkSession, gold_path: str, expected_names: set[str]
) -> None:
    """Delete churn_by_* outputs this run no longer produces.

    Mirrors the Pandas run(); on S3 this is why the Glue job role
    needs s3:DeleteObject scoped to the curated bucket only.
    """
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(gold_path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(hadoop_path):
        return
    for status in fs.listStatus(hadoop_path):
        name = status.getPath().getName()
        if name.startswith("churn_by_") and name not in expected_names:
            fs.delete(status.getPath(), True)


def _frame_to_csv(df: DataFrame) -> str:
    """Render a tiny gold aggregate as CSV, same layout as Pandas."""
    rows = df.collect()
    header = ",".join(df.columns)
    lines = [header]
    for row in rows:
        cells = []
        for value in row:
            text = "" if value is None else str(value)
            if any(char in text for char in ',"\n'):
                text = '"' + text.replace('"', '""') + '"'
            cells.append(text)
        lines.append(",".join(cells))
    return "\n".join(lines) + "\n"


def run(
    spark: SparkSession,
    input_path: str,
    silver_path: str,
    gold_path: str,
    quality_config: QualityConfig | None = None,
) -> dict:
    """Run the full pipeline and write silver + gold outputs."""
    raw = extract(spark, input_path).cache()
    n_raw = raw.count()
    silver = clean(raw).cache()
    raw.unpersist()
    try:
        failures, warnings = check_quality_report(silver, config=quality_config)
        if failures:
            raise DataQualityError("; ".join(str(f) for f in failures))

        silver.write.mode("overwrite").parquet(
            f"{silver_path.rstrip('/')}/customers.parquet"
        )

        gold = aggregate(silver)
        expected = {f"{name}.{ext}" for name in gold for ext in ("parquet", "csv")}
        _remove_stale_gold(spark, gold_path, expected)
        for name, frame in gold.items():
            frame.write.mode("overwrite").parquet(
                f"{gold_path.rstrip('/')}/{name}.parquet"
            )
            _write_text(
                spark, f"{gold_path.rstrip('/')}/{name}.csv", _frame_to_csv(frame)
            )

        result = summary(silver)
        result["rows_raw"] = n_raw
        result["rows_clean"] = result["customers"]
        result["rows_dropped"] = n_raw - result["customers"]
        result["quality_warnings"] = [str(w) for w in warnings]
        _write_text(
            spark,
            f"{gold_path.rstrip('/')}/summary.json",
            json.dumps(result, indent=2) + "\n",
        )
        return result
    finally:
        silver.unpersist()


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="TelecomX 2.0 Glue/Spark ETL")
    parser.add_argument("--input", dest="input_path", default=None)
    parser.add_argument("--silver-path", default=None)
    parser.add_argument("--gold-path", default=None)
    # Glue job arguments (Terraform default_arguments). Unknown Glue
    # system args (--TempDir, --job-language, ...) are ignored.
    parser.add_argument("--JOB_NAME", default=None)
    parser.add_argument("--RAW_BUCKET", default=None)
    parser.add_argument("--CURATED_BUCKET", default=None)
    args, _unknown = parser.parse_known_args(argv)
    if args.RAW_BUCKET and not args.input_path:
        args.input_path = f"s3://{args.RAW_BUCKET}/raw/TelecomX_Data.json"
    if args.CURATED_BUCKET:
        args.silver_path = args.silver_path or f"s3://{args.CURATED_BUCKET}/silver"
        args.gold_path = args.gold_path or f"s3://{args.CURATED_BUCKET}/gold"
    if not (args.input_path and args.silver_path and args.gold_path):
        parser.error(
            "provide --input/--silver-path/--gold-path, "
            "or Glue --RAW_BUCKET/--CURATED_BUCKET"
        )
    return args


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(sys.argv[1:] if argv is None else argv)

    job = None
    try:
        from awsglue.context import GlueContext
        from awsglue.job import Job
        from pyspark.context import SparkContext

        glue_context = GlueContext(SparkContext.getOrCreate())
        spark = glue_context.spark_session
        if args.JOB_NAME:
            job = Job(glue_context)
            job.init(args.JOB_NAME, {})
    except ImportError:
        # Plain local Spark — the parity-tested path.
        spark = (
            SparkSession.builder.appName("telecomx-2.0-glue-etl-local")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

    try:
        result = run(spark, args.input_path, args.silver_path, args.gold_path)
    except Exception as exc:
        print(f"ETL failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if job is not None:
            job.commit()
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
