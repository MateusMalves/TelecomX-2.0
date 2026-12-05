# 0005 — PySpark/Glue port, proven locally by parity tests

Status: accepted. Supersedes the "no PySpark yet" part of ADR 0003.

## Context
ADR 0003 kept a single Pandas implementation because 7,267 rows do
not need Spark, and required parity tests before anyone could claim
an AWS pipeline exists. The remaining gap was exactly that claim:
the Glue script was a labelled skeleton, so the AWS half of the
architecture was a promise, not code.

## Decision
`terraform/files/glue_etl.py` is a real PySpark port of
`src/etl.py`: same strict input schema, same cleaning and duplicate
policy, same structural-fails/business-warns quality semantics,
same gold aggregates (including the internet x security x support
cross) and the same `summary.json`. It runs unchanged as a Glue job
(`--RAW_BUCKET`/`--CURATED_BUCKET`) and locally with plain Spark
(`--input`/`--silver-path`/`--gold-path`).

It is executed locally — Java 17 + PySpark 3.5, mirroring the
Glue 5.0 runtime — and `tests/test_spark_parity.py` asserts parity
against the Pandas outputs on the real data: identical summary,
identical silver columns/order/logical types/rows, identical gold
aggregates, byte-identical gold CSVs and `summary.json`. Spark
tests are marked and skip without Java/PySpark; CI runs them in a
dedicated job so the default test job stays fast.

Pandas remains the source of truth (ADR 0003): if the two ever
disagree, the Spark port is wrong until parity is restored.
PySpark is an optional dependency (`requirements-spark.txt`), never
a runtime one.

## Consequences
The Glue path is demonstrated without provisioning Glue or paying
for idle infrastructure (ADR 0004 still stands: nothing deployed).
Parity is logical, not physical: tests compare columns, order,
logical types, rows and aggregate values — not Parquet encoding,
metadata, part-file layout or integer width (Spark int32 vs
Pandas int64). Known layout difference: Spark writes Parquet
directories, Pandas single files. A real Glue run in AWS remains unproven and is a
separate, costed decision.
