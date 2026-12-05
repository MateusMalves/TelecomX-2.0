# 0003 — Pandas as source of truth; no PySpark yet

Status: accepted; the "no PySpark yet" part is superseded by ADR 0005.

## Context
The dataset is 7,267 rows / 3.8 MB. It fits in memory many times
over. A Spark implementation would add a second copy of every rule
to keep in parity, for zero scale benefit today.

## Decision
`src/etl.py` (Pandas) is the source of truth for cleaning,
validation and aggregation. (Originally it was the only
implementation and the Glue script a labelled skeleton; ADR 0005
records the later PySpark port, kept honest by parity tests
against these Pandas outputs.)

## Consequences
One set of rules, fully tested (including `run()` end to end).
The Spark port (ADR 0005) must keep passing parity tests against
the Pandas outputs; if they disagree, Pandas wins.
