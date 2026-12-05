# 0003 — Pandas as source of truth; no PySpark yet

Status: accepted.

## Context
The dataset is 7,267 rows / 3.8 MB. It fits in memory many times
over. A Spark implementation would add a second copy of every rule
to keep in parity, for zero scale benefit today.

## Decision
`src/etl.py` (Pandas) is the only implementation and the source of
truth for cleaning, validation and aggregation.
`terraform/files/glue_etl.py` is an explicitly labelled skeleton
that processes nothing. PySpark is future work, to be justified by
data volume that outgrows one machine — not by README length.

## Consequences
One set of rules, fully tested (including `run()` end to end).
If a Spark port is ever written, it must pass parity tests against
the Pandas outputs before anyone claims an AWS pipeline exists.
