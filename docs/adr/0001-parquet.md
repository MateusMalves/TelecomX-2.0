# 0001 — Parquet for silver/gold

Status: accepted.

## Context
v1 wrote CSVs in the working directory: no schema, no types, every
reader re-infers. The dashboard and any future Athena query need
typed, self-describing tables.

## Decision
Silver and gold are Parquet (via pyarrow). Gold aggregates are also
written as CSV next to the Parquet, purely so a human can eyeball
them without tooling; Parquet is the canonical copy and tests assert
the two agree.

## Consequences
Types survive the round trip (tests check dtypes and schemas of the
generated artifacts). The same files are what Athena/Glue would read
if the planned AWS layer is ever deployed.
