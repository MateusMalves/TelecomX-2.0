# 0002 — Bronze/Silver/Gold layers

Status: accepted.

## Context
The pipeline must be auditable: where did a number come from, and
what was dropped on the way?

## Decision
Three layers, locally under `data/` and mirrored 1:1 by the planned
S3 layout in `terraform/`:
- **Bronze** (`data/raw/`): source JSON, untouched.
- **Silver** (`data/silver/customers.parquet`): one clean row per
  customer, validated; exact duplicates dropped, divergent duplicate
  `customer_id` rejected (see duplicate policy in `src/etl.py`).
- **Gold** (`data/gold/`): churn aggregates + `summary.json`, the
  only layer the dashboard reads. Stale gold files from earlier runs
  are removed so the dashboard never mixes generations.

## Consequences
Any gold number can be traced to silver rows and back to bronze.
Re-running the ETL is idempotent (tested byte/frame-identical).
