# 0004 — No permanent AWS deploy; Terraform validated statically

Status: accepted.

## Context
This is a portfolio/education project with fictional data. Keeping
S3/Glue/Athena resources deployed would cost money to recompute
results the local pipeline already produces, and would imply a
production system that does not exist.

## Decision
Nothing is deployed to AWS and nothing needs to stay running to
demonstrate the project. `terraform/` describes the planned AWS
version of the same lake and is validated statically in CI
(`fmt -check`, `init -backend=false`, `validate` — no credentials,
no apply). IAM is least-privilege on paper: `s3:DeleteObject`
only on curated objects (Spark overwrite needs it; raw stays
read-only), Glue catalog access scoped to this project's database.

## Consequences
The README separates implemented / CI-validated / planned, and no
claim is made that an AWS pipeline runs. Deploying remains a manual,
reviewed decision with a documented cost estimate
(`terraform/README.md`).
