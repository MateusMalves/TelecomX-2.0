# Terraform — TelecomX 2.0 (AWS)

> **Not deployed.** Nothing here has been applied, and no AWS cost has
> been incurred. Deploy is manual, after Mateus reviews it.

## What it creates

| Resource | Purpose |
| --- | --- |
| S3 `telecomx-dev-raw-<account-id>` | Bronze: `TelecomX_Data.json` + Glue scripts |
| S3 `telecomx-dev-curated-<account-id>` | Silver/gold Parquet + Athena results |
| Glue database `telecomx_dev` | Catalog for the silver table |
| Glue table `customers_silver` | External Parquet table over `s3://…/silver/` |
| Glue crawler | Discovers the raw JSON schema |
| Glue job `telecomx-dev-etl` | PySpark ETL (Glue 5.0), implemented + parity-tested locally, not deployed |
| Athena workgroup `telecomx-dev-wg` | Query the silver/gold tables, results in S3 |
| IAM roles | Least-privilege Glue crawler / job roles |

Both buckets block public access, use AES-256 encryption at rest and
have versioning enabled.

IAM is least-privilege: the crawler reads only the raw bucket; the
job reads raw and writes curated. `s3:DeleteObject` is granted to
the job only on curated objects, because Spark's overwrite mode
deletes previous silver/gold part files (and the ETL removes stale
gold outputs); the raw bucket stays read-only and versioning
retains old versions. Glue catalog access is scoped to this
project's database/tables instead of `Resource = "*"`.
`s3:GetObject` on the curated bucket is kept for the job because
Spark/Glue checks existing output before writing. Checkov runs in
CI; its suppressions in `main.tf` are justified inline (dev lake,
fictional data, no customer KMS key / replication / log bucket).

## Estimated cost (sa-east-1, dev, idle)

Rough, for a 3.8 MB dataset and occasional runs — **about US$ 1–3/month
idle, plus a few cents per Glue run**:

- S3: < US$ 0.10/month (storage + a handful of requests)
- Glue crawler: ~US$ 0.44 per DPU-hour, a few minutes per run
- Glue job (2 × G.1X workers, ~5 min): ~US$ 0.15–0.30 per run
- Athena: US$ 5 per TB scanned — negligible at this size
- CloudWatch Logs: negligible

The expensive mistake is leaving a Glue job on a schedule or a large
number of workers. This stack has **no schedule** — jobs run on demand.

## Deploy

Prerequisites: AWS CLI configured with an account that can create IAM
roles, S3, Glue and Athena resources, and Terraform ≥ 1.5.

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

Then upload the data and the Glue script:

```bash
aws s3 cp ../data/raw/TelecomX_Data.json \
  s3://$(terraform output -raw raw_bucket)/raw/TelecomX_Data.json
aws s3 cp files/glue_etl.py \
  s3://$(terraform output -raw raw_bucket)/scripts/glue_etl.py
```

> The Glue script is implemented and parity-tested locally with
> Spark 3.5 (the Glue 5.0 runtime); see `../tests/test_spark_parity.py`
> and `../docs/adr/0005-spark-port-parity.md`. What remains unproven
> is a run inside AWS Glue itself. No deploy is required to evaluate
> this project (see `../docs/adr/0004-no-permanent-aws-deploy.md`).

Query with Athena (after the silver table is populated):

```sql
SELECT contract, COUNT(*) AS customers,
       AVG(churn_flag) AS churn_rate
FROM telecomx_dev.customers_silver
GROUP BY contract
ORDER BY churn_rate DESC;
```

## Remote state

No backend is configured on purpose. Before `apply` in a shared
setting, add an S3 + DynamoDB backend block to `versions.tf` so
state is not kept only on your laptop. For a solo portfolio project,
local state is acceptable — just never commit `*.tfstate`.
