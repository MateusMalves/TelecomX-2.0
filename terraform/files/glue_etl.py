"""Glue ETL skeleton for TelecomX 2.0 (runs on AWS Glue, NOT locally).

Upload to s3://<raw-bucket>/scripts/glue_etl.py, then run the Glue job
`telecomx-dev-etl` from the console or CLI. It mirrors src/etl.py:
read TelecomX_Data.json from the raw bucket, clean it with the same
rules (drop blank Churn / blank total charges, drop duplicates,
churn_flag, avg_historical_monthly_charges, tenure/monthly bands), validate, and write
silver + gold Parquet to the curated bucket.

Local development and tests live in src/etl.py — change the logic
there first, then port it here.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(
    sys.argv, ["JOB_NAME", "RAW_BUCKET", "CURATED_BUCKET"]
)
sc = SparkContext()
glue_context = GlueContext(sc)
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

spark = glue_context.spark_session
raw_path = f"s3://{args['RAW_BUCKET']}/raw/TelecomX_Data.json"
silver_path = f"s3://{args['CURATED_BUCKET']}/silver/"
gold_path = f"s3://{args['CURATED_BUCKET']}/gold/"

# TODO: port src/etl.py clean() + aggregate() to Spark here.
# The local ETL is the source of truth; this file is intentionally a
# skeleton until the first real Glue run is tested in dev.
print(f"Glue ETL skeleton: {raw_path} -> {silver_path} / {gold_path}")
print("Implement the Spark transforms from src/etl.py before running.")

job.commit()
