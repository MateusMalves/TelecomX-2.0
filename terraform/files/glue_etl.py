"""Glue ETL SKELETON for TelecomX 2.0 — NOT IMPLEMENTED.

This file does not read, transform or write any data. It only
initialises a Glue job and logs the S3 paths a future implementation
would use. Running it produces no silver/gold output.

The implemented, tested pipeline is the local Pandas ETL in
``src/etl.py`` — that is the source of truth (see
``docs/adr/0003-pandas-source-of-truth.md``). A PySpark port is
future work, justified only if data volume outgrows a single
machine; it is not required to evaluate this project, and no AWS
deploy is kept running for it.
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

raw_path = f"s3://{args['RAW_BUCKET']}/raw/TelecomX_Data.json"
silver_path = f"s3://{args['CURATED_BUCKET']}/silver/"
gold_path = f"s3://{args['CURATED_BUCKET']}/gold/"

print("WARNING: Glue ETL skeleton — no data was processed.")
print(f"Planned input:  {raw_path}")
print(f"Planned output: {silver_path} and {gold_path}")
print("Implemented pipeline: src/etl.py (local, Pandas).")

job.commit()
