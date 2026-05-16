"""
streamflow.glue.etl_job
------------------------
AWS Glue PySpark ETL job. Reads raw NDJSON from S3, applies lightweight
transformations, and writes Parquet with Snappy compression to the curated
bucket. Runs on a schedule (see infra/main.tf) and updates the Glue
Data Catalog so Athena queries always reflect fresh data.

Deploy via:
    aws s3 cp glue/etl_job.py s3://<your-scripts-bucket>/streamflow/etl_job.py
    aws glue create-job --name streamflow-etl \
        --role GlueServiceRole \
        --command '{"Name":"glueetl","ScriptLocation":"s3://...","PythonVersion":"3"}'
"""

import sys
from datetime import datetime, timezone, timedelta

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, TimestampType
)

# ── Job init ──────────────────────────────────────────────────────────────────

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "RAW_BUCKET",
    "CURATED_BUCKET",
    "GLUE_DATABASE",
    "GLUE_TABLE",
    "LOOKBACK_HOURS",
])

sc           = SparkContext()
glue_context = GlueContext(sc)
spark        = glue_context.spark_session
job          = Job(glue_context)
job.init(args["JOB_NAME"], args)

RAW_BUCKET       = args["RAW_BUCKET"]
CURATED_BUCKET   = args["CURATED_BUCKET"]
GLUE_DATABASE    = args["GLUE_DATABASE"]
GLUE_TABLE       = args["GLUE_TABLE"]
LOOKBACK_HOURS   = int(args.get("LOOKBACK_HOURS", "2"))

# ── Determine partition range to process ─────────────────────────────────────

now   = datetime.now(tz=timezone.utc)
start = now - timedelta(hours=LOOKBACK_HOURS)

partitions_to_process = []
cursor = start
while cursor <= now:
    partitions_to_process.append(
        f"s3://{RAW_BUCKET}/events/year={cursor.strftime('%Y')}"
        f"/month={cursor.strftime('%m')}/day={cursor.strftime('%d')}/"
    )
    cursor += timedelta(days=1)

# Deduplicate (handles lookback spanning a single day)
partitions_to_process = list(dict.fromkeys(partitions_to_process))
print(f"Processing {len(partitions_to_process)} partition prefix(es)")

# ── Read raw NDJSON ───────────────────────────────────────────────────────────

raw_df = spark.read.json(partitions_to_process)

if raw_df.rdd.isEmpty():
    print("No records found in lookback window. Exiting.")
    job.commit()
    sys.exit(0)

print(f"Loaded {raw_df.count()} raw records")

# ── Transformations ───────────────────────────────────────────────────────────

curated_df = (
    raw_df
    # Parse timestamp to proper TimestampType
    .withColumn(
        "event_timestamp",
        F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
    )
    # Flatten _meta struct for easier querying
    .withColumn("ingest_timestamp",  F.col("_meta.ingest_timestamp"))
    .withColumn("shard_id",          F.col("_meta.shard_id"))
    .withColumn("sequence_number",   F.col("_meta.sequence_number"))
    .withColumn("processing_lag_ms", F.col("_meta.processing_lag_ms").cast(LongType()))
    # Drop raw columns we've unpacked
    .drop("_meta", "timestamp")
    # Ensure partition columns are present and correctly typed
    .withColumn("year",  F.coalesce(F.col("year"),  F.date_format("event_timestamp", "yyyy")))
    .withColumn("month", F.coalesce(F.col("month"), F.date_format("event_timestamp", "MM")))
    .withColumn("day",   F.coalesce(F.col("day"),   F.date_format("event_timestamp", "dd")))
    # Deduplicate by event_id within this batch
    .dropDuplicates(["event_id"])
    # Drop records with null required fields
    .dropna(subset=["event_id", "event_type", "tenant_id"])
)

print(f"Curated record count: {curated_df.count()}")

# ── Write Parquet ─────────────────────────────────────────────────────────────

output_path = f"s3://{CURATED_BUCKET}/events/"

(
    curated_df
    .repartition("tenant_id")
    .write
    .mode("append")
    .partitionBy("year", "month", "day", "event_type")
    .option("compression", "snappy")
    .parquet(output_path)
)

print(f"Wrote curated Parquet to {output_path}")

# ── Update Glue Data Catalog ──────────────────────────────────────────────────

curated_dyf = DynamicFrame.fromDF(curated_df, glue_context, "curated")

glue_context.write_dynamic_frame.from_catalog(
    frame=curated_dyf,
    database=GLUE_DATABASE,
    table_name=GLUE_TABLE,
    additional_options={
        "updateBehavior": "UPDATE_IN_DATABASE",
        "partitionKeys":  ["year", "month", "day", "event_type"],
    },
)

job.commit()
print("Glue job completed successfully.")
