# streamflow

Real-time data pipeline built on Amazon Kinesis Data Streams, AWS Lambda, and S3. Ingests arbitrary JSON event streams, validates and transforms records in-flight, and lands them in S3 as partitioned Parquet via a Glue job -- ready for Athena querying with zero infrastructure to manage.

## Architecture

```
Producer (SDK / CLI)
       │
       ▼
Kinesis Data Stream  ──► Lambda Consumer ──► S3 Raw Bucket
       │                      │
       │                      └──► Dead Letter S3 (malformed records)
       │
       └──► Glue ETL Job (scheduled) ──► S3 Curated Bucket (Parquet, partitioned)
                                                │
                                                └──► Glue Data Catalog
                                                            │
                                                            └──► Athena
```

### Data flow

1. **Producer** -- CLI tool or SDK client publishes JSON records to Kinesis using partition keys derived from the record payload (e.g. `tenant_id`)
2. **Lambda Consumer** -- triggered by Kinesis shard events; validates schema, enriches with metadata (ingest timestamp, shard ID), and writes NDJSON to `s3://raw/year=.../month=.../day=.../`
3. **Glue ETL** -- hourly PySpark job reads raw NDJSON, converts to Parquet with Snappy compression, and writes to `s3://curated/` with Hive-style partitioning
4. **Athena** -- queries directly against the Glue Data Catalog; no ETL warmup required

## Features

- Configurable JSON schema validation per event type (using JSON Schema)
- Per-shard checkpointing via Lambda's built-in Kinesis trigger (at-least-once delivery)
- Malformed records routed to a separate S3 prefix with the original payload + error reason
- Glue crawler auto-updates the Data Catalog after each ETL run
- Terraform module for one-command infrastructure provisioning
- End-to-end local testing with `localstack`

## Project Structure

```
streamflow/
├── producer/
│   ├── producer.py       # CLI producer: generate and publish events
│   ├── schema.py         # Pydantic event models
│   └── client.py         # Kinesis put_records wrapper with batching
├── consumer/
│   ├── handler.py        # Lambda entrypoint
│   ├── transformer.py    # Validation + enrichment
│   └── s3_writer.py      # S3 NDJSON writer
├── glue/
│   └── etl_job.py        # PySpark Glue ETL script
├── infra/
│   └── main.tf           # Terraform: Kinesis + Lambda + S3 + Glue
├── tests/
│   ├── test_transformer.py
│   └── test_producer.py
├── requirements.txt
└── Makefile
```

## Quick Start

### Prerequisites

- AWS CLI configured
- Terraform >= 1.6
- Python 3.11+

### Deploy

```bash
make install
make test

# Provision infrastructure
cd infra && terraform init && terraform apply -var="stream_name=streamflow-events"

# Publish test events
make produce COUNT=1000 STREAM=streamflow-events

# Trigger Glue job manually
make run-glue JOB=streamflow-etl
```

### Query with Athena

```sql
SELECT tenant_id, event_type, COUNT(*) AS event_count
FROM streamflow_curated.events
WHERE year = '2024' AND month = '01'
GROUP BY 1, 2
ORDER BY 3 DESC;
```

## Event Schema

Events are free-form JSON with a required envelope:

```json
{
  "event_id":   "uuid-v4",
  "event_type": "page_view | purchase | signup | ...",
  "tenant_id":  "acme-corp",
  "timestamp":  "2024-01-15T10:30:00Z",
  "payload":    { ... }
}
```

## Configuration

| Variable | Description | Default |
|---|---|---|
| `STREAM_NAME` | Kinesis stream name | `streamflow-events` |
| `RAW_BUCKET` | S3 bucket for raw NDJSON | required |
| `CURATED_BUCKET` | S3 bucket for Parquet | required |
| `DLQ_BUCKET` | S3 bucket for dead letters | required |
| `BATCH_SIZE` | Max records per Lambda batch | `100` |
| `SHARD_COUNT` | Kinesis shard count | `2` |
