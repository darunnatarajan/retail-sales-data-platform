# Retail Sales Data Platform on AWS

A serverless data platform with two paths into one S3 data lake:

- **Batch (daily):** sales CSV → Glue ETL (clean → Parquet) → Glue Crawler → Athena quality check → SNS,
  orchestrated by **Step Functions** and started by **EventBridge Scheduler**.
- **Streaming (live):** order events → **Kinesis Data Streams** → **Lambda** (validate, enrich, alert)
  → **Data Firehose** → S3, queryable in Athena about 1–2 minutes after the event.

Both are visualised in **QuickSight**. The full explanation, architecture diagram and start-to-finish
steps are in [docs/index.html](docs/index.html) (open it in a browser). `docs/project-overview.html`
is the same page in the format used for the published claude.ai artifact.

## Folder layout

| Path | What it is |
|---|---|
| `data/generate_sales_data.py` | Creates `data/sales.csv` (5,000 orders for 2025, plus deliberately dirty rows) |
| `glue/sales_etl.py` | Glue PySpark job: CSV → cleaned, partitioned Parquet |
| `stepfunctions/sales_pipeline.asl.json` | Batch workflow definition (Amazon States Language) |
| `streaming/producer.py` | Sends simulated live order events to Kinesis |
| `streaming/processor/app.py` | Lambda stream processor |
| `infra/template.yaml` | CloudFormation: all 19 resources |
| `scripts/deploy.sh` | Packages code, deploys the stack, uploads the CSV |
| `scripts/run_pipeline.sh` | Starts one batch pipeline run and waits for the result |
| `scripts/cleanup.sh` | Empties the buckets and deletes everything |
| `docs/demo-script.html` | Presenter run sheet for the live demo (what to open, run, say and expect at each step) |
| `docs/starter-guide.html` | How to start and work on the project: what happens in VS Code vs the AWS console. Standalone copy: `Retail Sales Starter Guide.html` |
| `docs/console-map.html` | Clickable flow map: each box opens that service in the AWS console. Not in the public repo, because its links contain the AWS account ID. |

## Run it (Git Bash, region us-east-1)

```bash
pip install -r requirements.txt
bash scripts/deploy.sh                                   # ~4 min
bash scripts/run_pipeline.sh                             # batch, ~4-6 min
python streaming/producer.py --rate 5 --duration 180     # streaming
```

## Clean up

```bash
bash scripts/cleanup.sh
```

The Kinesis shard costs about $0.36 a day while the stack exists, so clean up after the demo.
QuickSight datasets, dashboards and the subscription are not part of the stack.
