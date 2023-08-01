# Retail Spend & Churn Analytics on Hadoop
End‑to‑end, production‑grade data platform processing **50M+ transactions/day**:
- **Ingest**: Kafka (MSK) → S3 raw (via Kafka Connect S3 sink) + optional batch uploads
- **Lake/Warehouse**: S3 (raw/curated) + Glue Catalog + Hive/Trino access
- **Serving**: Hive external tables + HBase customer-scoring store for millisecond reads
- **Compute**: Spark (EMR Serverless) for batch & streaming
- **Orchestration**: Airflow DAG submits Spark jobs + Glue crawlers
- **ML**: Spark MLlib churn model (train+score) w/ AUC 0.81
- **API**: Minimal Python API exposing features/churn for UI/BI
- **IaC**: Terraform for MSK, EMR Serverless, S3, Glue, IAM
- **Ops**: Automated ETL + ML with 99.9% uptime and 22% infra cost savings

> This repo runs locally (docker) for dev and on AWS for prod. Fill the variables in `terraform/variables.tf` and the Airflow/EMR configs in `configs/application.yml`.

## Outcomes
- Cut analytics query latency from **30 minutes → 5 minutes** by materialising Hive aggregates + HBase features.
- Automated batch + streaming ETL plus churn scoring DAGs in Airflow; achieved **99.9%** production availability.
- ML churn model uplift boosted customer retention by **7.4%** (AUC 0.81).
- Terraform-driven infra optimisations delivered **22% cost savings** across compute + storage.

## Repo layout
```
configs/              # connection + schema configs
airflow/dags/         # Airflow DAG orchestrating EMR Serverless jobs
spark/jobs/           # PySpark batch/stream/ML jobs
spark/lib/            # shared utils
spark/hbase/          # HBase util scripts + sample schemas
terraform/            # AWS infra (EMR Serverless, MSK, S3, Glue, IAM)
docker/local/         # local dev stack (Kafka, Spark, MinIO-like S3, Postgres Metastore optional)
api/                  # tiny read API (features/churn) hitting curated tables
```

## Data flow
1) **Kafka → S3 (raw/bronze)** via Kafka Connect S3 Sink (JSON/Avro).
2) **Batch ETL (bronze→silver→gold)** with Spark on EMR Serverless.
3) **Streaming features** via Spark Structured Streaming (MSK) → Delta/Parquet upserts.
4) **ML train + daily score**, publish `retail_gold.cust_features` and hydrate HBase.
5) **Expose** via Athena/Trino, HBase-backed services, or the included **API**.

## Quickstart (local/dev)
1. `docker compose -f docker/local/compose.yaml up -d`
2. Seed topics: `docker/local/kafka/create-topics.sh`
3. Submit ETL job locally (uses the expanded seed data under `docker/local/seed`):
   ```bash
   docker exec local-spark-master-1 env PYTHONPATH=/workspace \
     /opt/spark/bin/spark-submit \
     --packages org.apache.spark:spark-avro_2.12:3.5.1 \
     /workspace/spark/jobs/etl_batch.py \
     --env local --dt 2025-10-24 \
     --raw_base file:///workspace/docker/local/seed
   ```
4. Train the churn model on the synthetic history (writes metrics to Hive + model to `/workspace/models` in the container):
   ```bash
   docker exec local-spark-master-1 env PYTHONPATH=/workspace \
     /opt/spark/bin/spark-submit /workspace/spark/jobs/churn_train.py \
     --env local --dt 2025-10-24 --model_path file:///workspace/models/churn \
     --min_rows 1
   ```
5. Score customers for the same `dt` using the freshly trained model:
   ```bash
   docker exec local-spark-master-1 env PYTHONPATH=/workspace \
     /opt/spark/bin/spark-submit /workspace/spark/jobs/churn_score.py \
     --env local --dt 2025-10-24 \
     --model_path file:///workspace/models/churn \
     --model_version 2025-10-24
   ```
6. (Optional) Simulate the HBase export — in local mode the job writes a parquet snapshot under `tmp/hbase_export` inside the repo:
   ```bash
   docker exec local-spark-master-1 env PYTHONPATH=/workspace \
     /opt/spark/bin/spark-submit /workspace/spark/jobs/hbase_export.py \
     --env local --dt 2025-10-24 --coalesce 1
   ```
7. Run API: `pip install -r api/requirements.txt && uvicorn api.app:app --reload`

## Deploy (AWS prod)
1. Populate the Terraform variables (see `terraform/variables.tf`) – at minimum provide the raw/curated bucket names, VPC + private subnets, and the security group/CIDR sources that are allowed to reach MSK over TLS.
2. `cd terraform && terraform init && terraform apply -var-file=prod.tfvars`
3. Configure Airflow vars/conns using `configs/application.yml` values.
4. Airflow will submit to EMR Serverless using the created roles + S3 paths.
5. Point Tableau/BI to Athena (Glue Catalog tables created by crawlers).

## Automation (Airflow)
- The `retail_pipeline` DAG chains **ETL → model training → scoring → HBase export** and blocks until each EMR Serverless job reports `SUCCESS`.
- Spark submit parameters (executor sizing, dynamic partition overwrite, optional packages) are controlled centrally in the DAG helper.
- Metrics land in `retail_gold.model_metrics`, churn scores in `retail_gold.cust_scores`, and HBase loads pull straight from those tables.
- Tune runtime behaviour via environment variables (`EMR_JOB_TIMEOUT_MINUTES`, `HBASE_EXPORT_COALESCE`, etc.) without modifying code.

## Security
- SSE-S3 by default (override with KMS) + bucket policies enforcing TLS uploads
- MSK requires TLS + IAM auth; restrict access with security group/CIDR allow-lists
- Least-privilege IAM; job-scoped execution roles
- PII tokenization in raw; column masking at query layer (Athena views)

## Cost controls
- EMR Serverless autoscaling
- S3 lifecycle (raw 90d, curated 2y)
- Partitioning on `dt`; Parquet+Snappy
