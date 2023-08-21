# HBase Feature Store (Sample)

This directory captures the layout we use when hydrating HBase from Spark jobs on EMR. The main production job lives at `spark/jobs/hbase_export.py`, which is orchestrated by Airflow after churn scoring completes.

### Local development
The local Docker stack does not launch an HBase container; instead we simulate the write path by materialising the curated features table in Hive/S3. To validate HBase transformations offline:
1. Run the batch ETL + churn scoring jobs (see project README).
2. Submit `spark/jobs/hbase_export.py --env local`; it will emit a parquet snapshot under `tmp/hbase_export/dt=<date>` (relative to the repo) instead of hitting HBase.

### Production pattern
On AWS EMR the Airflow DAG performs:
1. Submit churn score job (Spark on EMR Serverless).
2. Trigger the HBase export job, which reads `retail_gold.cust_scores` + `retail_gold.cust_features` and issues bulk puts via the HBase connector (configurable column mapping in `configs/application.yml`).
3. Run HBase snapshot export to S3 nightly for DR.

Tweak the scripts + schema samples to match your HBase deployment topology (table names, column families, TTLs).
