from datetime import datetime, timedelta
import os
import time
import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator

APP_ID = os.environ.get("EMR_SERVERLESS_APP_ID", "YOUR-APP-ID")
JOB_ROLE = os.environ.get("EMR_SERVERLESS_JOB_ROLE", "arn:aws:iam::123:role/emr-job")
S3_CODE = os.environ.get("S3_CODE_BUCKET", "s3://your-bucket/code")
S3_RAW = os.environ.get("S3_RAW_BUCKET", "s3://your-raw-bucket")
MODEL_PREFIX = os.environ.get("S3_MODEL_PREFIX", f"{S3_CODE}/models/churn")
REGION = os.environ.get("AWS_REGION", "us-east-1")
POLL_SECONDS = int(os.environ.get("EMR_JOB_POLL_SECONDS", "60"))
TIMEOUT_MINUTES = int(os.environ.get("EMR_JOB_TIMEOUT_MINUTES", "180"))
HBASE_COALESCE = int(os.environ.get("HBASE_EXPORT_COALESCE", "200"))

def _spark_params(extra_conf=None, packages=None):
    params = ["--conf spark.sql.sources.partitionOverwriteMode=dynamic"]
    conf = extra_conf or {}
    for k, v in conf.items():
        params.append(f"--conf {k}={v}")
    if packages:
        params.append(f"--packages {','.join(packages)}")
    return " ".join(params)

def _wait_for_completion(client, job_run_id, timeout_minutes):
    deadline = time.time() + timeout_minutes * 60
    while True:
        job = client.get_job_run(applicationId=APP_ID, jobRunId=job_run_id)["jobRun"]
        state = job["state"]
        if state == "SUCCESS":
            return
        if state in ("FAILED", "CANCELLED", "CANCELLING"):
            details = job.get("stateDetails", "")
            raise RuntimeError(f"EMR Serverless job {job_run_id} ended in {state}: {details}")
        if time.time() > deadline:
            raise TimeoutError(f"EMR Serverless job {job_run_id} exceeded timeout {timeout_minutes} minutes.")
        time.sleep(POLL_SECONDS)

def run_emr_job(job_name, entry, args, spark_conf=None, packages=None):
    client = boto3.client("emr-serverless", region_name=REGION)
    spark_params = _spark_params(spark_conf, packages)
    response = client.start_job_run(
        applicationId=APP_ID,
        executionRoleArn=JOB_ROLE,
        jobDriver={
            "sparkSubmit": {
                "entryPoint": f"{S3_CODE}/spark/jobs/{entry}",
                "entryPointArguments": args,
                "sparkSubmitParameters": spark_params,
            }
        },
        configurationOverrides={
            "monitoringConfiguration": {
                "s3MonitoringConfiguration": {"logUri": f"{S3_CODE}/logs/"}
            }
        },
        name=job_name,
    )
    job_run_id = response["jobRunId"]
    _wait_for_completion(client, job_run_id, TIMEOUT_MINUTES)
    return job_run_id

def etl_callable(ds, **_):
    run_emr_job(
        "etl-batch",
        "etl_batch.py",
        ["--dt", ds, "--env", "prod", "--raw_base", S3_RAW],
        spark_conf={"spark.executor.instances": "20", "spark.executor.memory": "8g"},
    )


def churn_train_callable(ds, **_):
    run_emr_job(
        "churn-train",
        "churn_train.py",
        ["--dt", ds, "--env", "prod", "--model_path", MODEL_PREFIX],
        spark_conf={"spark.executor.instances": "18", "spark.executor.memory": "6g"},
    )


def churn_score_callable(ds, **_):
    run_emr_job(
        "churn-score",
        "churn_score.py",
        [
            "--dt", ds,
            "--env", "prod",
            "--model_path", MODEL_PREFIX,
            "--model_version", ds,
        ],
        spark_conf={"spark.executor.instances": "12", "spark.executor.memory": "4g"},
    )


def hbase_export_callable(ds, **_):
    run_emr_job(
        "hbase-export",
        "hbase_export.py",
        ["--dt", ds, "--env", "prod", "--coalesce", str(HBASE_COALESCE)],
        spark_conf={"spark.executor.instances": "8", "spark.executor.memory": "4g"},
    )


default_args = {"owner": "data", "retries": 1, "retry_delay": timedelta(minutes=10)}

with DAG(
    "retail_pipeline",
    default_args=default_args,
    schedule="0 3 * * *",
    start_date=datetime(2025, 10, 1),
    catchup=True,
    max_active_runs=1,
) as dag:

    etl = PythonOperator(task_id="etl_batch", python_callable=etl_callable)
    train = PythonOperator(task_id="churn_train", python_callable=churn_train_callable)
    score = PythonOperator(task_id="churn_score", python_callable=churn_score_callable)
    export_hbase = PythonOperator(task_id="hbase_export", python_callable=hbase_export_callable)

    etl >> train >> score >> export_hbase
