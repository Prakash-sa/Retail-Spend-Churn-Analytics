from fastapi import FastAPI, Query
import os
from typing import List
import boto3

app = FastAPI(title="Retail Features API")

ATHENA_DB = os.getenv("ATHENA_DB","retail_dw")
ATHENA_OUTPUT = os.getenv("ATHENA_OUTPUT","s3://your-query-results/")
client = boto3.client("athena", region_name=os.getenv("AWS_REGION","us-east-1"))

def athena(sql: str):
    q = client.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": ATHENA_DB},
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
    )
    qid = q["QueryExecutionId"]
    # naive: poll until finished (prod: use async + backoff)
    import time
    while True:
        s = client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
        if s in ("SUCCEEDED","FAILED","CANCELLED"): break
        time.sleep(1.0)
    if s != "SUCCEEDED": return []
    res = client.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    return [[c.get("VarCharValue","") for c in r["Data"]] for r in res][1:]

@app.get("/churn")
def churn(cust_id: str):
    rows = athena(f"SELECT churn_score FROM retail_gold_cust_scores WHERE cust_id = '{cust_id}' ORDER BY dt DESC LIMIT 1")
    return {"cust_id": cust_id, "churn_score": float(rows[0][0]) if rows else None}
