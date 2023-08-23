#!/usr/bin/env python
import argparse
from pyspark.sql import SparkSession, functions as F
from spark.lib.utils import load_config, enable_optimized_writes, table_exists
from spark.lib.hbase import write_df_to_hbase


def build_spark(env: str):
    builder = SparkSession.builder.appName("hbase-export").enableHiveSupport()
    if env != "local":
        builder = builder.config("spark.sql.shuffle.partitions", "200")
    spark = builder.getOrCreate()
    enable_optimized_writes(spark)
    return spark


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="prod")
    parser.add_argument("--dt", required=True)
    parser.add_argument("--features_table", default=None)
    parser.add_argument("--scores_table", default=None)
    parser.add_argument("--coalesce", type=int, default=40)
    args = parser.parse_args()

    cfg = load_config()
    spark = build_spark(args.env)
    spark.sparkContext.setLogLevel("WARN")

    features_table = args.features_table or cfg["tables"]["features"]
    scores_table = args.scores_table or cfg["tables"]["scores"]

    if not table_exists(spark, scores_table):
        raise RuntimeError(f"Scores table '{scores_table}' not found.")

    scores = (
        spark.table(scores_table)
             .filter(F.col("dt") == args.dt)
    )
    if scores.rdd.isEmpty():
        raise RuntimeError(f"No churn scores available for dt={args.dt}")

    dataset = scores.select(
        "cust_id",
        "dt",
        "churn_score",
        "risk_band",
        "model_version",
        "avg_basket",
        "rfm_freq_30d",
        "rfm_monetary_30d",
        "units_30d",
        "visits_7d",
        "tickets_30d",
        "sentiment_30d",
        "rfm_recency",
    )

    dataset = dataset.fillna(
        {
            "avg_basket": 0.0,
            "rfm_freq_30d": 0.0,
            "rfm_monetary_30d": 0.0,
            "units_30d": 0.0,
            "visits_7d": 0.0,
            "tickets_30d": 0.0,
            "sentiment_30d": 0.0,
            "rfm_recency": 999,
        }
    )

    if args.env == "local":
        local_path = cfg["hbase"].get("local_export_path", "file:///tmp/hbase_export")
        (
            dataset.coalesce(min(args.coalesce, dataset.rdd.getNumPartitions()))
                   .write.mode("overwrite")
                   .parquet(f"{local_path}/dt={args.dt}")
        )
        print(f"Local export complete at {local_path}/dt={args.dt}")
        return

    dataset_to_write = dataset.coalesce(args.coalesce)
    write_df_to_hbase(dataset_to_write, cfg["hbase"])
    print(f"Upserted churn features for dt={args.dt} into HBase {cfg['hbase']['namespace']}:{cfg['hbase']['table']}")


if __name__ == "__main__":
    main()
