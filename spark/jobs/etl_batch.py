#!/usr/bin/env python
import argparse
from pyspark.sql import SparkSession, functions as F
from spark.lib.utils import (
    load_config,
    with_dt,
    write_hive,
    enable_optimized_writes,
    table_exists,
)
from spark.lib.features import compute_customer_features


def build_spark(app_name: str, env: str):
    builder = SparkSession.builder.appName(app_name).enableHiveSupport()
    if env == "local":
        builder = builder.config("spark.sql.shuffle.partitions", "8")
    else:
        builder = (
            builder.config("spark.sql.shuffle.partitions", "400")
                   .config("spark.sql.adaptive.enabled", "true")
                   .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        )
    spark = builder.getOrCreate()
    enable_optimized_writes(spark)
    return spark


def clean_pos(df):
    return (
        df.withColumn("qty", F.col("qty").cast("int"))
          .withColumn("price", F.col("price").cast("double"))
          .filter((F.col("cust_id").isNotNull()) & (F.col("qty") > 0) & (F.col("price") > 0))
          .withColumn("ts", F.to_timestamp("ts"))
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="prod")
    parser.add_argument("--dt", required=True, help="YYYY-MM-DD partition date to process")
    parser.add_argument("--raw_base", default="s3://your-s3-bucket-raw")
    parser.add_argument("--lookback_days", type=int, default=30)
    parser.add_argument("--recent_days", type=int, default=7)
    args = parser.parse_args()

    cfg = load_config()
    spark = build_spark("retail-batch-etl", args.env)
    spark.sparkContext.setLogLevel("WARN")

    raw_root = args.raw_base.rstrip("/")
    pos_raw = spark.read.json(f"{raw_root}/pos_txn_raw/dt={args.dt}")
    click_raw = spark.read.json(f"{raw_root}/click_raw/dt={args.dt}")
    tickets_raw = spark.read.csv(f"{raw_root}/ticket_raw/dt={args.dt}", header=True)

    if pos_raw.rdd.isEmpty():
        raise RuntimeError(f"No POS transactions found for dt={args.dt}")

    pos = with_dt(clean_pos(pos_raw))
    click = (
        click_raw.withColumn("ts", F.to_timestamp("ts"))
                 .transform(with_dt)
                 .groupBy("cust_id", "dt")
                 .agg(F.count("*").alias("site_visits"))
    )
    tickets = (
        tickets_raw.withColumn("opened_ts", F.to_timestamp("opened_ts"))
                   .withColumn("sentiment", F.col("sentiment").cast("double"))
                   .transform(with_dt)
                   .groupBy("cust_id", "dt")
                   .agg(
                       F.count("*").alias("support_tickets"),
                       F.avg("sentiment").alias("sentiment_avg"),
                   )
    )

    silver_pos_tbl = cfg["tables"]["silver_pos"]
    write_hive(pos, silver_pos_tbl, partition_cols=["dt"], mode="overwrite")

    daily_base = (
        pos.groupBy("cust_id", "dt")
           .agg(
               F.countDistinct("txn_id").alias("txns"),
               F.sum("qty").alias("units"),
               F.sum(F.col("qty") * F.col("price")).alias("revenue"),
               (F.sum(F.col("qty") * F.col("price"))
                / F.greatest(F.countDistinct("txn_id"), F.lit(1))).alias("avg_basket"),
           )
    )

    gold = (
        daily_base.join(click, ["cust_id", "dt"], "left")
                  .join(tickets, ["cust_id", "dt"], "left")
                  .na.fill({"site_visits": 0, "support_tickets": 0, "sentiment_avg": 0.0})
    )

    gold_daily_tbl = cfg["tables"]["gold_daily"]
    write_hive(gold, gold_daily_tbl, partition_cols=["dt"], mode="overwrite")

    history_cols = ["cust_id", "dt", "txns", "units", "revenue",
                    "avg_basket", "site_visits", "support_tickets", "sentiment_avg"]
    history = gold.select(*history_cols)
    if table_exists(spark, gold_daily_tbl):
        existing = (
            spark.table(gold_daily_tbl)
                 .filter(F.col("dt") != args.dt)
                 .select(*history_cols)
        )
        history = history.unionByName(existing, allowMissingColumns=True)

    features_all = compute_customer_features(
        history,
        lookback_days=args.lookback_days,
        recent_days=args.recent_days,
        include_label=False,
    )

    current_features = (
        features_all.filter(F.col("dt") == args.dt)
                    .select(
                        "cust_id",
                        "dt",
                        "avg_basket",
                        "rfm_freq_30d",
                        "rfm_monetary_30d",
                        "units_30d",
                        "visits_7d",
                        "tickets_30d",
                        "sentiment_30d",
                        "rfm_recency",
                    )
    )

    write_hive(current_features, cfg["tables"]["features"], partition_cols=["dt"], mode="overwrite")

    print(f"ETL batch for dt={args.dt} completed with {current_features.count()} customer rows.")


if __name__ == "__main__":
    main()
