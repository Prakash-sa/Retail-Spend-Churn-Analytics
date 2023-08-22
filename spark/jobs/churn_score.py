#!/usr/bin/env python
import argparse
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.pipeline import PipelineModel
from spark.lib.utils import (
    load_config,
    enable_optimized_writes,
    table_exists,
    write_hive,
)
from spark.lib.features import compute_customer_features
from pyspark.sql.types import DoubleType


def build_spark(env: str):
    builder = SparkSession.builder.appName("churn-score").enableHiveSupport()
    if env != "local":
        builder = builder.config("spark.sql.shuffle.partitions", "400")
    spark = builder.getOrCreate()
    enable_optimized_writes(spark)
    return spark


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="prod")
    parser.add_argument("--model_path", required=True)
    parser.add_argument("--dt", required=True)
    parser.add_argument("--model_version", default=None)
    parser.add_argument("--features_table", default=None)
    parser.add_argument("--scores_table", default=None)
    parser.add_argument("--lookback_days", type=int, default=30)
    args = parser.parse_args()

    cfg = load_config()
    spark = build_spark(args.env)
    spark.sparkContext.setLogLevel("WARN")

    features_table = args.features_table or cfg["tables"]["features"]
    scores_table = args.scores_table or cfg["tables"]["scores"]
    gold_daily_tbl = cfg["tables"]["gold_daily"]

    if table_exists(spark, features_table):
        features = (
            spark.table(features_table)
                 .filter(F.col("dt") == args.dt)
        )
    else:
        if not table_exists(spark, gold_daily_tbl):
            raise RuntimeError("No curated history available to materialise features for scoring.")
        history = (
            spark.table(gold_daily_tbl)
                 .withColumn("dt", F.to_date("dt"))
                 .filter(F.col("dt") <= F.lit(args.dt))
        )
        features = compute_customer_features(
            history.select("cust_id", "dt", "txns", "units", "revenue",
                           "avg_basket", "site_visits", "support_tickets", "sentiment_avg"),
            lookback_days=args.lookback_days,
            include_label=False,
        ).filter(F.col("dt") == args.dt)
        features = features.withColumn("dt", F.date_format("dt", "yyyy-MM-dd"))

    if features.rdd.isEmpty():
        raise RuntimeError(f"No features found for scoring date dt={args.dt}")

    model_base = args.model_path.rstrip("/")
    model_location = f"{model_base}/dt={args.model_version or args.dt}"
    model = PipelineModel.load(model_location)
    scored = model.transform(features)

    extract_prob = F.udf(lambda v: float(v[1]) if hasattr(v, "__len__") and len(v) > 1 else float(v[0]), DoubleType())
    prob_col = extract_prob("probability")

    result = (
        scored.select(
            "cust_id",
            "dt",
            prob_col.alias("churn_score"),
            "avg_basket",
            "rfm_freq_30d",
            "rfm_monetary_30d",
            "units_30d",
            "visits_7d",
            "tickets_30d",
            "sentiment_30d",
            "rfm_recency",
        )
        .withColumn("risk_band",
                    F.when(F.col("churn_score") >= 0.8, F.lit("high"))
                     .when(F.col("churn_score") >= 0.5, F.lit("medium"))
                     .otherwise(F.lit("low")))
        .withColumn("model_version", F.lit(args.model_version or args.dt))
    )

    write_hive(result, scores_table, partition_cols=["dt"], mode="overwrite")
    print(f"Scored churn probabilities for dt={args.dt} into {scores_table}.")


if __name__ == "__main__":
    main()
