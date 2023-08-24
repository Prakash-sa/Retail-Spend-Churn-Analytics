#!/usr/bin/env python
import argparse
from pyspark.sql import SparkSession, functions as F
from spark.lib.utils import load_config, upsert_delta

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--env", default="prod")
    p.add_argument("--checkpoint", required=True)
    p.add_argument("--delta_out", required=True)  # s3 path for delta table with features
    args = p.parse_args()
    cfg = load_config()

    spark = (SparkSession.builder.appName("retail-stream-features")
             .config("spark.sql.shuffle.partitions","200")
             .getOrCreate())

    kafka = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg["kafka"]["bootstrap_servers"])
        .option("subscribe", cfg["kafka"]["topic_pos"] + "," + cfg["kafka"]["topic_click"])
        .option("startingOffsets","latest").load())

    # Route per topic
    pos = (kafka.filter(F.col("topic")==cfg["kafka"]["topic_pos"])
        .selectExpr("CAST(value AS STRING) AS v")
        .select(F.from_json("v", "txn_id string,cust_id string,ts string,sku string,qty int,price double").alias("j"))
        .select("j.*").withColumn("ts", F.to_timestamp("ts")))

    # 15-min sliding aggregates per customer
    agg = (pos.withWatermark("ts","30 minutes")
      .groupBy(F.window("ts","15 minutes","5 minutes"), F.col("cust_id"))
      .agg(F.count("*").alias("txns_15m"),
           F.sum(F.col("qty")*F.col("price")).alias("rev_15m"),
           F.max("ts").alias("last_seen"))
      .select("cust_id","txns_15m","rev_15m","last_seen"))

    def foreach_batch(df, epoch):
        # Add primary key and upsert into Delta table at args.delta_out
        upsert_delta(df, args.delta_out, keys=["cust_id"])

    q = (agg.writeStream.outputMode("update")
         .option("checkpointLocation", args.checkpoint)
         .foreachBatch(foreach_batch)
         .start())
    q.awaitTermination()

if __name__ == "__main__":
    main()
