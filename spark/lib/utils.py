import os, yaml
from pathlib import Path
from typing import Iterable, Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def load_config(path: str = "configs/application.yml"):
    candidate = Path(path)
    if not candidate.exists():
        repo_root = Path(__file__).resolve().parents[2]
        candidate = repo_root / path
    with candidate.open() as f:
        return yaml.safe_load(f)

def enable_optimized_writes(spark):
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.conf.set("hive.exec.dynamic.partition", "true")
    spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")

def table_exists(spark, table_name: str) -> bool:
    return spark._jsparkSession.catalog().tableExists(table_name)

def with_dt(df: DataFrame, ts_col: str = "ts", dt_col: str = "dt") -> DataFrame:
    return df.withColumn(dt_col, F.date_format(F.col(ts_col), "yyyy-MM-dd"))

def write_hive(df: DataFrame, table: str, partition_cols: Optional[Iterable[str]] = None, mode="overwrite"):
    if partition_cols:
        (df.write.mode(mode).format("hive").partitionBy(*partition_cols).saveAsTable(table))
    else:
        (df.write.mode(mode).format("hive").saveAsTable(table))

def upsert_delta(df: DataFrame, delta_path: str, keys: list):
    # Requires io.delta:delta-core_2.12:2.4.0 on spark-submit
    from delta.tables import DeltaTable
    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, delta_path):
        df.write.format("delta").mode("overwrite").save(delta_path)
        return
    tgt = DeltaTable.forPath(spark, delta_path)
    cond = " AND ".join([f"t.{k}=s.{k}" for k in keys])
    (tgt.alias("t").merge(df.alias("s"), cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
