from pyspark.sql import DataFrame

def write_df_to_hbase(df: DataFrame, cfg: dict):
    """Write a DataFrame to HBase using native Java APIs.

    cfg expects: namespace, table, column_family, rowkey, columns (list of {"column","qualifier"}),
    zookeeper_quorum, zookeeper_port, write_buffer_bytes.
    """
    spark = df.sparkSession
    sc = spark.sparkContext
    jvm = sc._jvm

    conf_dict = {
        "hbase.zookeeper.quorum": cfg["zookeeper_quorum"],
        "hbase.zookeeper.property.clientPort": str(cfg.get("zookeeper_port", 2181)),
        "mapreduce.outputformat.class": "org.apache.hadoop.hbase.mapreduce.TableOutputFormat",
        "mapreduce.job.output.key.class": "org.apache.hadoop.hbase.io.ImmutableBytesWritable",
        "mapreduce.job.output.value.class": "org.apache.hadoop.hbase.client.Mutation",
        "mapreduce.output.tablename": f"{cfg['namespace']}:{cfg['table']}",
        "hbase.client.write.buffer": str(cfg.get("write_buffer_bytes", 5_242_880)),
    }

    Bytes = jvm.org.apache.hadoop.hbase.util.Bytes
    ImmutableBytesWritable = jvm.org.apache.hadoop.hbase.io.ImmutableBytesWritable
    Put = jvm.org.apache.hadoop.hbase.client.Put

    column_family = Bytes.toBytes(cfg["column_family"])
    column_mappings = cfg.get("columns", [])
    rowkey_field = cfg.get("rowkey", "cust_id")

    def to_put(row):
        key = row[rowkey_field]
        if key is None:
            return None
        key_bytes = Bytes.toBytes(str(key))
        put = Put(key_bytes)
        for mapping in column_mappings:
            col = mapping["column"]
            qualifier = mapping.get("qualifier", col)
            value = row[col] if col in row and row[col] is not None else None
            if value is None:
                continue
            put.addColumn(column_family, Bytes.toBytes(str(qualifier)), Bytes.toBytes(str(value)))
        put.addColumn(column_family, Bytes.toBytes("dt"), Bytes.toBytes(str(row.get("dt"))))
        return (ImmutableBytesWritable(key_bytes), put)

    pair_rdd = df.rdd.map(to_put).filter(lambda x: x is not None)
    if pair_rdd.isEmpty():
        return
    pair_rdd.saveAsNewAPIHadoopDataset(conf=conf_dict)
