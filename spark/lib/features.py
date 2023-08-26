from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window

def compute_customer_features(
    history_df: DataFrame,
    lookback_days: int = 30,
    recent_days: int = 7,
    label_horizon_days: int = 14,
    include_label: bool = False,
):
    """Create rolling features (R/F/M, visits, support) from a customer daily history DataFrame.

    `history_df` must contain: cust_id, dt (string or date), txns, units, revenue,
    avg_basket, site_visits, support_tickets, sentiment_avg.
    """
    df = history_df.withColumn("dt_date", F.to_date("dt"))
    order_window = Window.partitionBy("cust_id").orderBy("dt_date")
    lookback_window = order_window.rowsBetween(-(lookback_days - 1), 0)
    recent_window = order_window.rowsBetween(-(recent_days - 1), 0)

    features = (
        df.withColumn("rfm_freq_30d", F.sum("txns").over(lookback_window))
          .withColumn("rfm_monetary_30d", F.sum("revenue").over(lookback_window))
          .withColumn("units_30d", F.sum("units").over(lookback_window))
          .withColumn("visits_7d", F.sum("site_visits").over(recent_window))
          .withColumn("tickets_30d", F.sum("support_tickets").over(lookback_window))
          .withColumn("sentiment_30d", F.avg("sentiment_avg").over(lookback_window))
          .withColumn(
              "avg_basket",
              F.when(F.col("rfm_freq_30d") > 0,
                     F.col("rfm_monetary_30d") / F.col("rfm_freq_30d")).otherwise(F.lit(0.0)),
          )
          .withColumn(
              "rfm_recency",
              F.coalesce(
                  F.datediff(F.col("dt_date"), F.lag("dt_date").over(order_window)),
                  F.lit(lookback_days),
              ),
          )
    )

    if include_label:
        future_window = order_window.rowsBetween(1, label_horizon_days)
        features = (
            features.withColumn("future_revenue", F.sum("revenue").over(future_window))
                    .withColumn(
                        "churn_label",
                        F.when(F.col("future_revenue").isNull(), F.lit(None))
                         .when(F.col("future_revenue") <= 0, F.lit(1))
                         .otherwise(F.lit(0)),
                    )
                    .drop("future_revenue")
        )

    return features.drop("dt_date")
