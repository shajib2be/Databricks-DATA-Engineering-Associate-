# Gold layer - business-ready revenue per customer and status.
# Materialized view: batch read of silver, recomputed incrementally each update.
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    comment="Revenue by customer and status",
)
def gold_customer_revenue():
    return (
        spark.read.table("silver_orders")
        .groupBy("customer_id", "status")
        .agg(F.round(F.sum("amount"), 2).alias("revenue"),
             F.count("*").alias("n_orders"))
    )
