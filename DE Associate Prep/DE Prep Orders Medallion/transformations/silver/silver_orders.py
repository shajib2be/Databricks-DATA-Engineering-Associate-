# Silver layer - typed, validated orders streamed from bronze.
# Expectations: drop rows with a missing order_id or non-positive amount;
# record (but keep) rows with an unexpected status.
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    comment="Validated, typed orders",
)
@dp.expect_or_drop("order id present", "order_id IS NOT NULL")
@dp.expect_or_drop("positive amount", "amount > 0")
@dp.expect("known status", "status IN ('shipped', 'processing', 'returned')")
def silver_orders():
    return (
        spark.readStream.table("bronze_orders")
        .withColumn("amount", F.col("amount").cast("decimal(10,2)"))
    )
