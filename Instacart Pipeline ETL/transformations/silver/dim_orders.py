from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.expect_or_fail("order_id not null", "order_id IS NOT NULL")
@dp.expect_or_fail("user_id not null", "user_id IS NOT NULL")
@dp.table(
    name="instacart.silver.dim_orders",
    comment="Pedidos históricos (prior) con tipos casteados y nulos tratados",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def dim_orders():
    return (
        spark.readStream.table("instacart.bronze.orders")
        .select(
            F.col("order_id").cast("int"),
            F.col("user_id").cast("int"),
            F.col("order_number").cast("int"),
            F.col("order_dow").cast("int"),
            F.col("order_hour_of_day").cast("int"),
            F.col("days_since_prior_order").cast("int"),
        )
        .fillna(0, subset=["days_since_prior_order"])
    )