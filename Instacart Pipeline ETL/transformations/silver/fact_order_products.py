from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.expect_or_fail("order_id not null", "order_id IS NOT NULL")
@dp.expect_or_drop("product_id not null", "product_id IS NOT NULL")
@dp.table(
    name="instacart.silver.fact_order_products",
    comment="Productos de pedidos históricos (prior) con tipos casteados",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def fact_order_products():
    return (
        spark.readStream.table("instacart.bronze.order_products")
        .select(
            F.col("order_id").cast("int"),
            F.col("product_id").cast("int"),
            F.col("add_to_cart_order").cast("int"),
            F.col("reordered").cast("int"),
        )
    )