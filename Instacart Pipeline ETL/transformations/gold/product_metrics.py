from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="instacart.gold.product_metrics",
    comment="Métricas de productos: tasa de reorden, volumen y posición en carrito",
    cluster_by=["product_id"],
    table_properties={
        "quality": "gold",
        "layer": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def product_metrics():
    fact = spark.read.table("instacart.silver.fact_order_products")
    dim  = spark.read.table("instacart.silver.dim_products")

    metrics = (
        fact.groupBy("product_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.avg("reordered").alias("reorder_rate"),
            F.avg("add_to_cart_order").alias("avg_cart_position"),
        )
    )

    return (
        metrics
        .join(dim, on="product_id", how="left")
        .select(
            "product_id",
            "product_name",
            "department",
            "aisle",
            "total_orders",
            F.round("reorder_rate", 4).alias("reorder_rate"),
            F.round("avg_cart_position", 2).alias("avg_cart_position"),
        )
    )