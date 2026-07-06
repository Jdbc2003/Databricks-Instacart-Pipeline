from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="instacart.gold.order_timing_agg",
    comment="Agregación de pedidos por hora y día de semana — base para heatmap",
    cluster_by=["order_hour_of_day"],
    table_properties={
        "quality": "gold",
        "layer": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def order_timing_agg():
    return (
        spark.read.table("instacart.silver.dim_orders")
        .groupBy("order_hour_of_day", "order_dow")
        .agg(F.count("order_id").alias("total_orders"))
        .select(
            "order_hour_of_day",
            "order_dow",
            "total_orders",
        )
    )