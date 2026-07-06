from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


@dp.materialized_view(
    name="instacart.gold.user_behavior",
    comment="Perfil de comportamiento de usuarios: frecuencia, tamaño de carrito y patrones temporales",
    cluster_by=["user_id"],
    table_properties={
        "quality": "gold",
        "layer": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def user_behavior():
    orders      = spark.read.table("instacart.silver.dim_orders")
    order_prods = spark.read.table("instacart.silver.fact_order_products")

    basket = (
        order_prods
        .groupBy("order_id")
        .agg(F.count("product_id").alias("basket_size"))
    )

    orders_enriched = orders.join(basket, on="order_id", how="left")

    hour_rank = (
        orders_enriched
        .groupBy("user_id", "order_hour_of_day")
        .agg(F.count("*").alias("cnt"))
        .withColumn("rn", F.row_number().over(
            Window.partitionBy("user_id").orderBy(F.desc("cnt"))
        ))
        .filter(F.col("rn") == 1)
        .select("user_id", F.col("order_hour_of_day").alias("peak_hour"))
    )

    dow_rank = (
        orders_enriched
        .groupBy("user_id", "order_dow")
        .agg(F.count("*").alias("cnt"))
        .withColumn("rn", F.row_number().over(
            Window.partitionBy("user_id").orderBy(F.desc("cnt"))
        ))
        .filter(F.col("rn") == 1)
        .select("user_id", F.col("order_dow").alias("peak_dow"))
    )

    user_agg = (
        orders_enriched
        .groupBy("user_id")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.avg("basket_size").alias("avg_basket_size"),
            F.avg("days_since_prior_order").alias("avg_days_between_orders"),
        )
    )

    return (
        user_agg
        .join(hour_rank, on="user_id", how="left")
        .join(dow_rank,  on="user_id", how="left")
        .select(
            "user_id",
            "total_orders",
            F.round("avg_basket_size", 2).alias("avg_basket_size"),
            F.round("avg_days_between_orders", 2).alias("avg_days_between_orders"),
            "peak_hour",
            "peak_dow",
        )
    )