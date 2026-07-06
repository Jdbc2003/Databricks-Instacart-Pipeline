from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


@dp.table(
    name="instacart.gold.reorder_features_v2",
    comment="Feature set completo para el clasificador binario de reorden (LightGBM)",
    table_properties={
        "quality": "gold",
        "layer": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def reorder_features():
    fact = spark.read.table("instacart.silver.fact_order_products")
    orders = spark.read.table("instacart.silver.dim_orders")
    products = spark.read.table("instacart.silver.dim_products")

    fact_orders = fact.join(orders, on="order_id", how="left")

    user_total_orders = (
        orders
        .groupBy("user_id")
        .agg(F.countDistinct("order_id").alias("user_total_orders"))
    )

    w_user_product = Window.partitionBy("user_id", "product_id")

    features = (
        fact_orders
        .withColumn("user_product_reorder_rate",
                    F.avg("reordered").over(w_user_product))
        .withColumn("times_ordered",
                    F.count("product_id").over(w_user_product))
        .withColumn("avg_add_to_cart_position",
                    F.avg("add_to_cart_order").over(w_user_product))
        .withColumn("rn", F.row_number().over(
            Window.partitionBy("user_id").orderBy(F.desc("order_number"))
        ))
        .filter(F.col("rn") == 1)
        .join(user_total_orders, on="user_id", how="left")
        .select(
            "user_id",
            "product_id",
            F.round("user_product_reorder_rate", 4).alias("user_product_reorder_rate"),
            "times_ordered",
            F.round("avg_add_to_cart_position", 2).alias("avg_add_to_cart_position"),
            "user_total_orders",
            "days_since_prior_order",
            "order_dow",
            "order_hour_of_day",
            "reordered",
        )
    )

    return (
        features
        .join(products.select("product_id", "product_name", "aisle", "department"),
              on="product_id", how="left")
        .select(
            "user_id",
            "product_id",
            "product_name",
            "department",
            "aisle",
            "user_product_reorder_rate",
            "times_ordered",
            "avg_add_to_cart_position",
            "user_total_orders",
            "days_since_prior_order",
            "order_dow",
            "order_hour_of_day",
            "reordered",
        )
    )
    """
    Problema: De todos los productos en el historial de un usuario, 
              ¿cuáles comprará en su próxima orden?
    
    Estrategia (usando eval_set de Kaggle):
    - PRIOR (eval_set='prior'): Historial completo → calcular features
    - TRAIN (eval_set='train'): Orden objetivo → construir target
    - Candidatos: TODOS los (user_id, product_id) vistos en PRIOR
    - Target: Si el producto apareció en TRAIN → 1, sino → 0
    
    Esto replica el problema de producción: predecir próxima compra.
    Resultado esperado: ~13M filas, 6-11% positivos.
    """
    # 1. Leer tablas silver
    fact = spark.read.table("instacart.silver.fact_order_products")
    orders = spark.read.table("instacart.silver.dim_orders")
    products = spark.read.table("instacart.silver.dim_products")

    # 2. Join fact + orders para tener eval_set
    fact_orders = fact.join(orders, on="order_id", how="left")

    # 3. Separar PRIOR (historial) y TRAIN (target) por eval_set
    prior_data = fact_orders.filter(F.col("eval_set") == "prior")
    train_data = fact_orders.filter(F.col("eval_set") == "train")

    # 4. CANDIDATOS: Todos los (user_id, product_id) únicos vistos en PRIOR
    candidates = prior_data.select("user_id", "product_id").distinct()

    # 5. FEATURES sobre PRIOR: Comportamiento histórico por (user, product)
    prior_features = (
        prior_data
        .groupBy("user_id", "product_id")
        .agg(
            F.count("product_id").alias("times_ordered_before"),
            F.round(F.avg("add_to_cart_order"), 2).alias("avg_cart_position"),
            F.max("order_number").alias("last_order_number_bought"),
        )
    )

    # 6. USER STATS desde PRIOR: Total de órdenes por usuario
    user_total_orders = (
        prior_data
        .groupBy("user_id")
        .agg(F.max("order_number").alias("user_total_orders"))
    )

    # 7. FEATURES TEMPORALES desde TRAIN: Info de la orden que estamos prediciendo
    train_order_info = (
        train_data
        .groupBy("user_id")
        .agg(
            F.max("days_since_prior_order").alias("last_days_since_prior"),
            F.max("order_dow").alias("last_order_dow"),
            F.max("order_hour_of_day").alias("last_order_hour"),
        )
    )

    # 8. TARGET: Productos que SÍ aparecieron en TRAIN
    train_products = (
        train_data
        .select("user_id", "product_id")
        .distinct()
        .withColumn("reordered", F.lit(1))
    )

    # 9. CONSTRUIR DATASET: LEFT JOIN para marcar si producto apareció en TRAIN
    features = (
        candidates
        .join(prior_features, on=["user_id", "product_id"], how="left")
        .join(user_total_orders, on="user_id", how="left")
        .join(train_order_info, on="user_id", how="left")
        .join(train_products, on=["user_id", "product_id"], how="left")
        .fillna({"reordered": 0})  # Target: 0 si NO apareció en TRAIN
    )

    # 10. AGREGAR METADATA de productos y seleccionar columnas finales
    return (
        features
        .join(
            products.select("product_id", "product_name", "aisle", "department"),
            on="product_id",
            how="left"
        )
        .select(
            "user_id",
            "product_id",
            "product_name",
            "department",
            "aisle",
            "times_ordered_before",
            "avg_cart_position",
            "last_order_number_bought",
            "user_total_orders",
            "last_days_since_prior",
            "last_order_dow",
            "last_order_hour",
            "reordered",  # Target: 1 si apareció en TRAIN, 0 si no
        )
    )


