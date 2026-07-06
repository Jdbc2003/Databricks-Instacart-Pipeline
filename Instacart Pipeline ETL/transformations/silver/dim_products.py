from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.expect_or_fail("product_id not null", "product_id IS NOT NULL")
@dp.materialized_view(
    name="instacart.silver.dim_products",
    comment="Catálogo de productos enriquecido con aisle y department",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def dim_products():
    products = spark.read.table("instacart.bronze.products").select(
        F.col("product_id").cast("int"),
        F.col("product_name").cast("string"),
        F.col("aisle_id").cast("int"),
        F.col("department_id").cast("int"),
    )

    aisles = spark.read.table("instacart.bronze.aisles").select(
        F.col("aisle_id").cast("int"),
        F.col("aisle").cast("string"),
    )

    departments = spark.read.table("instacart.bronze.departments").select(
        F.col("department_id").cast("int"),
        F.col("department").cast("string"),
    )

    return (
        products
        .join(aisles, on="aisle_id", how="left")
        .join(departments, on="department_id", how="left")
        .select(
            "product_id",
            "product_name",
            "aisle_id",
            "aisle",
            "department_id",
            "department",
        )
    )