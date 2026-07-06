# ==============================================================================
# pipeline/bronze/products.py
#
# Ingesta del catálogo de productos desde S3.
# Archivo estático de carga única: products.csv (49K filas).
# Se usa readStream con cloudFiles de todas formas para mantener consistencia
# con el pipeline declarativo, pero al ser un único archivo no hay
# ingesta incremental real.
# ==============================================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F

S3_PATH = "s3://dbx-dataengineering-project/Instacart/products/"


@dp.table(
    name="instacart.bronze.products",
    comment=(
        "Catálogo de productos. Carga única desde S3 (49K filas). "
        "Campos: product_id, product_name, aisle_id, department_id."
    ),
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "csv",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def bronze_products():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.maxFilesPerTrigger", "100")
        .load(S3_PATH)
        .withColumn("file_name", F.col("_metadata.file_path"))
        .withColumn("ingest_datetime", F.current_timestamp())
    )