# ==============================================================================
# pipeline/bronze/order_products.py
#
# Ingesta streaming de los archivos de productos por orden desde S3.
# Auto Loader detecta los archivos en orden de subida (timestamp S3):
#   T1 → order_products_1.csv  (32.4M filas, prior) ← contiene el TARGET ML: reordered
#   T2 → order_products_2.csv  ( 1.4M filas, train)
#
# maxFilesPerTrigger=1 garantiza procesamiento secuencial sin mezclar lotes.
# ==============================================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F

S3_PATH = "s3://dbx-dataengineering-project/Instacart/order_products/"


@dp.table(
    name="instacart.bronze.order_products",
    comment=(
        "Productos por orden crudos ingestados desde S3 via Auto Loader. "
        "Contiene dos lotes: prior (order_products_1, 32.4M filas) y train (order_products_2, 1.4M filas). "
        "El campo reordered es el TARGET del modelo ML de predicción de reorden."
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
def bronze_order_products():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        # Un archivo por trigger: order_products_1 → order_products_2
        .option("cloudFiles.maxFilesPerTrigger", "1")
        .load(S3_PATH)
        # Columnas de auditoría obligatorias en Bronze
        .withColumn("file_name", F.col("_metadata.file_path"))
        .withColumn("ingest_datetime", F.current_timestamp())
    )