# ==============================================================================
# pipeline/bronze/orders.py
#
# Ingesta streaming de los archivos de órdenes desde S3.
# Auto Loader detecta los archivos en orden de subida (timestamp S3):
#   T1 → orders_1.csv  (~3.2M filas, prior)
#   T2 → orders_2.csv  (~131K  filas, train)
#   T3 → orders_3.csv  (~75K   filas, test)
#
# maxFilesPerTrigger=1 garantiza que cada archivo se procesa como micro-batch
# independiente, simulando la llegada progresiva de datos en producción.
# ==============================================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F

S3_PATH = "s3://dbx-dataengineering-project/Instacart/orders/"


@dp.table(
    name="instacart.bronze.orders",
    comment=(
        "Órdenes crudas ingestadas desde S3 via Auto Loader. "
        "Contiene los tres lotes: prior (orders_1), train (orders_2) y test (orders_3). "
        "El campo eval_set identifica el lote de origen."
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
def bronze_orders():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        # Un archivo por trigger: orders_1 → orders_2 → orders_3
        .option("cloudFiles.maxFilesPerTrigger", "1")
        .load(S3_PATH)
        # Columnas de auditoría obligatorias en Bronze
        .withColumn("file_name", F.col("_metadata.file_path"))
        .withColumn("ingest_datetime", F.current_timestamp())
    )