# ==============================================================================
# pipeline/bronze/aisles.py
#
# Ingesta de la tabla de pasillos desde S3.
# Archivo estático de carga única: aisles.csv (134 filas).
# ==============================================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F

S3_PATH = "s3://dbx-dataengineering-project/Instacart/aisles"


@dp.table(
    name="instacart.bronze.aisles",
    comment=(
        "Pasillos del supermercado. Carga única desde S3 (134 filas). "
        "Campos: aisle_id, aisle."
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
def bronze_aisles():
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