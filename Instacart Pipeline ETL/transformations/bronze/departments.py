# ==============================================================================
# pipeline/bronze/departments.py
#
# Ingesta de la tabla de departamentos desde S3.
# Archivo estático de carga única: departments.csv (21 filas).
# ==============================================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F

S3_PATH = "s3://dbx-dataengineering-project/Instacart/departments"


@dp.table(
    name="instacart.bronze.departments",
    comment=(
        "Departamentos del supermercado. Carga única desde S3 (21 filas). "
        "Campos: department_id, department."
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
def bronze_departments():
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