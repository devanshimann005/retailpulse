
from pyspark.sql import functions as F

RAW = "/Volumes/workspace/rp_landing/raw"
OPS = RAW + "/ops"
SOURCE_PATH = RAW + "/landing/sales_daily"
SCHEMA_PATH = OPS + "/schemas/sales"
CHECKPOINT_PATH = OPS + "/chk/bronze_sales"

TARGET_TABLE = "workspace.rp_bronze.sales"

stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH)
    .option("cloudFiles.inferColumnTypes", "true")
    .load(SOURCE_PATH)
    .select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingest_ts")
    )
)
query = (
    stream.writeStream
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)
query.awaitTermination()
bronze_sales = spark.table(TARGET_TABLE)
print("Total sales records:", bronze_sales.count())
bronze_sales.select(
    "_source_file",
    "_ingest_ts"
).show(5, truncate=False)
