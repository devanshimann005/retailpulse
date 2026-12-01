

from pyspark.sql import functions as F
RAW = "/Volumes/workspace/rp_landing/raw"
OPS = RAW + "/ops"
SOURCE_PATH = RAW + "/landing/products"
SCHEMA_PATH = OPS + "/schemas/products"
CHECKPOINT_PATH = OPS + "/chk/bronze_products"
TARGET_TABLE = "workspace.rp_bronze.products"
stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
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

bronze_products = spark.table(TARGET_TABLE)

print("Total product records:", bronze_products.count())

bronze_products.select(
    "_source_file",
    "_ingest_ts"
).show(5, truncate=False)
