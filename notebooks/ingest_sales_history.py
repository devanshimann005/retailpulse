# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///

from pyspark.sql import functions as F
RAW = "/Volumes/workspace/rp_landing/raw"
OPS = RAW + "/ops"

SOURCE_PATH = RAW + "/landing/sales_history"
SCHEMA_PATH = OPS + "/schemas/sales_history"
CHECKPOINT_PATH = OPS + "/chk/bronze_sales_history"

TARGET_TABLE = "workspace.rp_bronze.sales_history"




# COMMAND ----------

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


# COMMAND ----------

query = (
    stream.writeStream
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)
query.awaitTermination()

# COMMAND ----------


bronze_sales_history = spark.table(TARGET_TABLE)

print("Total sales history records:", bronze_sales_history.count())

bronze_sales_history.select(
    "_source_file",
    "_ingest_ts"
).show(5, truncate=False)
bronze_sales_history.printSchema()
