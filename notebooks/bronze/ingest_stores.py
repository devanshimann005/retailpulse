# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F


RAW = "/Volumes/workspace/rp_landing/raw"
OPS = RAW + "/ops"

SOURCE_PATH = RAW + "/landing/stores"
SCHEMA_PATH = OPS + "/schemas/stores"
CHECKPOINT_PATH = OPS + "/chk/bronze_stores"

TARGET_TABLE = "workspace.rp_bronze.stores"

# dbutils.fs.mkdirs(SCHEMA_PATH)
# dbutils.fs.mkdirs(CHECKPOINT_PATH)
# display(dbutils.fs.ls(SOURCE_PATH))
stream=(spark.readStream.format("cloudFiles")
        .option("cloudFiles.format","csv")
        .option("cloudFiles.schemaLocation",SCHEMA_PATH)
        .option("cloudFiles.inferColumnTypes","true")
        .load(SOURCE_PATH)
        .select("*",F.col("_metadata.file_path").alias("_source_file"),F.current_timestamp().alias("_ingest_ts")))
query=(stream.writeStream.option("checkpointLocation",CHECKPOINT_PATH).trigger(availableNow=True).toTable(TARGET_TABLE))
query.awaitTermination()

# COMMAND ----------

bronze_stores = spark.table(TARGET_TABLE)

# COMMAND ----------

print("Total records:", bronze_stores.count())

bronze_stores.select(
    "store_id",
    "_source_file",
    "_ingest_ts"
).show(5, truncate=False)
