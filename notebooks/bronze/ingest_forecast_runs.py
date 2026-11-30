# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F
RAW = "/Volumes/workspace/rp_landing/raw"
OPS = RAW + "/ops"

SOURCE_PATH = RAW + "/landing/forecast_runs"
SCHEMA_PATH = OPS + "/schemas/forecast_runs"
CHECKPOINT_PATH = OPS + "/chk/bronze_forecast_runs"

# COMMAND ----------

TARGET_TABLE = "workspace.rp_bronze.forecast_runs"
stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.maxFilesPerTrigger", "50")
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


# COMMAND ----------


query.awaitTermination()

# COMMAND ----------

bronze_forecast_runs = spark.table(TARGET_TABLE)


print("Total forecast records:", bronze_forecast_runs.count())
bronze_forecast_runs.show(5, truncate=False)

bronze_forecast_runs.printSchema()