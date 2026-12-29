# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F

RAW = "/Volumes/workspace/rp_landing/raw"
OPS = RAW + "/ops"
SOURCE_PATH = RAW + "/landing/planner_overrides"
SCHEMA_PATH = OPS + "/schemas/planner_overrides"
CHECKPOINT_PATH = OPS + "/chk/bronze_planner_overrides"

TARGET_TABLE = "workspace.rp_bronze.planner_overrides"

# COMMAND ----------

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

# COMMAND ----------

query = (
    stream.writeStream
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)

query.awaitTermination()


# COMMAND ----------


query.awaitTermination()

bronze_planner_overrides = spark.table(TARGET_TABLE)

print("Total planner override records:", bronze_planner_overrides.count())

# bronze_planner_overrides.show(5, truncate=False)

# bronze_planner_overrides.printSchema()
