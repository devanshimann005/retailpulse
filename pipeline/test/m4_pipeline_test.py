# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM workspace.rp_bronze.sales)   AS m1_bronze,
# MAGIC   (SELECT COUNT(*) FROM workspace.rp_bronze.sales_p) AS m4_bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT dq_reason, COUNT(DISTINCT sale_id) AS sale_ids, COUNT(*) AS rows
# MAGIC FROM workspace.rp_silver.sales_quarantine
# MAGIC GROUP BY dq_reason;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM workspace.rp_silver.sales)   AS m2_silver,
# MAGIC   (SELECT COUNT(*) FROM workspace.rp_silver.sales_p) AS m4_silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*)      FROM workspace.rp_silver.sales)   AS m2_rows,
# MAGIC   (SELECT COUNT(*)      FROM workspace.rp_silver.sales_p) AS m4_rows,
# MAGIC   (SELECT SUM(quantity) FROM workspace.rp_silver.sales)   AS m2_units,
# MAGIC   (SELECT SUM(quantity) FROM workspace.rp_silver.sales_p) AS m4_units;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM workspace.rp_silver.dim_store)   AS m3_versions,
# MAGIC   (SELECT COUNT(*) FROM workspace.rp_silver.dim_store_p) AS m4_versions;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT timestamp, event_type, message
# MAGIC FROM event_log('87be19d6-b46e-4c67-b8ba-d0041e4ea221')
# MAGIC ORDER BY timestamp DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.rp_silver.m4_expectation_metrics AS
# MAGIC SELECT
# MAGIC   e.dataset,
# MAGIC   e.name                AS expectation,
# MAGIC   SUM(e.passed_records) AS passed_records,
# MAGIC   SUM(e.failed_records) AS failed_records
# MAGIC FROM (
# MAGIC   SELECT explode(
# MAGIC            from_json(
# MAGIC              get_json_object(CAST(details AS STRING), '$.flow_progress.data_quality.expectations'),
# MAGIC              'array<struct<name: string, dataset: string, passed_records: bigint, failed_records: bigint>>'
# MAGIC            )
# MAGIC          ) AS e
# MAGIC   FROM event_log('87be19d6-b46e-4c67-b8ba-d0041e4ea221')
# MAGIC   WHERE event_type = 'flow_progress'
# MAGIC     AND get_json_object(CAST(details AS STRING), '$.flow_progress.data_quality.expectations') IS NOT NULL
# MAGIC )
# MAGIC GROUP BY e.dataset, e.name;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.rp_silver.m4_expectation_metrics;
