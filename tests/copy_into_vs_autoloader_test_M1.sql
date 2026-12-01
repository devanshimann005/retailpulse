-- Databricks notebook source
CREATE TABLE IF NOT EXISTS workspace.rp_bronze.stores_copy_test
USING DELTA
AS
SELECT *
FROM workspace.rp_bronze.stores
WHERE 1 = 0;

-- COMMAND ----------

-- DBTITLE 1,Cell 2
COPY INTO workspace.rp_bronze.stores_copy_test
FROM (SELECT store_id,
             store_name,
             banner,
             region,
             format,
             CAST(open_date AS DATE) AS open_date,
             status,
             CAST(snapshot_date AS DATE) AS snapshot_date
      FROM '/Volumes/workspace/rp_landing/raw/landing/stores')
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true');

-- COMMAND ----------

SELECT 'Auto Loader' AS method, COUNT(*) AS total_records
FROM workspace.rp_bronze.stores



-- COMMAND ----------

SELECT 'COPY INTO' as method, COUNT(*) as total
FROM workspace.rp_bronze.stores_copy_test;
