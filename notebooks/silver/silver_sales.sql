-- Databricks notebook source
SELECT *
FROM workspace.rp_bronze.sales
LIMIT 10;

-- COMMAND ----------

select count(*) as total_records,
count(*)-count(sale_id) as null_salesid,
count(distinct sale_id) as uniqueids,
count(*)-count(sku) as null_sku,
sum(case
    when try_cast(quantity as int) <0 then 1
    else 0
    end
) as negative_quantity,
sum(case
    when _rescued_data is not null then 1
    else 0
end
)as rescue
from workspace.rp_bronze.sales;

-- COMMAND ----------

select sale_id , count(*) as count
from workspace.rp_bronze.sales
group by sale_id
having count(*) >1
order by count desc;


-- COMMAND ----------

SELECT
    COUNT(*) AS null_store_ids
FROM workspace.rp_bronze.sales
WHERE store_id IS NULL;

-- COMMAND ----------

select
s.store_id,
count(*) as afected_records
from
workspace.rp_bronze.sales s
left anti join workspace.rp_bronze.stores st
on s.store_id=st.store_id
where s.store_id is not null
group by s.store_id;

-- COMMAND ----------

SELECT
    sku AS original_sku,
    UPPER(TRIM(sku)) AS corrected_sku,
    COUNT(*) AS affected_records
FROM workspace.rp_bronze.sales
WHERE sku IS NOT NULL
  AND sku != UPPER(TRIM(sku))
GROUP BY sku;

-- COMMAND ----------

SELECT
    COUNT(*) AS null_sale_dates
FROM workspace.rp_bronze.sales
WHERE sale_date IS NULL;

-- COMMAND ----------

SELECT
    COUNT(*) AS invalid_event_timestamps
FROM workspace.rp_bronze.sales
WHERE event_ts IS NULL
   OR TRY_TO_TIMESTAMP(event_ts) IS NULL;


-- COMMAND ----------

SELECT
    sale_id,
    event_ts,
    sale_date,
    store_id,
    sku,
    _source_file
FROM workspace.rp_bronze.sales
WHERE event_ts IS NULL
   OR TRY_TO_TIMESTAMP(event_ts) IS NULL;

-- COMMAND ----------

-- DBTITLE 1,imports and config
-- MAGIC %python
-- MAGIC from pyspark.sql import functions as f
-- MAGIC from pyspark.sql.window import Window
-- MAGIC from delta.tables import DeltaTable
-- MAGIC
-- MAGIC SOURCE_TABLE = "workspace.rp_bronze.sales"
-- MAGIC STORE_TABLE = "workspace.rp_bronze.stores"
-- MAGIC
-- MAGIC SILVER_TABLE = "workspace.rp_silver.sales"
-- MAGIC QUARANTINE_TABLE = "workspace.rp_silver.sales_quarantine"
-- MAGIC
-- MAGIC RAW_PATH = "/Volumes/workspace/rp_landing/raw"
-- MAGIC CHECKPOINT_PATH = f"{RAW_PATH}/ops/chk/silver_sales"

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC source_stream = (
-- MAGIC     spark.readStream
-- MAGIC     .table(SOURCE_TABLE)
-- MAGIC )

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.rp_silver.sales (
    sale_id STRING NOT NULL,
    store_id STRING,
    sku STRING,
    quantity INT,
    sale_date DATE,
    event_ts TIMESTAMP,
    unit_price DOUBLE,
    promo_flag STRING,
    channel STRING,
    _source_file STRING
)
USING DELTA;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.rp_silver.sales_quarantine (
    sale_id STRING,
    store_id STRING,
    sku STRING,
    quantity INT,
    sale_date DATE,
    event_ts TIMESTAMP,
    unit_price DOUBLE,
    promo_flag STRING,
    channel STRING,
    dq_reason STRING,
    _source_file STRING
)
USING DELTA;

-- COMMAND ----------

-- DBTITLE 1,process_batch
-- MAGIC %python
-- MAGIC def process_batch(batch_df, batch_id):
-- MAGIC     prepared=(
-- MAGIC         batch_df.filter(f.col("sale_id").isNotNull())
-- MAGIC         .withColumn("quantity",f.expr("try_cast(trim(quantity) as int)"))
-- MAGIC         .withColumn("sku",f.upper(f.trim(f.col("sku"))))
-- MAGIC         .withColumn("sale_date",f.expr("""
-- MAGIC                                        coalesce(
-- MAGIC                                            to_date(try_to_timestamp(sale_date,'yyyy-MM-dd')),
-- MAGIC                                            to_date(try_to_timestamp(sale_date,'MM/dd/yyyy')))"""))
-- MAGIC         .withColumn('event_ts',f.expr("try_to_timestamp(event_ts)"))
-- MAGIC         
-- MAGIC     )
-- MAGIC     window_ = (
-- MAGIC         Window
-- MAGIC         .partitionBy("sale_id")
-- MAGIC         .orderBy(
-- MAGIC             f.col("event_ts").desc_nulls_last(),
-- MAGIC             f.col("_ingest_ts").desc_nulls_last()
-- MAGIC         )
-- MAGIC     )
-- MAGIC     dedupli=(
-- MAGIC         prepared.withColumn("row",f.row_number().over(window_))
-- MAGIC         .filter(f.col("row")==1)
-- MAGIC         .drop("row")
-- MAGIC     )
-- MAGIC     store_df = (
-- MAGIC         spark.table(STORE_TABLE)
-- MAGIC         .select("store_id")
-- MAGIC         .distinct()
-- MAGIC         .withColumn("_store_exists", f.lit(True))
-- MAGIC     )
-- MAGIC     checked = dedupli.join(
-- MAGIC         store_df,
-- MAGIC         on="store_id",
-- MAGIC         how="left"
-- MAGIC     )
-- MAGIC     
-- MAGIC     df = checked.withColumn(
-- MAGIC         "dq_reason",
-- MAGIC         f.when(
-- MAGIC             f.col("store_id").isNull() | f.col("sku").isNull(),
-- MAGIC             "NULL_KEY"
-- MAGIC         )
-- MAGIC         .when(
-- MAGIC             f.col("quantity") < 0,
-- MAGIC             "NEGATIVE_QTY"
-- MAGIC         )
-- MAGIC         .when(
-- MAGIC             f.col("_store_exists").isNull(),
-- MAGIC             "ORPHAN_STORE"
-- MAGIC         )
-- MAGIC         .otherwise(None)
-- MAGIC     )
-- MAGIC     valid_df = df.filter(
-- MAGIC         f.col("dq_reason").isNull()
-- MAGIC     )
-- MAGIC
-- MAGIC     invalid_df = df.filter(
-- MAGIC         f.col("dq_reason").isNotNull()
-- MAGIC     )
-- MAGIC     silver_df = valid_df.select(
-- MAGIC         "sale_id",
-- MAGIC         "store_id",
-- MAGIC         "sku",
-- MAGIC         "quantity",
-- MAGIC         "sale_date",
-- MAGIC         "event_ts",
-- MAGIC         "unit_price",
-- MAGIC         "promo_flag",
-- MAGIC         "channel",
-- MAGIC         "_source_file"
-- MAGIC     )
-- MAGIC
-- MAGIC     quarantine_df = invalid_df.select(
-- MAGIC         "sale_id",
-- MAGIC         "store_id",
-- MAGIC         "sku",
-- MAGIC         "quantity",
-- MAGIC         "sale_date",
-- MAGIC         "event_ts",
-- MAGIC         "unit_price",
-- MAGIC         "promo_flag",
-- MAGIC         "channel",
-- MAGIC         "dq_reason",
-- MAGIC         "_source_file"
-- MAGIC     )
-- MAGIC
-- MAGIC     silver_df = silver_df.cache()
-- MAGIC     quarantine_df = quarantine_df.cache()
-- MAGIC
-- MAGIC     try:
-- MAGIC
-- MAGIC         print("Valid records:", silver_df.count())
-- MAGIC         print("Quarantined records:", quarantine_df.count())
-- MAGIC
-- MAGIC         if not silver_df.isEmpty():
-- MAGIC
-- MAGIC             silver_delta = DeltaTable.forName(
-- MAGIC                 spark,
-- MAGIC                 SILVER_TABLE
-- MAGIC             )
-- MAGIC
-- MAGIC             (
-- MAGIC                 silver_delta.alias("target")
-- MAGIC                 .merge(
-- MAGIC                     silver_df.alias("source"),
-- MAGIC                     "target.sale_id = source.sale_id"
-- MAGIC                 )
-- MAGIC                 .whenMatchedUpdateAll(
-- MAGIC                     condition="""
-- MAGIC                         target.event_ts IS NULL
-- MAGIC                         OR (
-- MAGIC                             source.event_ts IS NOT NULL
-- MAGIC                             AND source.event_ts > target.event_ts
-- MAGIC                         )
-- MAGIC                     """
-- MAGIC                 )
-- MAGIC                 .whenNotMatchedInsertAll()
-- MAGIC                 .execute()
-- MAGIC             )
-- MAGIC
-- MAGIC         if not quarantine_df.isEmpty():
-- MAGIC
-- MAGIC             quarantine_delta = DeltaTable.forName(
-- MAGIC                 spark,
-- MAGIC                 QUARANTINE_TABLE
-- MAGIC             )
-- MAGIC
-- MAGIC             (
-- MAGIC                 quarantine_delta.alias("target")
-- MAGIC                 .merge(
-- MAGIC                     quarantine_df.alias("source"),
-- MAGIC                     "target.sale_id = source.sale_id"
-- MAGIC                 )
-- MAGIC                 .whenMatchedUpdateAll(
-- MAGIC                     condition="""
-- MAGIC                         target.event_ts IS NULL
-- MAGIC                         OR (
-- MAGIC                             source.event_ts IS NOT NULL
-- MAGIC                             AND source.event_ts > target.event_ts
-- MAGIC                         )
-- MAGIC                     """
-- MAGIC                 )
-- MAGIC                 .whenNotMatchedInsertAll()
-- MAGIC                 .execute()
-- MAGIC             )
-- MAGIC
-- MAGIC         print(f"Batch {batch_id} completed")
-- MAGIC
-- MAGIC     finally:
-- MAGIC         silver_df.unpersist()
-- MAGIC         quarantine_df.unpersist()
-- MAGIC
-- MAGIC
-- MAGIC     
-- MAGIC        
-- MAGIC     
-- MAGIC
-- MAGIC  
-- MAGIC

-- COMMAND ----------

-- MAGIC %python
-- MAGIC query = (
-- MAGIC     source_stream.writeStream
-- MAGIC     .foreachBatch(process_batch)
-- MAGIC     .option("checkpointLocation", CHECKPOINT_PATH)
-- MAGIC     .trigger(availableNow=True)
-- MAGIC     .start()
-- MAGIC )
-- MAGIC
-- MAGIC query.awaitTermination()
-- MAGIC
-- MAGIC print("M2 streaming process finished")

-- COMMAND ----------

SELECT
    COUNT(*) AS total_silver_records,
    COUNT(DISTINCT sale_id) AS unique_sale_ids,
    SUM(quantity) AS total_units,

    SUM(CASE WHEN sale_id IS NULL THEN 1 ELSE 0 END) AS null_sale_ids,

    SUM(CASE WHEN store_id IS NULL THEN 1 ELSE 0 END) AS null_store_ids,

    SUM(CASE WHEN sku IS NULL THEN 1 ELSE 0 END) AS null_skus,

    SUM(CASE WHEN sale_date IS NULL THEN 1 ELSE 0 END) AS null_sale_dates,

    SUM(CASE WHEN quantity <= 0 THEN 1 ELSE 0 END) AS non_positive_quantity

FROM workspace.rp_silver.sales;