# Databricks notebook source
# MAGIC %sql
# MAGIC select sale_id, count(distinct(sku))
# MAGIC from workspace.rp_bronze.sales
# MAGIC where sale_id in (
# MAGIC SELECT sale_id
# MAGIC FROM workspace.rp_bronze.sales
# MAGIC group by sale_id
# MAGIC HAVING count(*) > 1
# MAGIC )
# MAGIC group by sale_id
# MAGIC having count(distinct(sku)) > 1

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from
# MAGIC rp_bronze.sales
# MAGIC where sale_id = 'S001-SKU0094-2026-02-21'

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) as total_records,
# MAGIC count(*)-count(sale_id) as null_salesid,
# MAGIC count(distinct sale_id) as uniqueids,
# MAGIC count(*)-count(sku) as null_sku,
# MAGIC sum(case
# MAGIC     when try_cast(quantity as int) <0 then 1
# MAGIC     else 0
# MAGIC     end
# MAGIC ) as negative_quantity,
# MAGIC sum(case
# MAGIC     when _rescued_data is not null then 1
# MAGIC     else 0
# MAGIC end
# MAGIC )as rescue
# MAGIC from workspace.rp_bronze.sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC select sale_id , count(*) as count
# MAGIC from workspace.rp_bronze.sales
# MAGIC group by sale_id
# MAGIC having count(*) >1
# MAGIC order by count desc;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS null_store_ids
# MAGIC FROM workspace.rp_bronze.sales
# MAGIC WHERE store_id IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC s.store_id,
# MAGIC count(*) as afected_records
# MAGIC from
# MAGIC workspace.rp_bronze.sales s
# MAGIC left anti join workspace.rp_bronze.stores st
# MAGIC on s.store_id=st.store_id
# MAGIC where s.store_id is not null
# MAGIC group by s.store_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     sku AS original_sku,
# MAGIC     UPPER(TRIM(sku)) AS corrected_sku,
# MAGIC     COUNT(*) AS affected_records
# MAGIC FROM workspace.rp_bronze.sales
# MAGIC WHERE sku IS NOT NULL
# MAGIC   AND sku != UPPER(TRIM(sku))
# MAGIC GROUP BY sku;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS null_sale_dates
# MAGIC FROM workspace.rp_bronze.sales
# MAGIC WHERE sale_date IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS invalid_event_timestamps
# MAGIC FROM workspace.rp_bronze.sales
# MAGIC WHERE event_ts IS NULL
# MAGIC    OR TRY_TO_TIMESTAMP(event_ts) IS NULL;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     sale_id,
# MAGIC     event_ts,
# MAGIC     sale_date,
# MAGIC     store_id,
# MAGIC     sku,
# MAGIC     _source_file
# MAGIC FROM workspace.rp_bronze.sales
# MAGIC WHERE event_ts IS NULL
# MAGIC    OR TRY_TO_TIMESTAMP(event_ts) IS NULL;

# COMMAND ----------

# DBTITLE 1,imports and config
from pyspark.sql import functions as f
from pyspark.sql.window import Window
from delta.tables import DeltaTable

SOURCE_TABLE = "workspace.rp_bronze.sales"
STORE_TABLE = "workspace.rp_bronze.stores"

SILVER_TABLE = "workspace.rp_silver.sales"
QUARANTINE_TABLE = "workspace.rp_silver.sales_quarantine"

RAW_PATH = "/Volumes/workspace/rp_landing/raw"
CHECKPOINT_PATH = f"{RAW_PATH}/ops/chk/silver_sales"

# COMMAND ----------


source_stream = (
    spark.readStream
    .table(SOURCE_TABLE)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.rp_silver.sales (
# MAGIC     sale_id STRING NOT NULL,
# MAGIC     store_id STRING,
# MAGIC     sku STRING,
# MAGIC     quantity INT,
# MAGIC     sale_date DATE,
# MAGIC     event_ts TIMESTAMP,
# MAGIC     unit_price DOUBLE,
# MAGIC     promo_flag STRING,
# MAGIC     channel STRING,
# MAGIC     _source_file STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.rp_silver.sales_quarantine (
# MAGIC     sale_id STRING,
# MAGIC     store_id STRING,
# MAGIC     sku STRING,
# MAGIC     quantity INT,
# MAGIC     sale_date DATE,
# MAGIC     event_ts TIMESTAMP,
# MAGIC     unit_price DOUBLE,
# MAGIC     promo_flag STRING,
# MAGIC     channel STRING,
# MAGIC     dq_reason STRING,
# MAGIC     _source_file STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,process_batch
def process_batch(batch_df, batch_id):
    prepared=(
        batch_df.filter(f.col("sale_id").isNotNull())
        .withColumn("quantity",f.expr("try_cast(trim(quantity) as int)"))
        .withColumn("sku",f.upper(f.trim(f.col("sku"))))
        .withColumn("sale_date",f.expr("""
                                       coalesce(
                                           to_date(try_to_timestamp(sale_date,'yyyy-MM-dd')),
                                           to_date(try_to_timestamp(sale_date,'MM/dd/yyyy')))"""))
        .withColumn('event_ts',f.expr("try_to_timestamp(event_ts)"))
        
    )
    window_ = (
        Window
        .partitionBy("sale_id")
        .orderBy(
            f.col("event_ts").desc_nulls_last(),
            f.col("_ingest_ts").desc_nulls_last()
        )
    )
    dedupli=(
        prepared.withColumn("row",f.row_number().over(window_))
        .filter(f.col("row")==1)
        .drop("row")
    )
    store_df = (
        spark.table(STORE_TABLE)
        .select("store_id")
        .distinct()
        .withColumn("_store_exists", f.lit(True))
    )
    checked = dedupli.join(
        store_df,
        on="store_id",
        how="left"
    )
    
    df = checked.withColumn(
        "dq_reason",
        f.when(
            f.col("store_id").isNull() | f.col("sku").isNull(),
            "NULL_KEY"
        )
        .when(
            f.col("quantity") < 0,
            "NEGATIVE_QTY"
        )
        .when(
            f.col("_store_exists").isNull(),
            "ORPHAN_STORE"
        )
        .otherwise(None)
    )
    valid_df = df.filter(
        f.col("dq_reason").isNull()
    )

    invalid_df = df.filter(
        f.col("dq_reason").isNotNull()
    )
    silver_df = valid_df.select(
        "sale_id",
        "store_id",
        "sku",
        "quantity",
        "sale_date",
        "event_ts",
        "unit_price",
        "promo_flag",
        "channel",
        "_source_file"
    )

    quarantine_df = invalid_df.select(
        "sale_id",
        "store_id",
        "sku",
        "quantity",
        "sale_date",
        "event_ts",
        "unit_price",
        "promo_flag",
        "channel",
        "dq_reason",
        "_source_file"
    )

    silver_df = silver_df.cache()
    quarantine_df = quarantine_df.cache()

    try:

        print("Valid records:", silver_df.count())
        print("Quarantined records:", quarantine_df.count())

        if not silver_df.isEmpty():

            silver_delta = DeltaTable.forName(
                spark,
                SILVER_TABLE
            )

            (
                silver_delta.alias("target")
                .merge(
                    silver_df.alias("source"),
                    "target.sale_id = source.sale_id"
                )
                .whenMatchedUpdateAll(
                    condition="""
                        target.event_ts IS NULL
                        OR (
                            source.event_ts IS NOT NULL
                            AND source.event_ts > target.event_ts
                        )
                    """
                )
                .whenNotMatchedInsertAll()
                .execute()
            )

        if not quarantine_df.isEmpty():

            quarantine_delta = DeltaTable.forName(
                spark,
                QUARANTINE_TABLE
            )

            (
                quarantine_delta.alias("target")
                .merge(
                    quarantine_df.alias("source"),
                    "target.sale_id = source.sale_id"
                )
                .whenMatchedUpdateAll(
                    condition="""
                        target.event_ts IS NULL
                        OR (
                            source.event_ts IS NOT NULL
                            AND source.event_ts > target.event_ts
                        )
                    """
                )
                .whenNotMatchedInsertAll()
                .execute()
            )

        print(f"Batch {batch_id} completed")

    finally:
        silver_df.unpersist()
        quarantine_df.unpersist()

# COMMAND ----------

query = (
    source_stream.writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

print("M2 streaming process finished")

# COMMAND ----------

# %sql
# SELECT
#     COUNT(*) AS total_silver_records,
#     COUNT(DISTINCT sale_id) AS unique_sale_ids,
#     SUM(quantity) AS total_units,

#     SUM(CASE WHEN sale_id IS NULL THEN 1 ELSE 0 END) AS null_sale_ids,

#     SUM(CASE WHEN store_id IS NULL THEN 1 ELSE 0 END) AS null_store_ids,

#     SUM(CASE WHEN sku IS NULL THEN 1 ELSE 0 END) AS null_skus,

#     SUM(CASE WHEN sale_date IS NULL THEN 1 ELSE 0 END) AS null_sale_dates,

#     SUM(CASE WHEN quantity <= 0 THEN 1 ELSE 0 END) AS non_positive_quantity

# FROM workspace.rp_silver.sales;

# COMMAND ----------

# MAGIC %md
# MAGIC checks

# COMMAND ----------

# MAGIC %sql
# MAGIC describe history workspace.rp_silver.sales;

# COMMAND ----------

# DBTITLE 1,Compare silver versions
# MAGIC %sql
# MAGIC select count(*) from workspace.rp_silver.sales
# MAGIC group by sale_id
# MAGIC having count(*)>1;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from workspace.rp_silver.sales
# MAGIC where sale_date is null;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct(sale_id)) from workspace.rp_silver.sales;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct(sale_id)) from workspace.rp_silver.sales_quarantine;

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct(sale_id)) from workspace.rp_bronze.sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC describe history workspace.rp_silver.sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH old_data AS (
# MAGIC     SELECT *
# MAGIC     FROM workspace.rp_silver.sales VERSION AS OF 2
# MAGIC ),
# MAGIC new_data AS (
# MAGIC     SELECT *
# MAGIC     FROM workspace.rp_silver.sales VERSION AS OF 3
# MAGIC )
# MAGIC SELECT
# MAGIC     old_data.sale_id,
# MAGIC     old_data.quantity AS old_quantity,
# MAGIC     new_data.quantity AS new_quantity
# MAGIC FROM old_data
# MAGIC JOIN new_data
# MAGIC     ON old_data.sale_id = new_data.sale_id
# MAGIC WHERE
# MAGIC     NOT (old_data.quantity <=> new_data.quantity)
# MAGIC     OR NOT (old_data.event_ts <=> new_data.event_ts);

# COMMAND ----------

# MAGIC %sql
# MAGIC alter table workspace.rp_silver.sales cluster by (sale_date,store_id); 
