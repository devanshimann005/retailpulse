from pyspark import pipelines as dp
from pyspark.sql import functions as f

catalog = spark.conf.get("rp.catalog")
landing = spark.conf.get("rp.landing_path")

@dp.table(name=f"{catalog}.rp_bronze.sales_p")
def bronze_sales():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load(f"{landing}/sales_daily")
        .withColumn("_source_file", f.col("_metadata.file_path"))
        .withColumn("_ingest_ts", f.current_timestamp())
    )

@dp.table(name=f"{catalog}.rp_silver.sales_valid_p")
@dp.expect_or_drop("valid_keys", "store_id is not null and sku is not null")
@dp.expect_or_drop("valid_quantity", "quantity is null or quantity >= 0")
@dp.expect_or_drop("valid_store", "known_store is not null")
def sales_valid():
    sales_df = spark.readStream.table(f"{catalog}.rp_bronze.sales_p")

    sales_df = sales_df.where("sale_id is not null")

    sales_df = sales_df.withColumn("sku", f.upper(f.trim("sku")))

    sales_df = sales_df.withColumn("quantity", f.expr("try_cast(quantity as int)"))

    sales_df = sales_df.withColumn(
        "sale_date",
        f.coalesce(
            f.expr("try_to_date(sale_date, 'yyyy-MM-dd')"),
            f.expr("try_to_date(sale_date, 'dd/MM/yyyy')"),
        ),
    )

    sales_df = sales_df.withColumn("event_ts", f.expr("try_cast(event_ts as timestamp)"))

    stores_df = (
        spark.read.option("header", "true").csv(f"{landing}/stores")
        .select(f.col("store_id").alias("known_store"))
        .distinct()
    )
    sales_df = sales_df.join(stores_df, sales_df.store_id == stores_df.known_store, "left")

    return sales_df

dp.create_streaming_table(name=f"{catalog}.rp_silver.sales_p")

dp.create_auto_cdc_flow(
    target=f"{catalog}.rp_silver.sales_p",
    source=f"{catalog}.rp_silver.sales_valid_p",
    keys=["sale_id"],
    sequence_by=f.struct("event_ts", "_ingest_ts", "_source_file"),
    except_column_list=["known_store", "_rescued_data"],
    stored_as_scd_type=1,
)

@dp.table(name=f"{catalog}.rp_silver.sales_quarantine_p")
def sales_quarantine():
    sales_df=spark.readStream.table(f"{catalog}.rp_bronze.sales_p")
    sales_df = sales_df.where("sale_id is not null")
    sales_df = sales_df.withColumn("sku", f.upper(f.trim("sku")))
    sales_df = sales_df.withColumn("quantity", f.expr("try_cast(quantity as int)"))
    sales_df = sales_df.withColumn(
        "sale_date",
        f.coalesce(
            f.expr("try_to_date(sale_date, 'yyyy-MM-dd')"),
            f.expr("try_to_date(sale_date, 'dd/MM/yyyy')"),
        ),
    )
    sales_df = sales_df.withColumn("event_ts", f.expr("try_cast(event_ts as timestamp)"))
    stores_df=(spark.read.option("header","true").csv(f"{landing}/stores").select(f.col("store_id").alias("known_store")).distinct())
    sales_df=sales_df.join(stores_df,sales_df.store_id==stores_df.known_store,"left")
    sales_df=sales_df.withColumn("dq_reason",f.when(f.col("store_id").isNull(),"null_key").when(f.col("sku").isNull(),"null_key").when(f.col("quantity")<0,"negative_qty").when(f.col("known_store").isNull(),"orphan_store"),)
    sales_df=sales_df.where(f.col("dq_reason").isNotNull())
    return sales_df.drop("known_store")


    

