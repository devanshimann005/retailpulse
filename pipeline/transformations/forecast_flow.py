from pyspark import pipelines as dp
from pyspark.sql import functions as f

catalog = spark.conf.get("rp.catalog")
landing = spark.conf.get("rp.landing_path")


@dp.table(name=f"{catalog}.rp_bronze.stores_p")
def bronze_stores():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{landing}/stores")
        .withColumn("_source_file", f.col("_metadata.file_path"))
        .withColumn("_ingest_ts", f.current_timestamp())
    )
@dp.table(name=f"{catalog}.rp_bronze.products_p")
def bronze_products ():
    return(
        spark.readStream.format("cloudFiles")
        .option("cloudfiles.format","csv")
        .option("header","true")
        .load(f"{landing}/products")
        .withColumn("_source_file",f.col("_metadata.file_path"))
        .withColumn("_ingest_ts", f.current_timestamp())
    )
def next_store_snapshot(last_version):
    all_stores = (
        spark.read.option("header", "true").csv(f"{landing}/stores")
        .withColumn(
            "snapshot_date",
            f.regexp_extract(f.col("_metadata.file_path"), r"(\d{8})", 1),
        )
    )

    dates = sorted(row.snapshot_date for row in all_stores.select("snapshot_date").distinct().collect())

    if last_version is None:
        next_dates = dates
    else:
        next_dates = [d for d in dates if d > last_version]

    if not next_dates:
        return None  

    version = next_dates[0]

    snapshot_df = all_stores.where(f.col("snapshot_date") == version).drop("snapshot_date")
    return (snapshot_df, version)
dp.create_streaming_table(name=f"{catalog}.rp_silver.dim_store_p",)
dp.create_auto_cdc_from_snapshot_flow(
    target=f"{catalog}.rp_silver.dim_store_p",
    source=next_store_snapshot,
     keys=["store_id"],
    stored_as_scd_type=2,
    track_history_column_list=["banner", "region", "format", "status"],
)
@dp.table(name=f"{catalog}.rp_bronze.sales_history_p")
def bronze_sales_history():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{landing}/sales_history")
        .withColumn("_source_file", f.col("_metadata.file_path"))
        .withColumn("_ingest_ts", f.current_timestamp())
    )


@dp.table(name=f"{catalog}.rp_bronze.forecast_runs_p")
def bronze_forecast_runs():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{landing}/forecast_runs")
        .withColumn("_source_file", f.col("_metadata.file_path"))
        .withColumn("_ingest_ts", f.current_timestamp())
    )


@dp.table(name=f"{catalog}.rp_bronze.planner_overrides_p")
def bronze_planner_overrides():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load(f"{landing}/planner_overrides")
        .withColumn("_source_file", f.col("_metadata.file_path"))
        .withColumn("_ingest_ts", f.current_timestamp())
    )
dp.create_streaming_table(name=f"{catalog}.rp_silver.dim_product_p")

dp.create_auto_cdc_flow(
    target=f"{catalog}.rp_silver.dim_product_p",
    source=f"{catalog}.rp_bronze.products_p",
    keys=["sku"],
    sequence_by=f.struct("_ingest_ts", "_source_file"),
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)
