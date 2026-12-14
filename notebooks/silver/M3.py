# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC -- %sql
# MAGIC -- SHOW TABLES IN workspace.rp_bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- %sql
# MAGIC -- SELECT *
# MAGIC -- FROM workspace.rp_bronze.stores
# MAGIC -- LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC snapshot_date,count(*) as total,
# MAGIC count(distinct store_id) as stores
# MAGIC from workspace.rp_bronze.stores
# MAGIC group by snapshot_date
# MAGIC order by snapshot_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.rp_bronze.products
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC create OR REPLACE TABLE workspace.rp_silver.dim_date AS
# MAGIC with date_range as (
# MAGIC     select explode(
# MAGIC         sequence(date '2025-02-02',date '2027-01-30',interval 1 day)
# MAGIC     )as calendar
# MAGIC ),
# MAGIC fiscal_year as (
# MAGIC     select calendar,
# MAGIC     case 
# MAGIC         WHEN calendar BETWEEN DATE '2025-02-02' AND DATE '2026-01-31' then 'FY2025'
# MAGIC         when calendar between date '2026-02-01' and date '2027-01-30' then 'FY2026'
# MAGIC         end as fiscal_year
# MAGIC     from date_range
# MAGIC
# MAGIC     
# MAGIC ),
# MAGIC week_info AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         calendar,
# MAGIC         fiscal_year,
# MAGIC
# MAGIC         CASE
# MAGIC             WHEN fiscal_year = 'FY2025'
# MAGIC                 THEN DATE '2025-02-02'
# MAGIC             WHEN fiscal_year = 'FY2026'
# MAGIC                 THEN DATE '2026-02-01'
# MAGIC         END AS fiscal_year_start
# MAGIC
# MAGIC     FROM fiscal_year
# MAGIC
# MAGIC ),
# MAGIC week_number as (
# MAGIC     SELECT
# MAGIC         calendar,
# MAGIC         fiscal_year,
# MAGIC        FLOOR(DATEDIFF(calendar, fiscal_year_start) / 7) + 1 as fiscal_week 
# MAGIC        from week_info
# MAGIC ),
# MAGIC quart as (
# MAGIC     select *,
# MAGIC     Cast(
# MAGIC     FLOOR((fiscal_week - 1) / 13) + 1
# MAGIC     As int
# MAGIC ) AS fiscal_quarter
# MAGIC from week_number
# MAGIC ),
# MAGIC period AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         *,
# MAGIC
# MAGIC         case
# MAGIC             when PMOD(fiscal_week - 1, 13) + 1 <= 4
# MAGIC                 then 1
# MAGIC
# MAGIC             When PMOD(fiscal_week - 1, 13) + 1 <= 9
# MAGIC                 Then 2
# MAGIC
# MAGIC             else 3
# MAGIC         end as  fiscal_period
# MAGIC
# MAGIC     FROM quart
# MAGIC
# MAGIC )
# MAGIC select *
# MAGIC from period;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from workspace.rp_silver.dim_date
# MAGIC -- limit 5
# MAGIC -- ;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT
# MAGIC --     *
# MAGIC -- FROM workspace.rp_bronze.stores limit 5;

# COMMAND ----------

# MAGIC %md
# MAGIC working on dim_store table below

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table workspace.rp_silver.dim_store as
# MAGIC with store as (
# MAGIC     select store_id,store_name,banner,
# MAGIC     region,format,status,snapshot_date
# MAGIC     from workspace.rp_bronze.stores
# MAGIC ),
# MAGIC
# MAGIC store_hash as (
# MAGIC     select
# MAGIC         *,
# MAGIC         sha2(
# MAGIC             concat_ws(
# MAGIC                 '||',
# MAGIC                 banner,
# MAGIC                 region,
# MAGIC                 format,
# MAGIC                 status
# MAGIC             ),
# MAGIC             256
# MAGIC         ) as hash
# MAGIC     from store
# MAGIC ),
# MAGIC
# MAGIC changes_ as (
# MAGIC     select
# MAGIC         *,
# MAGIC         lag(hash) over (
# MAGIC             partition by store_id
# MAGIC             order by snapshot_date
# MAGIC         ) as prev_hash
# MAGIC     from store_hash
# MAGIC ),change_flag as (
# MAGIC     select
# MAGIC         *,
# MAGIC         case
# MAGIC             when prev_hash is null then 1
# MAGIC             when hash != prev_hash then 1
# MAGIC             else 0
# MAGIC         end as is_changed
# MAGIC     from changes_
# MAGIC ),historical as (
# MAGIC     select *
# MAGIC     from change_flag
# MAGIC     where is_changed = 1
# MAGIC ),
# MAGIC historical_ver as (
# MAGIC     select *
# MAGIC     from change_flag
# MAGIC     where is_changed = 1
# MAGIC ),
# MAGIC valid as (
# MAGIC     select
# MAGIC         *,
# MAGIC         snapshot_date as valid_from,
# MAGIC         lead(snapshot_date) over (
# MAGIC             partition by store_id
# MAGIC             order by snapshot_date
# MAGIC         ) as valid_to
# MAGIC     from historical_ver
# MAGIC ),
# MAGIC store_final as (
# MAGIC     select
# MAGIC         *,
# MAGIC         case
# MAGIC             when valid_to is null then true
# MAGIC             else false
# MAGIC         end as current_status
# MAGIC     from valid
# MAGIC )
# MAGIC
# MAGIC
# MAGIC select store_id,
# MAGIC     store_name,
# MAGIC     banner,
# MAGIC     region,
# MAGIC     format,
# MAGIC     status,
# MAGIC     valid_from,
# MAGIC     valid_to,
# MAGIC     current_status
# MAGIC from store_final;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from workspace.rp_silver.dim_store;

# COMMAND ----------

# MAGIC %md
# MAGIC working on dim_products table below

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct sku
# MAGIC from workspace.rp_bronze.products
# MAGIC where _source_file like '%products_v2.csv'
# MAGIC and sku not in (
# MAGIC     select sku
# MAGIC     from workspace.rp_bronze.products
# MAGIC     where _source_file like '%products_v1.csv'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC     v1.sku,
# MAGIC     v1.unit_price as old_price,
# MAGIC     v2.unit_price as new_price
# MAGIC from workspace.rp_bronze.products v1
# MAGIC join workspace.rp_bronze.products v2
# MAGIC     on v1.sku = v2.sku
# MAGIC where
# MAGIC     v1._source_file like '%products_v1.csv'
# MAGIC     and v2._source_file like '%products_v2.csv'
# MAGIC     and v1.unit_price != v2.unit_price;

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table workspace.rp_silver.dim_product as
# MAGIC select
# MAGIC     sku,
# MAGIC     product_name,
# MAGIC     category,
# MAGIC     brand,
# MAGIC     pack_size,
# MAGIC     unit_price
# MAGIC from workspace.rp_bronze.products
# MAGIC where _source_file like '%products_v2.csv%';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from workspace.rp_silver.dim_product;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from workspace.rp_bronze.sales limit 5;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC working on as of join
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view workspace.rp_silver.m3_join as
# MAGIC with sales as (
# MAGIC     select
# MAGIC        sale_id,
# MAGIC store_id,
# MAGIC sku,
# MAGIC quantity,
# MAGIC sale_date,
# MAGIC event_ts,
# MAGIC unit_price,
# MAGIC promo_flag,
# MAGIC channel
# MAGIC     from workspace.rp_silver.sales
# MAGIC ),
# MAGIC history_ as (
# MAGIC     select store_id,store_name,region,valid_from,valid_to
# MAGIC     from workspace.rp_silver.dim_store
# MAGIC ),
# MAGIC sales_store as (
# MAGIC     select
# MAGIC         s.sale_id,
# MAGIC         s.store_id,
# MAGIC         s.sku,
# MAGIC         s.quantity,
# MAGIC         s.sale_date,
# MAGIC         s.event_ts,
# MAGIC         s.unit_price,
# MAGIC         s.promo_flag,
# MAGIC         s.channel,
# MAGIC         st.store_name,
# MAGIC         st.region,
# MAGIC         st.valid_from,
# MAGIC         st.valid_to
# MAGIC
# MAGIC     from sales s
# MAGIC
# MAGIC     left join history_ st
# MAGIC         on s.store_id = st.store_id
# MAGIC         and cast(s.sale_date as date) >= st.valid_from
# MAGIC         and (
# MAGIC             cast(s.sale_date as date) < st.valid_to
# MAGIC             or st.valid_to is null
# MAGIC         )
# MAGIC ),
# MAGIC date_look as (
# MAGIC     select 
# MAGIC       s.sale_id,
# MAGIC         s.store_id,
# MAGIC         s.sku,
# MAGIC         s.quantity,
# MAGIC         s.sale_date,
# MAGIC         s.unit_price,
# MAGIC         s.promo_flag,
# MAGIC         s.channel,
# MAGIC         s.store_name,
# MAGIC         s.region,
# MAGIC         s.valid_from,
# MAGIC         s.valid_to,
# MAGIC         d.calendar,
# MAGIC         d.fiscal_year,
# MAGIC         d.fiscal_quarter,
# MAGIC         d.fiscal_week,
# MAGIC         d.fiscal_period
# MAGIC         from sales_store s
# MAGIC         left join workspace.rp_silver.dim_date d
# MAGIC         on d.calendar = s.sale_date
# MAGIC         
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC     s.sale_id,
# MAGIC     s.store_id,
# MAGIC     s.sale_date,
# MAGIC     st.store_name,
# MAGIC     st.region
# MAGIC from workspace.rp_silver.sales s
# MAGIC left join workspace.rp_silver.dim_store st
# MAGIC     on s.store_id = st.store_id
# MAGIC     and st.current_status = true;