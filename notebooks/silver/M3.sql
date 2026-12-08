-- Databricks notebook source
SHOW TABLES IN workspace.rp_bronze;

-- COMMAND ----------

SELECT *
FROM workspace.rp_bronze.stores
LIMIT 10;

-- COMMAND ----------

select
snapshot_date,count(*) as total,
count(distinct store_id) as stores
from workspace.rp_bronze.stores
group by snapshot_date
order by snapshot_date;

-- COMMAND ----------

SELECT *
FROM workspace.rp_bronze.products
LIMIT 10;

-- COMMAND ----------

create OR REPLACE TABLE workspace.rp_silver.dim_date AS
with date_range as (
    select explode(
        sequence(date '2025-02-02',date '2027-01-30',interval 1 day)
    )as calendar
),
fiscal_year as (
    select calendar,
    case 
        WHEN calendar BETWEEN DATE '2025-02-02' AND DATE '2026-01-31' then 'FY2025'
        when calendar between date '2026-02-01' and date '2027-01-30' then 'FY2026'
        end as fiscal_year
    from date_range

    
),
week_info AS (

    SELECT
        calendar,
        fiscal_year,

        CASE
            WHEN fiscal_year = 'FY2025'
                THEN DATE '2025-02-02'
            WHEN fiscal_year = 'FY2026'
                THEN DATE '2026-02-01'
        END AS fiscal_year_start

    FROM fiscal_year

),
week_number as (
    SELECT
        calendar,
        fiscal_year,
       FLOOR(DATEDIFF(calendar, fiscal_year_start) / 7) + 1 as fiscal_week 
       from week_info
),
quart as (
    select *,
    Cast(
    FLOOR((fiscal_week - 1) / 13) + 1
    As int
) AS fiscal_quarter
from week_number
),
period AS (

    SELECT
        *,

        case
            when PMOD(fiscal_week - 1, 13) + 1 <= 4
                then 1

            When PMOD(fiscal_week - 1, 13) + 1 <= 9
                Then 2

            else 3
        end as  fiscal_period

    FROM quart

)
select *
from period;


-- COMMAND ----------

select * from workspace.rp_silver.dim_date
limit 5
;

-- COMMAND ----------

SELECT
    *
FROM workspace.rp_bronze.stores limit 5;

-- COMMAND ----------

with store as (
    select store_id,store_name,banner,
    region,format,status,snapshot_date
    from workspace.rp_bronze.stores
),

store_hash as (
    select
        *,
        sha2(
            concat_ws(
                '||',
                banner,
                region,
                format,
                status
            ),
            256
        ) as hash
    from store
),

changes_ as (
    select
        *,
        lag(hash) over (
            partition by store_id
            order by snapshot_date
        ) as prev_hash
    from store_hash
),change_flag as (
    select
        *,
        case
            when prev_hash is null then 1
            when hash != prev_hash then 1
            else 0
        end as is_changed
    from changes_
),historical as (
    select *
    from change_flag
    where is_changed = 1
)
select * from change_flag
limit 5;

-- COMMAND ----------

