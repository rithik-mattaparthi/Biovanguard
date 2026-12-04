# Databricks notebook source
# DBTITLE 1,Bronze Staging Overview
# MAGIC %md
# MAGIC # 02 — Bronze Layer: Staging Tables
# MAGIC
# MAGIC Creates 8 staging tables (`stg_*`) in `bv_commercial.bronze` from the existing raw `bronze_src_*` tables.
# MAGIC
# MAGIC * **Purpose**: Light cleaning (TRIM, type confirmation) while keeping raw data untouched
# MAGIC * **Traceability**: Each row carries `_staging_timestamp` and `_source_table` linking back to the raw table
# MAGIC * **Idempotent**: Uses `CREATE OR REPLACE TABLE` — safe to re-run
# MAGIC * **Separation**: Raw (`bronze_src_*`) and staging (`stg_*`) tables are clearly distinguishable
# MAGIC
# MAGIC Run order: **01 → 02 → 03 → 04 → 05 → 06 → 07 → 08 → 09**

# COMMAND ----------

# DBTITLE 1,Create 8 Staging Tables
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- BRONZE STAGING TABLES (stg_ prefix)
# MAGIC -- Reads from existing bronze_src_* raw tables, applies light
# MAGIC -- standardization (TRIM strings, confirm types), and adds
# MAGIC -- staging traceability columns. Does NOT modify raw tables.
# MAGIC -- Uses CREATE OR REPLACE for idempotent re-runs.
# MAGIC -- ============================================================
# MAGIC
# MAGIC -- 1. stg_calendar
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.stg_calendar AS
# MAGIC SELECT
# MAGIC   calendar_date, day_of_week, TRIM(day_name) AS day_name,
# MAGIC   month_number, TRIM(month_name) AS month_name, TRIM(quarter) AS quarter,
# MAGIC   year, TRIM(is_weekend) AS is_weekend,
# MAGIC   _ingestion_timestamp, _source_file_name,
# MAGIC   current_timestamp() AS _staging_timestamp,
# MAGIC   'bronze_src_calendar' AS _source_table
# MAGIC FROM bv_commercial.bronze.bronze_src_calendar;
# MAGIC
# MAGIC -- 2. stg_hcp
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.stg_hcp AS
# MAGIC SELECT
# MAGIC   npi_number, TRIM(first_name) AS first_name, TRIM(last_name) AS last_name,
# MAGIC   TRIM(specialty) AS specialty, TRIM(state_license_number) AS state_license_number,
# MAGIC   _ingestion_timestamp, _source_file_name,
# MAGIC   current_timestamp() AS _staging_timestamp,
# MAGIC   'bronze_src_hcp' AS _source_table
# MAGIC FROM bv_commercial.bronze.bronze_src_hcp;
# MAGIC
# MAGIC -- 3. stg_hco
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.stg_hco AS
# MAGIC SELECT
# MAGIC   TRIM(facility_id) AS facility_id, TRIM(facility_name) AS facility_name,
# MAGIC   TRIM(facility_type) AS facility_type, TRIM(city) AS city, TRIM(state) AS state,
# MAGIC   zip_code, _ingestion_timestamp, _source_file_name,
# MAGIC   current_timestamp() AS _staging_timestamp,
# MAGIC   'bronze_src_hco' AS _source_table
# MAGIC FROM bv_commercial.bronze.bronze_src_hco;
# MAGIC
# MAGIC -- 4. stg_product
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.stg_product AS
# MAGIC SELECT
# MAGIC   TRIM(ndc_code) AS ndc_code, TRIM(brand_name) AS brand_name,
# MAGIC   TRIM(dosage_form) AS dosage_form, TRIM(strength) AS strength,
# MAGIC   TRIM(therapeutic_class) AS therapeutic_class, wac_price,
# MAGIC   _ingestion_timestamp, _source_file_name,
# MAGIC   current_timestamp() AS _staging_timestamp,
# MAGIC   'bronze_src_product' AS _source_table
# MAGIC FROM bv_commercial.bronze.bronze_src_product;
# MAGIC
# MAGIC -- 5. stg_sales_rep
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.stg_sales_rep AS
# MAGIC SELECT
# MAGIC   TRIM(rep_emp_id) AS rep_emp_id, TRIM(rep_name) AS rep_name,
# MAGIC   TRIM(territory_code) AS territory_code, TRIM(region) AS region, TRIM(role) AS role,
# MAGIC   effective_date, _ingestion_timestamp, _source_file_name,
# MAGIC   current_timestamp() AS _staging_timestamp,
# MAGIC   'bronze_src_sales_rep' AS _source_table
# MAGIC FROM bv_commercial.bronze.bronze_src_sales_rep;
# MAGIC
# MAGIC -- 6. stg_sales_rep_delta
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.stg_sales_rep_delta AS
# MAGIC SELECT
# MAGIC   TRIM(rep_emp_id) AS rep_emp_id, TRIM(rep_name) AS rep_name,
# MAGIC   TRIM(territory_code) AS territory_code, TRIM(region) AS region, TRIM(role) AS role,
# MAGIC   effective_date, _ingestion_timestamp, _source_file_name,
# MAGIC   current_timestamp() AS _staging_timestamp,
# MAGIC   'bronze_src_sales_rep_delta' AS _source_table
# MAGIC FROM bv_commercial.bronze.bronze_src_sales_rep_delta;
# MAGIC
# MAGIC -- 7. stg_daily_prescriptions_may01
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.stg_daily_prescriptions_may01 AS
# MAGIC SELECT
# MAGIC   trx_date, npi_number, TRIM(facility_id) AS facility_id, TRIM(ndc_code) AS ndc_code,
# MAGIC   TRIM(rep_emp_id) AS rep_emp_id, TRIM(channel) AS channel,
# MAGIC   trx_count, nrx_count, units_dispensed, rebate_pct,
# MAGIC   _ingestion_timestamp, _source_file_name,
# MAGIC   current_timestamp() AS _staging_timestamp,
# MAGIC   'bronze_src_daily_prescriptions_may01' AS _source_table
# MAGIC FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01;
# MAGIC
# MAGIC -- 8. stg_daily_prescriptions_may16
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.stg_daily_prescriptions_may16 AS
# MAGIC SELECT
# MAGIC   trx_date, npi_number, TRIM(facility_id) AS facility_id, TRIM(ndc_code) AS ndc_code,
# MAGIC   TRIM(rep_emp_id) AS rep_emp_id, TRIM(channel) AS channel,
# MAGIC   trx_count, nrx_count, units_dispensed, rebate_pct,
# MAGIC   _ingestion_timestamp, _source_file_name,
# MAGIC   current_timestamp() AS _staging_timestamp,
# MAGIC   'bronze_src_daily_prescriptions_may16' AS _source_table
# MAGIC FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16;

# COMMAND ----------

# DBTITLE 1,Verify Staging Row Counts
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- VERIFY: staging row counts match raw table counts
# MAGIC -- ============================================================
# MAGIC SELECT 'stg_calendar' AS stg_table, COUNT(*) AS stg_rows,
# MAGIC        (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_calendar) AS raw_rows,
# MAGIC        CASE WHEN COUNT(*) = (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_calendar) THEN 'MATCH' ELSE 'MISMATCH' END AS status
# MAGIC FROM bv_commercial.bronze.stg_calendar
# MAGIC UNION ALL SELECT 'stg_hcp', COUNT(*), (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hcp),
# MAGIC        CASE WHEN COUNT(*) = (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hcp) THEN 'MATCH' ELSE 'MISMATCH' END
# MAGIC FROM bv_commercial.bronze.stg_hcp
# MAGIC UNION ALL SELECT 'stg_hco', COUNT(*), (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hco),
# MAGIC        CASE WHEN COUNT(*) = (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hco) THEN 'MATCH' ELSE 'MISMATCH' END
# MAGIC FROM bv_commercial.bronze.stg_hco
# MAGIC UNION ALL SELECT 'stg_product', COUNT(*), (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_product),
# MAGIC        CASE WHEN COUNT(*) = (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_product) THEN 'MATCH' ELSE 'MISMATCH' END
# MAGIC FROM bv_commercial.bronze.stg_product
# MAGIC UNION ALL SELECT 'stg_sales_rep', COUNT(*), (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep),
# MAGIC        CASE WHEN COUNT(*) = (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep) THEN 'MATCH' ELSE 'MISMATCH' END
# MAGIC FROM bv_commercial.bronze.stg_sales_rep
# MAGIC UNION ALL SELECT 'stg_sales_rep_delta', COUNT(*), (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep_delta),
# MAGIC        CASE WHEN COUNT(*) = (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep_delta) THEN 'MATCH' ELSE 'MISMATCH' END
# MAGIC FROM bv_commercial.bronze.stg_sales_rep_delta
# MAGIC UNION ALL SELECT 'stg_prescriptions_may01', COUNT(*), (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01),
# MAGIC        CASE WHEN COUNT(*) = (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01) THEN 'MATCH' ELSE 'MISMATCH' END
# MAGIC FROM bv_commercial.bronze.stg_daily_prescriptions_may01
# MAGIC UNION ALL SELECT 'stg_prescriptions_may16', COUNT(*), (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16),
# MAGIC        CASE WHEN COUNT(*) = (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16) THEN 'MATCH' ELSE 'MISMATCH' END
# MAGIC FROM bv_commercial.bronze.stg_daily_prescriptions_may16;