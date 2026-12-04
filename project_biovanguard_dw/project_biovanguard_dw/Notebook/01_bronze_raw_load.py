# Databricks notebook source
# DBTITLE 1,Bronze Load Overview
# MAGIC %md
# MAGIC # 01 — Bronze Layer: Raw CSV Ingestion
# MAGIC
# MAGIC Loads the 8 BioVanguard source CSVs from `/Volumes/bv_commercial/bronze/source_files` into `bv_commercial.bronze` Delta tables.
# MAGIC
# MAGIC * **Idempotent**: uses `CREATE OR REPLACE TABLE`, safe to re-run
# MAGIC * **Metadata**: every row carries `_ingestion_timestamp` and `_source_file_name`
# MAGIC * **Expected row counts**: calendar 92, hcp 50, hco 25, product 25, sales_rep 25, sales_rep_delta 25, prescriptions_may01 100, prescriptions_may16 100
# MAGIC
# MAGIC Run order: **01** → 02 → 03 → 04 → 05 → 06 → 07 → 08 → 09

# COMMAND ----------

# DBTITLE 1,Environment Setup
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- ENVIRONMENT: ensure catalog and schemas exist
# MAGIC -- (source CSVs must already be uploaded to the volume)
# MAGIC -- ============================================================
# MAGIC CREATE CATALOG IF NOT EXISTS bv_commercial;
# MAGIC CREATE SCHEMA IF NOT EXISTS bv_commercial.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS bv_commercial.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS bv_commercial.gold;
# MAGIC CREATE SCHEMA IF NOT EXISTS bv_commercial.analytics;
# MAGIC
# MAGIC SELECT 'Environment ready — bv_commercial catalog and schemas created' AS status;

# COMMAND ----------

# DBTITLE 1,Load Reference Tables
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- REFERENCE TABLES (6): calendar, hcp, hco, product, sales_rep, sales_rep_delta
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.bronze_src_calendar AS
# MAGIC SELECT
# MAGIC   CAST(calendar_date AS DATE)                                   AS calendar_date,
# MAGIC   CAST(day_of_week AS INT)                                      AS day_of_week,
# MAGIC   TRIM(day_name)                                                AS day_name,
# MAGIC   CAST(month_number AS INT)                                     AS month_number,
# MAGIC   TRIM(month_name)                                              AS month_name,
# MAGIC   TRIM(quarter)                                                 AS quarter,
# MAGIC   CAST(year AS INT)                                             AS year,
# MAGIC   TRIM(is_weekend)                                              AS is_weekend,
# MAGIC   current_timestamp()                                           AS _ingestion_timestamp,
# MAGIC   'src_calendar.csv'                                            AS _source_file_name
# MAGIC FROM read_files('/Volumes/bv_commercial/bronze/source_files/src_calendar.csv', format => 'csv', header => true);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.bronze_src_hcp AS
# MAGIC SELECT
# MAGIC   CAST(npi_number AS INT)                                       AS npi_number,
# MAGIC   TRIM(first_name)                                              AS first_name,
# MAGIC   TRIM(last_name)                                               AS last_name,
# MAGIC   TRIM(specialty)                                               AS specialty,
# MAGIC   TRIM(state_license_number)                                   AS state_license_number,
# MAGIC   current_timestamp()                                           AS _ingestion_timestamp,
# MAGIC   'src_hcp.csv'                                                 AS _source_file_name
# MAGIC FROM read_files('/Volumes/bv_commercial/bronze/source_files/src_hcp.csv', format => 'csv', header => true);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.bronze_src_hco AS
# MAGIC SELECT
# MAGIC   TRIM(facility_id)                                             AS facility_id,
# MAGIC   TRIM(facility_name)                                           AS facility_name,
# MAGIC   TRIM(facility_type)                                           AS facility_type,
# MAGIC   TRIM(city)                                                    AS city,
# MAGIC   TRIM(state)                                                   AS state,
# MAGIC   CAST(zip_code AS INT)                                         AS zip_code,
# MAGIC   current_timestamp()                                           AS _ingestion_timestamp,
# MAGIC   'src_hco.csv'                                                 AS _source_file_name
# MAGIC FROM read_files('/Volumes/bv_commercial/bronze/source_files/src_hco.csv', format => 'csv', header => true);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.bronze_src_product AS
# MAGIC SELECT
# MAGIC   TRIM(ndc_code)                                                AS ndc_code,
# MAGIC   TRIM(brand_name)                                              AS brand_name,
# MAGIC   TRIM(dosage_form)                                             AS dosage_form,
# MAGIC   TRIM(strength)                                                AS strength,
# MAGIC   TRIM(therapeutic_class)                                       AS therapeutic_class,
# MAGIC   CAST(wac_price AS DOUBLE)                                     AS wac_price,
# MAGIC   current_timestamp()                                           AS _ingestion_timestamp,
# MAGIC   'src_product.csv'                                            AS _source_file_name
# MAGIC FROM read_files('/Volumes/bv_commercial/bronze/source_files/src_product.csv', format => 'csv', header => true);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.bronze_src_sales_rep AS
# MAGIC SELECT
# MAGIC   TRIM(rep_emp_id)                                              AS rep_emp_id,
# MAGIC   TRIM(rep_name)                                                AS rep_name,
# MAGIC   TRIM(territory_code)                                          AS territory_code,
# MAGIC   TRIM(region)                                                  AS region,
# MAGIC   TRIM(role)                                                    AS role,
# MAGIC   CAST(effective_date AS DATE)                                  AS effective_date,
# MAGIC   current_timestamp()                                           AS _ingestion_timestamp,
# MAGIC   'src_sales_rep.csv'                                          AS _source_file_name
# MAGIC FROM read_files('/Volumes/bv_commercial/bronze/source_files/src_sales_rep.csv', format => 'csv', header => true);
# MAGIC
# MAGIC -- Delta file: the post-reorganization assignments (effective 2026-05-15)
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.bronze_src_sales_rep_delta AS
# MAGIC SELECT
# MAGIC   TRIM(rep_emp_id)                                              AS rep_emp_id,
# MAGIC   TRIM(rep_name)                                                AS rep_name,
# MAGIC   TRIM(territory_code)                                          AS territory_code,
# MAGIC   TRIM(region)                                                  AS region,
# MAGIC   TRIM(role)                                                    AS role,
# MAGIC   CAST(effective_date AS DATE)                                  AS effective_date,
# MAGIC   current_timestamp()                                           AS _ingestion_timestamp,
# MAGIC   'src_sales_rep_delta.csv'                                    AS _source_file_name
# MAGIC FROM read_files('/Volumes/bv_commercial/bronze/source_files/src_sales_rep_delta.csv', format => 'csv', header => true);

# COMMAND ----------

# DBTITLE 1,Load Prescription Transactions
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- TRANSACTION TABLES (2): daily prescriptions
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.bronze_src_daily_prescriptions_may01 AS
# MAGIC SELECT
# MAGIC   CAST(trx_date AS DATE)                                        AS trx_date,
# MAGIC   CAST(npi_number AS INT)                                       AS npi_number,
# MAGIC   TRIM(facility_id)                                             AS facility_id,
# MAGIC   TRIM(ndc_code)                                               AS ndc_code,
# MAGIC   TRIM(rep_emp_id)                                              AS rep_emp_id,
# MAGIC   TRIM(channel)                                                 AS channel,
# MAGIC   CAST(trx_count AS INT)                                        AS trx_count,
# MAGIC   CAST(nrx_count AS INT)                                        AS nrx_count,
# MAGIC   CAST(units_dispensed AS INT)                                  AS units_dispensed,
# MAGIC   CAST(rebate_pct AS DOUBLE)                                    AS rebate_pct,
# MAGIC   current_timestamp()                                           AS _ingestion_timestamp,
# MAGIC   'src_daily_prescriptions_may01.csv'                           AS _source_file_name
# MAGIC FROM read_files('/Volumes/bv_commercial/bronze/source_files/src_daily_prescriptions_may01.csv', format => 'csv', header => true);
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.bronze.bronze_src_daily_prescriptions_may16 AS
# MAGIC SELECT
# MAGIC   CAST(trx_date AS DATE)                                        AS trx_date,
# MAGIC   CAST(npi_number AS INT)                                       AS npi_number,
# MAGIC   TRIM(facility_id)                                             AS facility_id,
# MAGIC   TRIM(ndc_code)                                               AS ndc_code,
# MAGIC   TRIM(rep_emp_id)                                              AS rep_emp_id,
# MAGIC   TRIM(channel)                                                 AS channel,
# MAGIC   CAST(trx_count AS INT)                                        AS trx_count,
# MAGIC   CAST(nrx_count AS INT)                                        AS nrx_count,
# MAGIC   CAST(units_dispensed AS INT)                                  AS units_dispensed,
# MAGIC   CAST(rebate_pct AS DOUBLE)                                    AS rebate_pct,
# MAGIC   current_timestamp()                                           AS _ingestion_timestamp,
# MAGIC   'src_daily_prescriptions_may16.csv'                           AS _source_file_name
# MAGIC FROM read_files('/Volumes/bv_commercial/bronze/source_files/src_daily_prescriptions_may16.csv', format => 'csv', header => true);

# COMMAND ----------

# DBTITLE 1,Verify Bronze Row Counts
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- VERIFY: row counts vs expected
# MAGIC -- ============================================================
# MAGIC SELECT 'bronze_src_calendar' AS table_name, COUNT(*) AS row_count, 92 AS expected FROM bv_commercial.bronze.bronze_src_calendar
# MAGIC UNION ALL SELECT 'bronze_src_hcp', COUNT(*), 50 FROM bv_commercial.bronze.bronze_src_hcp
# MAGIC UNION ALL SELECT 'bronze_src_hco', COUNT(*), 25 FROM bv_commercial.bronze.bronze_src_hco
# MAGIC UNION ALL SELECT 'bronze_src_product', COUNT(*), 25 FROM bv_commercial.bronze.bronze_src_product
# MAGIC UNION ALL SELECT 'bronze_src_sales_rep', COUNT(*), 25 FROM bv_commercial.bronze.bronze_src_sales_rep
# MAGIC UNION ALL SELECT 'bronze_src_sales_rep_delta', COUNT(*), 25 FROM bv_commercial.bronze.bronze_src_sales_rep_delta
# MAGIC UNION ALL SELECT 'bronze_src_daily_prescriptions', COUNT(*), 200 FROM bv_commercial.bronze.bronze_src_daily_prescriptions
# MAGIC ORDER BY table_name;

# COMMAND ----------

