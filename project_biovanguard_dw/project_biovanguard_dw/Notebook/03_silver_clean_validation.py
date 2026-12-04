# Databricks notebook source
# DBTITLE 1,Silver Validation Overview
# MAGIC %md
# MAGIC # 02 — Silver Layer: Validation, Cleaning & Standardization
# MAGIC
# MAGIC Builds the 8 clean silver tables from bronze (TRIM strings, standardized CASTs) and runs the validation suite:
# MAGIC
# MAGIC * **Count reconciliation** — bronze vs silver row counts (8 checks)
# MAGIC * **Duplicate detection** — business-key uniqueness (6 checks)
# MAGIC * **Referential integrity** — every prescription references a valid HCP / HCO / product / rep (8 checks)
# MAGIC * **Null/blank scan** — business-key columns
# MAGIC * **Audit trail** — all check results land in `bv_commercial.silver.validation_results`; rejected rows (if any) would land in `bv_commercial.silver.rejected_records`
# MAGIC
# MAGIC Run order: **01 → 02 → 03 → 04**

# COMMAND ----------

# DBTITLE 1,Create Audit Tables
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- AUDIT TABLES
# MAGIC -- ============================================================
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.silver.validation_results (
# MAGIC   validation_id        STRING,
# MAGIC   validation_type       STRING,
# MAGIC   table_name            STRING,
# MAGIC   check_description     STRING,
# MAGIC   expected_value        STRING,
# MAGIC   actual_value          STRING,
# MAGIC   status                STRING,
# MAGIC   failed_records        BIGINT,
# MAGIC   validation_timestamp  TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.silver.rejected_records (
# MAGIC   rejection_id         STRING,
# MAGIC   source_table         STRING,
# MAGIC   rejection_reason     STRING,
# MAGIC   rejected_data        STRING,
# MAGIC   rejection_timestamp  TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC -- Fresh run: clear previous check results
# MAGIC DELETE FROM bv_commercial.silver.validation_results;

# COMMAND ----------

# DBTITLE 1,Build Silver Reference Tables
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- SILVER REFERENCE TABLES (TRIM + standardized CASTs)
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.silver.silver_calendar AS
# MAGIC SELECT CAST(calendar_date AS DATE) AS calendar_date, CAST(day_of_week AS INT) AS day_of_week,
# MAGIC        TRIM(day_name) AS day_name, CAST(month_number AS INT) AS month_number, TRIM(month_name) AS month_name,
# MAGIC        TRIM(quarter) AS quarter, CAST(year AS INT) AS year, TRIM(is_weekend) AS is_weekend,
# MAGIC        _ingestion_timestamp, _source_file_name
# MAGIC FROM bv_commercial.bronze.bronze_src_calendar;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.silver.silver_hcp AS
# MAGIC SELECT CAST(npi_number AS BIGINT) AS npi_number, TRIM(first_name) AS first_name, TRIM(last_name) AS last_name,
# MAGIC        TRIM(specialty) AS specialty, TRIM(state_license_number) AS state_license_number,
# MAGIC        _ingestion_timestamp, _source_file_name
# MAGIC FROM bv_commercial.bronze.bronze_src_hcp;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.silver.silver_hco AS
# MAGIC SELECT TRIM(facility_id) AS facility_id, TRIM(facility_name) AS facility_name, TRIM(facility_type) AS facility_type,
# MAGIC        TRIM(city) AS city, TRIM(state) AS state, CAST(zip_code AS INT) AS zip_code,
# MAGIC        _ingestion_timestamp, _source_file_name
# MAGIC FROM bv_commercial.bronze.bronze_src_hco;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.silver.silver_product AS
# MAGIC SELECT TRIM(ndc_code) AS ndc_code, TRIM(brand_name) AS brand_name, TRIM(dosage_form) AS dosage_form,
# MAGIC        TRIM(strength) AS strength, TRIM(therapeutic_class) AS therapeutic_class,
# MAGIC        CAST(wac_price AS DECIMAL(10,2)) AS wac_price,
# MAGIC        _ingestion_timestamp, _source_file_name
# MAGIC FROM bv_commercial.bronze.bronze_src_product;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.silver.silver_sales_rep AS
# MAGIC SELECT TRIM(rep_emp_id) AS rep_emp_id, TRIM(rep_name) AS rep_name, TRIM(territory_code) AS territory_code,
# MAGIC        TRIM(region) AS region, TRIM(role) AS role, CAST(effective_date AS DATE) AS effective_date,
# MAGIC        _ingestion_timestamp, _source_file_name
# MAGIC FROM bv_commercial.bronze.bronze_src_sales_rep;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.silver.silver_sales_rep_delta AS
# MAGIC SELECT TRIM(rep_emp_id) AS rep_emp_id, TRIM(rep_name) AS rep_name, TRIM(territory_code) AS territory_code,
# MAGIC        TRIM(region) AS region, TRIM(role) AS role, CAST(effective_date AS DATE) AS effective_date,
# MAGIC        _ingestion_timestamp, _source_file_name
# MAGIC FROM bv_commercial.bronze.bronze_src_sales_rep_delta;

# COMMAND ----------

# DBTITLE 1,Build Silver Transaction Tables
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- SILVER TRANSACTION TABLES
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.silver.silver_prescriptions_may01 AS
# MAGIC SELECT CAST(trx_date AS DATE) AS trx_date, CAST(npi_number AS BIGINT) AS npi_number,
# MAGIC        TRIM(facility_id) AS facility_id, TRIM(ndc_code) AS ndc_code, TRIM(rep_emp_id) AS rep_emp_id,
# MAGIC        TRIM(channel) AS channel, CAST(trx_count AS INT) AS trx_count, CAST(nrx_count AS INT) AS nrx_count,
# MAGIC        CAST(units_dispensed AS INT) AS units_dispensed, CAST(rebate_pct AS DECIMAL(10,4)) AS rebate_pct,
# MAGIC        _ingestion_timestamp, _source_file_name
# MAGIC FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.silver.silver_prescriptions_may16 AS
# MAGIC SELECT CAST(trx_date AS DATE) AS trx_date, CAST(npi_number AS BIGINT) AS npi_number,
# MAGIC        TRIM(facility_id) AS facility_id, TRIM(ndc_code) AS ndc_code, TRIM(rep_emp_id) AS rep_emp_id,
# MAGIC        TRIM(channel) AS channel, CAST(trx_count AS INT) AS trx_count, CAST(nrx_count AS INT) AS nrx_count,
# MAGIC        CAST(units_dispensed AS INT) AS units_dispensed, CAST(rebate_pct AS DECIMAL(10,4)) AS rebate_pct,
# MAGIC        _ingestion_timestamp, _source_file_name
# MAGIC FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16;

# COMMAND ----------

# DBTITLE 1,Run Count Reconciliation Checks
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- CHECK 1: COUNT RECONCILIATION (bronze vs silver, vs expected)
# MAGIC -- ============================================================
# MAGIC
# MAGIC INSERT INTO bv_commercial.silver.validation_results
# MAGIC WITH counts AS (
# MAGIC   SELECT 'silver_calendar' t, (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_calendar) bronze_cnt,
# MAGIC          (SELECT COUNT(*) FROM bv_commercial.silver.silver_calendar) silver_cnt, 92 expected_cnt
# MAGIC   UNION ALL SELECT 'silver_hcp', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hcp),
# MAGIC          (SELECT COUNT(*) FROM bv_commercial.silver.silver_hcp), 50
# MAGIC   UNION ALL SELECT 'silver_hco', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hco),
# MAGIC          (SELECT COUNT(*) FROM bv_commercial.silver.silver_hco), 25
# MAGIC   UNION ALL SELECT 'silver_product', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_product),
# MAGIC          (SELECT COUNT(*) FROM bv_commercial.silver.silver_product), 25
# MAGIC   UNION ALL SELECT 'silver_sales_rep', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep),
# MAGIC          (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep), 25
# MAGIC   UNION ALL SELECT 'silver_sales_rep_delta', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep_delta),
# MAGIC          (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep_delta), 25
# MAGIC   UNION ALL SELECT 'silver_prescriptions_may01', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01),
# MAGIC          (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may01), 100
# MAGIC   UNION ALL SELECT 'silver_prescriptions_may16', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16),
# MAGIC          (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may16), 100
# MAGIC )
# MAGIC SELECT concat('CNT-', c.t, '-04') AS validation_id,
# MAGIC        'COUNT_RECONCILIATION' AS validation_type,
# MAGIC        c.t AS table_name,
# MAGIC        'Bronze = silver = expected row count' AS check_description,
# MAGIC        cast(c.expected_cnt AS STRING) AS expected_value,
# MAGIC        cast(c.silver_cnt AS STRING) AS actual_value,
# MAGIC        CASE WHEN c.bronze_cnt = c.silver_cnt AND c.silver_cnt = c.expected_cnt THEN 'PASS' ELSE 'FAIL' END AS status,
# MAGIC        abs(c.silver_cnt - c.expected_cnt) AS failed_records,
# MAGIC        current_timestamp() AS validation_timestamp
# MAGIC FROM counts c;
# MAGIC
# MAGIC SELECT validation_type, status, COUNT(*) AS checks
# MAGIC FROM bv_commercial.silver.validation_results
# MAGIC GROUP BY validation_type, status ORDER BY validation_type, status;

# COMMAND ----------

# DBTITLE 1,Run Duplicate & RI Checks
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- CHECK 2: DUPLICATE BUSINESS KEYS
# MAGIC -- ============================================================
# MAGIC
# MAGIC INSERT INTO bv_commercial.silver.validation_results
# MAGIC WITH dups AS (
# MAGIC   SELECT 'silver_calendar' t, COUNT(*) - COUNT(DISTINCT calendar_date) dup_cnt FROM bv_commercial.silver.silver_calendar
# MAGIC   UNION ALL SELECT 'silver_hcp', COUNT(*) - COUNT(DISTINCT npi_number) FROM bv_commercial.silver.silver_hcp
# MAGIC   UNION ALL SELECT 'silver_hco', COUNT(*) - COUNT(DISTINCT facility_id) FROM bv_commercial.silver.silver_hco
# MAGIC   UNION ALL SELECT 'silver_product', COUNT(*) - COUNT(DISTINCT ndc_code) FROM bv_commercial.silver.silver_product
# MAGIC   UNION ALL SELECT 'silver_sales_rep', COUNT(*) - COUNT(DISTINCT rep_emp_id) FROM bv_commercial.silver.silver_sales_rep
# MAGIC   UNION ALL SELECT 'silver_sales_rep_delta', COUNT(*) - COUNT(DISTINCT rep_emp_id) FROM bv_commercial.silver.silver_sales_rep_delta
# MAGIC )
# MAGIC SELECT concat('DUP-', d.t, '-07') AS validation_id,
# MAGIC        'DUPLICATE_CHECK' AS validation_type,
# MAGIC        d.t AS table_name,
# MAGIC        'No duplicate business keys' AS check_description,
# MAGIC        '0' AS expected_value,
# MAGIC        cast(d.dup_cnt AS STRING) AS actual_value,
# MAGIC        CASE WHEN d.dup_cnt = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
# MAGIC        d.dup_cnt AS failed_records,
# MAGIC        current_timestamp() AS validation_timestamp
# MAGIC FROM dups d;
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- CHECK 3: REFERENTIAL INTEGRITY (prescriptions -> parents)
# MAGIC -- ============================================================
# MAGIC
# MAGIC INSERT INTO bv_commercial.silver.validation_results
# MAGIC WITH ri AS (
# MAGIC   SELECT 'hcp' fk, 'silver_prescriptions_may01' t, COUNT(*) bad
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may01 p
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bv_commercial.silver.silver_hcp h WHERE h.npi_number = p.npi_number)
# MAGIC   UNION ALL SELECT 'hcp', 'silver_prescriptions_may16', COUNT(*)
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may16 p
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bv_commercial.silver.silver_hcp h WHERE h.npi_number = p.npi_number)
# MAGIC   UNION ALL SELECT 'hco', 'silver_prescriptions_may01', COUNT(*)
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may01 p
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bv_commercial.silver.silver_hco o WHERE o.facility_id = p.facility_id)
# MAGIC   UNION ALL SELECT 'hco', 'silver_prescriptions_may16', COUNT(*)
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may16 p
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bv_commercial.silver.silver_hco o WHERE o.facility_id = p.facility_id)
# MAGIC   UNION ALL SELECT 'product', 'silver_prescriptions_may01', COUNT(*)
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may01 p
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bv_commercial.silver.silver_product pr WHERE pr.ndc_code = p.ndc_code)
# MAGIC   UNION ALL SELECT 'product', 'silver_prescriptions_may16', COUNT(*)
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may16 p
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bv_commercial.silver.silver_product pr WHERE pr.ndc_code = p.ndc_code)
# MAGIC   UNION ALL SELECT 'rep', 'silver_prescriptions_may01', COUNT(*)
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may01 p
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bv_commercial.silver.silver_sales_rep r WHERE r.rep_emp_id = p.rep_emp_id)
# MAGIC   UNION ALL SELECT 'rep', 'silver_prescriptions_may16', COUNT(*)
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may16 p
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bv_commercial.silver.silver_sales_rep r WHERE r.rep_emp_id = p.rep_emp_id)
# MAGIC )
# MAGIC SELECT concat('RI-', upper(r.fk), '-', r.t) AS validation_id,
# MAGIC        'REFERENTIAL_INTEGRITY' AS validation_type,
# MAGIC        r.t AS table_name,
# MAGIC        concat('All ', r.fk, ' references resolve to parent table') AS check_description,
# MAGIC        '0' AS expected_value,
# MAGIC        cast(r.bad AS STRING) AS actual_value,
# MAGIC        CASE WHEN r.bad = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
# MAGIC        r.bad AS failed_records,
# MAGIC        current_timestamp() AS validation_timestamp
# MAGIC FROM ri r;

# COMMAND ----------

# DBTITLE 1,Null Checks & Validation Summary
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- CHECK 4: NULL / BLANK scan on key columns
# MAGIC -- ============================================================
# MAGIC
# MAGIC INSERT INTO bv_commercial.silver.validation_results
# MAGIC SELECT 'NULL-GEN-08' AS validation_id,
# MAGIC        'NULL_CHECK' AS validation_type,
# MAGIC        'all_silver_tables' AS table_name,
# MAGIC        'No NULLs or blanks in any business-key column' AS check_description,
# MAGIC        '0' AS expected_value,
# MAGIC        cast(t.bad_total AS STRING) AS actual_value,
# MAGIC        CASE WHEN t.bad_total = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
# MAGIC        t.bad_total AS failed_records,
# MAGIC        current_timestamp() AS validation_timestamp
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_calendar        WHERE calendar_date IS NULL) +
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_hcp              WHERE npi_number IS NULL OR TRIM(first_name) = '' OR TRIM(last_name) = '') +
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_hco              WHERE TRIM(facility_id) = '') +
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_product           WHERE TRIM(ndc_code) = '' OR wac_price IS NULL) +
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep         WHERE TRIM(rep_emp_id) = '' OR effective_date IS NULL) +
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep_delta   WHERE TRIM(rep_emp_id) = '' OR effective_date IS NULL) +
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may01
# MAGIC        WHERE trx_date IS NULL OR npi_number IS NULL OR TRIM(facility_id) = '' OR TRIM(ndc_code) = '' OR TRIM(rep_emp_id) = '') +
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may16
# MAGIC        WHERE trx_date IS NULL OR npi_number IS NULL OR TRIM(facility_id) = '' OR TRIM(ndc_code) = '' OR TRIM(rep_emp_id) = '')
# MAGIC     AS bad_total
# MAGIC ) t;
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- VALIDATION SUMMARY
# MAGIC -- ============================================================
# MAGIC SELECT status, COUNT(*) AS check_count, SUM(failed_records) AS failed_records
# MAGIC FROM bv_commercial.silver.validation_results
# MAGIC GROUP BY status
# MAGIC ORDER BY status;

# COMMAND ----------

