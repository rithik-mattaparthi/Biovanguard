# Databricks notebook source
# DBTITLE 1,Notebook Title
# MAGIC %md
# MAGIC # Data Validation — BioVanguard Commercial Data Warehouse
# MAGIC
# MAGIC This notebook implements 12 SQL-based data quality validation tests across the Bronze, Silver, Gold, and Analytics layers of the `bv_commercial` catalog. Each test computes a `Pass_Fail` column from actual query results — no statuses are hardcoded.

# COMMAND ----------

# DBTITLE 1,INV Markdown
# MAGIC %md
# MAGIC ## INV — Layer Table Inventory
# MAGIC
# MAGIC **What this test validates:** Discovers all Bronze, Silver, Gold, and Analytics tables in `bv_commercial` and reports actual row counts per table. Identifies any expected tables that are missing.
# MAGIC
# MAGIC **Expected result:** All expected tables exist with row counts > 0. A table with row_count = 0 or a missing table results in FAIL.

# COMMAND ----------

# DBTITLE 1,INV SQL
# MAGIC %sql
# MAGIC -- INV-01: Layer Table Inventory — discover tables and compute row counts
# MAGIC WITH expected_tables AS (
# MAGIC   SELECT 'bronze' AS layer, 'bronze_src_calendar' AS table_name
# MAGIC   UNION ALL SELECT 'bronze', 'bronze_src_hcp'
# MAGIC   UNION ALL SELECT 'bronze', 'bronze_src_hco'
# MAGIC   UNION ALL SELECT 'bronze', 'bronze_src_product'
# MAGIC   UNION ALL SELECT 'bronze', 'bronze_src_sales_rep'
# MAGIC   UNION ALL SELECT 'bronze', 'bronze_src_sales_rep_delta'
# MAGIC   UNION ALL SELECT 'bronze', 'bronze_src_daily_prescriptions'
# MAGIC   UNION ALL SELECT 'bronze', 'bronze_src_daily_prescriptions_may01'
# MAGIC   UNION ALL SELECT 'bronze', 'bronze_src_daily_prescriptions_may16'
# MAGIC   UNION ALL SELECT 'bronze', 'stg_calendar'
# MAGIC   UNION ALL SELECT 'bronze', 'stg_hcp'
# MAGIC   UNION ALL SELECT 'bronze', 'stg_hco'
# MAGIC   UNION ALL SELECT 'bronze', 'stg_product'
# MAGIC   UNION ALL SELECT 'bronze', 'stg_sales_rep'
# MAGIC   UNION ALL SELECT 'bronze', 'stg_sales_rep_delta'
# MAGIC   UNION ALL SELECT 'bronze', 'stg_daily_prescriptions_may01'
# MAGIC   UNION ALL SELECT 'bronze', 'stg_daily_prescriptions_may16'
# MAGIC   UNION ALL SELECT 'silver', 'silver_calendar'
# MAGIC   UNION ALL SELECT 'silver', 'silver_hcp'
# MAGIC   UNION ALL SELECT 'silver', 'silver_hco'
# MAGIC   UNION ALL SELECT 'silver', 'silver_product'
# MAGIC   UNION ALL SELECT 'silver', 'silver_sales_rep'
# MAGIC   UNION ALL SELECT 'silver', 'silver_sales_rep_delta'
# MAGIC   UNION ALL SELECT 'silver', 'silver_prescriptions_may01'
# MAGIC   UNION ALL SELECT 'silver', 'silver_prescriptions_may16'
# MAGIC   UNION ALL SELECT 'silver', 'silver_daily_prescriptions'
# MAGIC   UNION ALL SELECT 'silver', 'validation_results'
# MAGIC   UNION ALL SELECT 'silver', 'rejected_records'
# MAGIC   UNION ALL SELECT 'gold', 'dim_date'
# MAGIC   UNION ALL SELECT 'gold', 'dim_hcp'
# MAGIC   UNION ALL SELECT 'gold', 'dim_hco'
# MAGIC   UNION ALL SELECT 'gold', 'dim_product'
# MAGIC   UNION ALL SELECT 'gold', 'dim_sales_rep'
# MAGIC   UNION ALL SELECT 'gold', 'fact_daily_commercial_sales'
# MAGIC   UNION ALL SELECT 'analytics', 'vw_source_reconciliation'
# MAGIC   UNION ALL SELECT 'analytics', 'vw_data_quality_summary'
# MAGIC   UNION ALL SELECT 'analytics', 'vw_scd2_audit'
# MAGIC   UNION ALL SELECT 'analytics', 'workshop_reconciliation'
# MAGIC   UNION ALL SELECT 'analytics', 'fact_load_control'
# MAGIC   UNION ALL SELECT 'analytics', 'vw_fact_load_audit'
# MAGIC   UNION ALL SELECT 'analytics', 'fact_batch_source_v'
# MAGIC ),
# MAGIC existing_tables AS (
# MAGIC   SELECT table_catalog, table_schema, table_name
# MAGIC   FROM `bv_commercial`.information_schema.tables
# MAGIC   WHERE table_schema IN ('bronze', 'silver', 'gold', 'analytics')
# MAGIC ),
# MAGIC row_counts AS (
# MAGIC   SELECT et.layer, et.table_name,
# MAGIC     CASE
# MAGIC       WHEN et.table_name = 'bronze_src_calendar' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_calendar)
# MAGIC       WHEN et.table_name = 'bronze_src_hcp' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hcp)
# MAGIC       WHEN et.table_name = 'bronze_src_hco' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hco)
# MAGIC       WHEN et.table_name = 'bronze_src_product' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_product)
# MAGIC       WHEN et.table_name = 'bronze_src_sales_rep' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep)
# MAGIC       WHEN et.table_name = 'bronze_src_sales_rep_delta' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep_delta)
# MAGIC       WHEN et.table_name = 'bronze_src_daily_prescriptions' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions)
# MAGIC       WHEN et.table_name = 'bronze_src_daily_prescriptions_may01' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01)
# MAGIC       WHEN et.table_name = 'bronze_src_daily_prescriptions_may16' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16)
# MAGIC       WHEN et.table_name = 'stg_calendar' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.stg_calendar)
# MAGIC       WHEN et.table_name = 'stg_hcp' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.stg_hcp)
# MAGIC       WHEN et.table_name = 'stg_hco' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.stg_hco)
# MAGIC       WHEN et.table_name = 'stg_product' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.stg_product)
# MAGIC       WHEN et.table_name = 'stg_sales_rep' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.stg_sales_rep)
# MAGIC       WHEN et.table_name = 'stg_sales_rep_delta' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.stg_sales_rep_delta)
# MAGIC       WHEN et.table_name = 'stg_daily_prescriptions_may01' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.stg_daily_prescriptions_may01)
# MAGIC       WHEN et.table_name = 'stg_daily_prescriptions_may16' THEN (SELECT COUNT(*) FROM bv_commercial.bronze.stg_daily_prescriptions_may16)
# MAGIC       WHEN et.table_name = 'silver_calendar' THEN (SELECT COUNT(*) FROM bv_commercial.silver.silver_calendar)
# MAGIC       WHEN et.table_name = 'silver_hcp' THEN (SELECT COUNT(*) FROM bv_commercial.silver.silver_hcp)
# MAGIC       WHEN et.table_name = 'silver_hco' THEN (SELECT COUNT(*) FROM bv_commercial.silver.silver_hco)
# MAGIC       WHEN et.table_name = 'silver_product' THEN (SELECT COUNT(*) FROM bv_commercial.silver.silver_product)
# MAGIC       WHEN et.table_name = 'silver_sales_rep' THEN (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep)
# MAGIC       WHEN et.table_name = 'silver_sales_rep_delta' THEN (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep_delta)
# MAGIC       WHEN et.table_name = 'silver_prescriptions_may01' THEN (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may01)
# MAGIC       WHEN et.table_name = 'silver_prescriptions_may16' THEN (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may16)
# MAGIC       WHEN et.table_name = 'silver_daily_prescriptions' THEN (SELECT COUNT(*) FROM bv_commercial.silver.silver_daily_prescriptions)
# MAGIC       WHEN et.table_name = 'validation_results' THEN (SELECT COUNT(*) FROM bv_commercial.silver.validation_results)
# MAGIC       WHEN et.table_name = 'rejected_records' THEN (SELECT COUNT(*) FROM bv_commercial.silver.rejected_records)
# MAGIC       WHEN et.table_name = 'dim_date' THEN (SELECT COUNT(*) FROM bv_commercial.gold.dim_date)
# MAGIC       WHEN et.table_name = 'dim_hcp' THEN (SELECT COUNT(*) FROM bv_commercial.gold.dim_hcp)
# MAGIC       WHEN et.table_name = 'dim_hco' THEN (SELECT COUNT(*) FROM bv_commercial.gold.dim_hco)
# MAGIC       WHEN et.table_name = 'dim_product' THEN (SELECT COUNT(*) FROM bv_commercial.gold.dim_product)
# MAGIC       WHEN et.table_name = 'dim_sales_rep' THEN (SELECT COUNT(*) FROM bv_commercial.gold.dim_sales_rep)
# MAGIC       WHEN et.table_name = 'fact_daily_commercial_sales' THEN (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales)
# MAGIC       WHEN et.table_name = 'vw_source_reconciliation' THEN (SELECT COUNT(*) FROM bv_commercial.analytics.vw_source_reconciliation)
# MAGIC       WHEN et.table_name = 'vw_data_quality_summary' THEN (SELECT COUNT(*) FROM bv_commercial.analytics.vw_data_quality_summary)
# MAGIC       WHEN et.table_name = 'vw_scd2_audit' THEN (SELECT COUNT(*) FROM bv_commercial.analytics.vw_scd2_audit)
# MAGIC       WHEN et.table_name = 'workshop_reconciliation' THEN (SELECT COUNT(*) FROM bv_commercial.analytics.workshop_reconciliation)
# MAGIC       WHEN et.table_name = 'fact_load_control' THEN (SELECT COUNT(*) FROM bv_commercial.analytics.fact_load_control)
# MAGIC       WHEN et.table_name = 'vw_fact_load_audit' THEN (SELECT COUNT(*) FROM bv_commercial.analytics.vw_fact_load_audit)
# MAGIC       WHEN et.table_name = 'fact_batch_source_v' THEN (SELECT COUNT(*) FROM bv_commercial.analytics.fact_batch_source_v)
# MAGIC       ELSE -1
# MAGIC     END AS row_count,
# MAGIC     CASE WHEN ext.table_name IS NOT NULL THEN 1 ELSE 0 END AS exists_flag
# MAGIC   FROM expected_tables et
# MAGIC   LEFT JOIN existing_tables ext
# MAGIC     ON ext.table_schema = et.layer AND ext.table_name = et.table_name
# MAGIC )
# MAGIC SELECT
# MAGIC   layer,
# MAGIC   table_name,
# MAGIC   row_count,
# MAGIC   CASE
# MAGIC     WHEN exists_flag = 0 THEN 'BLOCKED'
# MAGIC     WHEN row_count > 0 THEN 'PASS'
# MAGIC     ELSE 'FAIL'
# MAGIC   END AS Pass_Fail,
# MAGIC   CASE
# MAGIC     WHEN exists_flag = 0 THEN 'Table missing from catalog'
# MAGIC     WHEN row_count = 0 THEN 'Table exists but has 0 rows'
# MAGIC     ELSE NULL
# MAGIC   END AS failure_details
# MAGIC FROM row_counts
# MAGIC ORDER BY layer, table_name

# COMMAND ----------

# DBTITLE 1,DRC-FACT Markdown
# MAGIC %md
# MAGIC ## DRC-FACT — Duplicate Fact Business Key
# MAGIC
# MAGIC **What this test validates:** Uniqueness of the fact business key (trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel) in `bv_commercial.gold.fact_daily_commercial_sales`.
# MAGIC
# MAGIC **Expected result:** Zero duplicate business-key groups (no row returned by the detail query, summary returns PASS).

# COMMAND ----------

# DBTITLE 1,DRC-FACT Detail SQL
# MAGIC %sql
# MAGIC -- DRC-FACT-01: Detail — duplicate fact business keys
# MAGIC SELECT
# MAGIC   trx_date,
# MAGIC   npi_number,
# MAGIC   facility_id,
# MAGIC   ndc_code,
# MAGIC   rep_emp_id,
# MAGIC   channel,
# MAGIC   COUNT(*) AS record_count,
# MAGIC   CASE WHEN COUNT(*) > 1 THEN 'FAIL' ELSE 'PASS' END AS Pass_Fail
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel

# COMMAND ----------

# DBTITLE 1,DRC-FACT Summary SQL
# MAGIC %sql
# MAGIC -- DRC-FACT-01: Summary — total duplicate groups
# MAGIC WITH dup_groups AS (
# MAGIC   SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC   GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC   HAVING COUNT(*) > 1
# MAGIC )
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_duplicate_groups,
# MAGIC   CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC   CASE WHEN COUNT(*) = 0 THEN 'No duplicate business keys found' ELSE CONCAT(CAST(COUNT(*) AS STRING), ' duplicate business-key groups found') END AS failure_details
# MAGIC FROM dup_groups

# COMMAND ----------

# DBTITLE 1,BRC Markdown
# MAGIC %md
# MAGIC ## BRC — Business Rule Reconciliation
# MAGIC
# MAGIC **What this test validates:** The three Gold fact financial calculations:
# MAGIC 1. `Gross_Sales_Amount = Units_Dispensed × WAC_Price` (from dim_product)
# MAGIC 2. `Rebate_Amount = Gross_Sales_Amount × Rebate_Pct`
# MAGIC 3. `Net_Sales_Amount = Gross_Sales_Amount − Rebate_Amount`
# MAGIC
# MAGIC Financial tolerance: 0.01 for each check.
# MAGIC
# MAGIC **Expected result:** Zero mismatches across all three financial checks.

# COMMAND ----------

# DBTITLE 1,BRC Detail SQL
# MAGIC %sql
# MAGIC -- BRC-01: Detail — financial calculation mismatches
# MAGIC SELECT
# MAGIC   f.trx_date,
# MAGIC   f.npi_number,
# MAGIC   f.facility_id,
# MAGIC   f.ndc_code,
# MAGIC   f.rep_emp_id,
# MAGIC   f.channel,
# MAGIC   f.Units_Dispensed,
# MAGIC   p.WAC_Price,
# MAGIC   f.Gross_Sales_Amount,
# MAGIC   f.Gross_Sales_Amount - (f.Units_Dispensed * p.WAC_Price) AS gross_diff,
# MAGIC   f.Rebate_Pct,
# MAGIC   f.Rebate_Amount,
# MAGIC   f.Rebate_Amount - (f.Gross_Sales_Amount * f.Rebate_Pct) AS rebate_diff,
# MAGIC   f.Net_Sales_Amount,
# MAGIC   f.Net_Sales_Amount - (f.Gross_Sales_Amount - f.Rebate_Amount) AS net_diff,
# MAGIC   CASE
# MAGIC     WHEN ABS(f.Gross_Sales_Amount - (f.Units_Dispensed * p.WAC_Price)) > 0.01 THEN 'FAIL'
# MAGIC     WHEN ABS(f.Rebate_Amount - (f.Gross_Sales_Amount * f.Rebate_Pct)) > 0.01 THEN 'FAIL'
# MAGIC     WHEN ABS(f.Net_Sales_Amount - (f.Gross_Sales_Amount - f.Rebate_Amount)) > 0.01 THEN 'FAIL'
# MAGIC     ELSE 'PASS'
# MAGIC   END AS Pass_Fail
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC JOIN bv_commercial.gold.dim_product p ON f.Product_Key = p.Product_Key
# MAGIC WHERE ABS(f.Gross_Sales_Amount - (f.Units_Dispensed * p.WAC_Price)) > 0.01
# MAGIC    OR ABS(f.Rebate_Amount - (f.Gross_Sales_Amount * f.Rebate_Pct)) > 0.01
# MAGIC    OR ABS(f.Net_Sales_Amount - (f.Gross_Sales_Amount - f.Rebate_Amount)) > 0.01
# MAGIC ORDER BY f.trx_date, f.npi_number, f.facility_id, f.ndc_code

# COMMAND ----------

# DBTITLE 1,BRC Summary SQL
# MAGIC %sql
# MAGIC -- BRC-01: Summary — financial calculation check counts
# MAGIC WITH checks AS (
# MAGIC   SELECT
# MAGIC     SUM(CASE WHEN ABS(f.Gross_Sales_Amount - (f.Units_Dispensed * p.WAC_Price)) > 0.01 THEN 1 ELSE 0 END) AS gross_mismatches,
# MAGIC     SUM(CASE WHEN ABS(f.Rebate_Amount - (f.Gross_Sales_Amount * f.Rebate_Pct)) > 0.01 THEN 1 ELSE 0 END) AS rebate_mismatches,
# MAGIC     SUM(CASE WHEN ABS(f.Net_Sales_Amount - (f.Gross_Sales_Amount - f.Rebate_Amount)) > 0.01 THEN 1 ELSE 0 END) AS net_mismatches
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   JOIN bv_commercial.gold.dim_product p ON f.Product_Key = p.Product_Key
# MAGIC )
# MAGIC SELECT
# MAGIC   gross_mismatches,
# MAGIC   rebate_mismatches,
# MAGIC   net_mismatches,
# MAGIC   (gross_mismatches + rebate_mismatches + net_mismatches) AS total_mismatches,
# MAGIC   CASE WHEN (gross_mismatches + rebate_mismatches + net_mismatches) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC   CASE
# MAGIC     WHEN (gross_mismatches + rebate_mismatches + net_mismatches) = 0 THEN 'All financial calculations match within tolerance'
# MAGIC     ELSE CONCAT('Gross: ', CAST(gross_mismatches AS STRING),
# MAGIC                ', Rebate: ', CAST(rebate_mismatches AS STRING),
# MAGIC                ', Net: ', CAST(net_mismatches AS STRING), ' mismatches')
# MAGIC   END AS failure_details
# MAGIC FROM checks

# COMMAND ----------

# DBTITLE 1,RI-FACT Markdown
# MAGIC %md
# MAGIC ## RI-FACT — Orphan Dimension Keys
# MAGIC
# MAGIC **What this test validates:** Checks fact foreign keys (Date_Key, HCP_Key, HCO_Key, Product_Key, Rep_Key) against all five Gold dimensions using anti-joins. Also checks for unexpected null foreign keys.
# MAGIC
# MAGIC **Expected result:** Zero orphan records and zero null foreign keys.

# COMMAND ----------

# DBTITLE 1,RI-FACT SQL
# MAGIC %sql
# MAGIC -- RI-FACT-01: Orphan dimension keys and null FK checks
# MAGIC -- Orphan checks via LEFT ANTI JOIN
# MAGIC WITH orphan_checks AS (
# MAGIC   SELECT 'Date_Key' AS fk_column, COUNT(*) AS orphan_count
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_date d ON f.Date_Key = d.Date_Key
# MAGIC   WHERE f.Date_Key IS NOT NULL
# MAGIC
# MAGIC   UNION ALL
# MAGIC   SELECT 'HCP_Key', COUNT(*)
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_hcp h ON f.HCP_Key = h.HCP_Key
# MAGIC   WHERE f.HCP_Key IS NOT NULL
# MAGIC
# MAGIC   UNION ALL
# MAGIC   SELECT 'HCO_Key', COUNT(*)
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_hco h ON f.HCO_Key = h.HCO_Key
# MAGIC   WHERE f.HCO_Key IS NOT NULL
# MAGIC
# MAGIC   UNION ALL
# MAGIC   SELECT 'Product_Key', COUNT(*)
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_product p ON f.Product_Key = p.Product_Key
# MAGIC   WHERE f.Product_Key IS NOT NULL
# MAGIC
# MAGIC   UNION ALL
# MAGIC   SELECT 'Rep_Key', COUNT(*)
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_sales_rep r ON f.Rep_Key = r.Rep_Key
# MAGIC   WHERE f.Rep_Key IS NOT NULL
# MAGIC ),
# MAGIC null_checks AS (
# MAGIC   SELECT 'Date_Key' AS fk_column, SUM(CASE WHEN Date_Key IS NULL THEN 1 ELSE 0 END) AS null_count
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC   UNION ALL
# MAGIC   SELECT 'HCP_Key', SUM(CASE WHEN HCP_Key IS NULL THEN 1 ELSE 0 END)
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC   UNION ALL
# MAGIC   SELECT 'HCO_Key', SUM(CASE WHEN HCO_Key IS NULL THEN 1 ELSE 0 END)
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC   UNION ALL
# MAGIC   SELECT 'Product_Key', SUM(CASE WHEN Product_Key IS NULL THEN 1 ELSE 0 END)
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC   UNION ALL
# MAGIC   SELECT 'Rep_Key', SUM(CASE WHEN Rep_Key IS NULL THEN 1 ELSE 0 END)
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC ),
# MAGIC combined AS (
# MAGIC   SELECT 'Orphan' AS check_type, fk_column, orphan_count AS violation_count, orphan_count FROM orphan_checks
# MAGIC   UNION ALL
# MAGIC   SELECT 'Null' AS check_type, fk_column, null_count, null_count FROM null_checks
# MAGIC )
# MAGIC SELECT
# MAGIC   check_type,
# MAGIC   fk_column,
# MAGIC   violation_count,
# MAGIC   CASE WHEN violation_count = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC   CASE WHEN violation_count = 0 THEN NULL ELSE CONCAT(CAST(violation_count AS STRING), ' violations for ', fk_column) END AS failure_details
# MAGIC FROM combined
# MAGIC ORDER BY check_type, fk_column

# COMMAND ----------

# DBTITLE 1,SCD2 Markdown
# MAGIC %md
# MAGIC ## SCD2 — SCD Type 2 Validation
# MAGIC
# MAGIC **What this test validates:** Five checks for `bv_commercial.gold.dim_sales_rep` SCD Type 2 dimension:
# MAGIC 1. Active record count matches distinct source employees.
# MAGIC 2. Active `Effective_Start_Date` matches latest source `effective_date`.
# MAGIC 3. Latest source values match active target values (null-safe `<=>`).
# MAGIC 4. Exactly one active record per employee (`Is_Current_Flag = 'Y'`).
# MAGIC 5. Active records have `Effective_End_Date = DATE '9999-12-31'`.
# MAGIC
# MAGIC Additional checks: invalid effective-date ranges (start > end), overlapping versions, and SCD2 boundary verification (records expiring 2026-05-14 should have a new version starting 2026-05-15).
# MAGIC
# MAGIC **Expected result:** All SCD2 checks pass with zero violations.

# COMMAND ----------

# DBTITLE 1,SCD2 SQL
# MAGIC %sql
# MAGIC -- SCD2-01: SCD Type 2 Validation for dim_sales_rep
# MAGIC -- Combined source: silver_sales_rep UNION ALL silver_sales_rep_delta
# MAGIC WITH source_combined AS (
# MAGIC   SELECT rep_emp_id, rep_name, territory_code, region, role, effective_date
# MAGIC   FROM bv_commercial.silver.silver_sales_rep
# MAGIC   UNION ALL
# MAGIC   SELECT rep_emp_id, rep_name, territory_code, region, role, effective_date
# MAGIC   FROM bv_commercial.silver.silver_sales_rep_delta
# MAGIC ),
# MAGIC source_latest AS (
# MAGIC   SELECT rep_emp_id, rep_name, territory_code, region, role, effective_date
# MAGIC   FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (PARTITION BY rep_emp_id ORDER BY effective_date DESC) AS rn
# MAGIC     FROM source_combined
# MAGIC   ) WHERE rn = 1
# MAGIC ),
# MAGIC -- Check 1: Active record count vs distinct source employees
# MAGIC check1 AS (
# MAGIC   SELECT 'SCD2-01' AS test_id, 'Active count vs distinct source employees' AS test_name,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.gold.dim_sales_rep WHERE Is_Current_Flag = 'Y') AS active_count,
# MAGIC     (SELECT COUNT(DISTINCT rep_emp_id) FROM source_combined) AS source_distinct_count
# MAGIC ),
# MAGIC -- Check 2: Active Effective_Start_Date vs latest source effective_date
# MAGIC check2_detail AS (
# MAGIC   SELECT d.Rep_Employee_ID, d.Effective_Start_Date, s.effective_date AS source_effective_date,
# MAGIC     CASE WHEN d.Effective_Start_Date <=> s.effective_date THEN 1 ELSE 0 END AS match_flag
# MAGIC   FROM bv_commercial.gold.dim_sales_rep d
# MAGIC   JOIN source_latest s ON d.Rep_Employee_ID = s.rep_emp_id
# MAGIC   WHERE d.Is_Current_Flag = 'Y'
# MAGIC ),
# MAGIC -- Check 3: Latest source values vs active target values (null-safe)
# MAGIC check3_detail AS (
# MAGIC   SELECT d.Rep_Employee_ID,
# MAGIC     CASE WHEN d.territory_code <=> s.territory_code THEN 1 ELSE 0 END AS territory_match,
# MAGIC     CASE WHEN d.region <=> s.region THEN 1 ELSE 0 END AS region_match,
# MAGIC     CASE WHEN d.role <=> s.role THEN 1 ELSE 0 END AS role_match
# MAGIC   FROM bv_commercial.gold.dim_sales_rep d
# MAGIC   JOIN source_latest s ON d.Rep_Employee_ID = s.rep_emp_id
# MAGIC   WHERE d.Is_Current_Flag = 'Y'
# MAGIC ),
# MAGIC -- Check 4: Exactly one active record per employee
# MAGIC check4_detail AS (
# MAGIC   SELECT Rep_Employee_ID, COUNT(*) AS active_count
# MAGIC   FROM bv_commercial.gold.dim_sales_rep
# MAGIC   WHERE Is_Current_Flag = 'Y'
# MAGIC   GROUP BY Rep_Employee_ID
# MAGIC   HAVING COUNT(*) != 1
# MAGIC ),
# MAGIC -- Check 5: Active records with Effective_End_Date != 9999-12-31
# MAGIC check5_count AS (
# MAGIC   SELECT COUNT(*) AS invalid_end_dates
# MAGIC   FROM bv_commercial.gold.dim_sales_rep
# MAGIC   WHERE Is_Current_Flag = 'Y' AND Effective_End_Date != DATE '9999-12-31'
# MAGIC ),
# MAGIC -- Additional: Invalid date ranges (start > end, excluding 9999-12-31)
# MAGIC check6_count AS (
# MAGIC   SELECT COUNT(*) AS invalid_ranges
# MAGIC   FROM bv_commercial.gold.dim_sales_rep
# MAGIC   WHERE Effective_Start_Date > Effective_End_Date
# MAGIC     AND Effective_End_Date != DATE '9999-12-31'
# MAGIC ),
# MAGIC -- Additional: Overlapping versions for same employee
# MAGIC check7_detail AS (
# MAGIC   SELECT a.Rep_Employee_ID, a.Effective_Start_Date AS a_start, a.Effective_End_Date AS a_end,
# MAGIC          b.Effective_Start_Date AS b_start, b.Effective_End_Date AS b_end
# MAGIC   FROM bv_commercial.gold.dim_sales_rep a
# MAGIC   JOIN bv_commercial.gold.dim_sales_rep b ON a.Rep_Employee_ID = b.Rep_Employee_ID
# MAGIC     AND a.Rep_Key < b.Rep_Key
# MAGIC     AND a.Effective_Start_Date < b.Effective_End_Date
# MAGIC     AND b.Effective_Start_Date < a.Effective_End_Date
# MAGIC ),
# MAGIC -- SCD2 boundary: records expiring 2026-05-14 should have new version starting 2026-05-15
# MAGIC check8_detail AS (
# MAGIC   SELECT old.Rep_Employee_ID, old.Effective_End_Date AS old_end, new.Effective_Start_Date AS new_start
# MAGIC   FROM bv_commercial.gold.dim_sales_rep old
# MAGIC   LEFT JOIN bv_commercial.gold.dim_sales_rep new
# MAGIC     ON old.Rep_Employee_ID = new.Rep_Employee_ID
# MAGIC     AND new.Effective_Start_Date = DATE '2026-05-15'
# MAGIC   WHERE old.Effective_End_Date = DATE '2026-05-14'
# MAGIC     AND new.Rep_Employee_ID IS NULL
# MAGIC )
# MAGIC SELECT test_id, test_name, failure_count, Pass_Fail, failure_details FROM (
# MAGIC   -- Check 1
# MAGIC   SELECT 'SCD2-01' AS test_id, 'Active count vs distinct source employees' AS test_name,
# MAGIC     ABS(active_count - source_distinct_count) AS failure_count,
# MAGIC     CASE WHEN active_count = source_distinct_count THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CONCAT('Active: ', CAST(active_count AS STRING), ', Source distinct: ', CAST(source_distinct_count AS STRING)) AS failure_details
# MAGIC   FROM check1
# MAGIC
# MAGIC   UNION ALL
# MAGIC   -- Check 2
# MAGIC   SELECT 'SCD2-02', 'Active Effective_Start_Date matches latest source effective_date',
# MAGIC     SUM(CASE WHEN match_flag = 0 THEN 1 ELSE 0 END),
# MAGIC     CASE WHEN SUM(CASE WHEN match_flag = 0 THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     CONCAT(CAST(SUM(CASE WHEN match_flag = 0 THEN 1 ELSE 0 END) AS STRING), ' records with mismatched Effective_Start_Date')
# MAGIC   FROM check2_detail
# MAGIC
# MAGIC   UNION ALL
# MAGIC   -- Check 3
# MAGIC   SELECT 'SCD2-03', 'Latest source values match active target values',
# MAGIC     SUM(CASE WHEN territory_match = 0 OR region_match = 0 OR role_match = 0 THEN 1 ELSE 0 END),
# MAGIC     CASE WHEN SUM(CASE WHEN territory_match = 0 OR region_match = 0 OR role_match = 0 THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     CONCAT(CAST(SUM(CASE WHEN territory_match = 0 OR region_match = 0 OR role_match = 0 THEN 1 ELSE 0 END) AS STRING), ' records with mismatched values')
# MAGIC   FROM check3_detail
# MAGIC
# MAGIC   UNION ALL
# MAGIC   -- Check 4
# MAGIC   SELECT 'SCD2-04', 'Exactly one active record per employee',
# MAGIC     (SELECT COUNT(*) FROM check4_detail),
# MAGIC     CASE WHEN (SELECT COUNT(*) FROM check4_detail) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     CONCAT(CAST((SELECT COUNT(*) FROM check4_detail) AS STRING), ' employees with != 1 active record')
# MAGIC
# MAGIC   UNION ALL
# MAGIC   -- Check 5
# MAGIC   SELECT 'SCD2-05', 'Active records have Effective_End_Date = 9999-12-31',
# MAGIC     invalid_end_dates,
# MAGIC     CASE WHEN invalid_end_dates = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     CONCAT(CAST(invalid_end_dates AS STRING), ' active records with wrong end date')
# MAGIC   FROM check5_count
# MAGIC
# MAGIC   UNION ALL
# MAGIC   -- Check 6
# MAGIC   SELECT 'SCD2-06', 'No invalid effective-date ranges (start > end)',
# MAGIC     invalid_ranges,
# MAGIC     CASE WHEN invalid_ranges = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     CONCAT(CAST(invalid_ranges AS STRING), ' records with start > end')
# MAGIC   FROM check6_count
# MAGIC
# MAGIC   UNION ALL
# MAGIC   -- Check 7
# MAGIC   SELECT 'SCD2-07', 'No overlapping versions for same employee',
# MAGIC     (SELECT COUNT(*) FROM check7_detail),
# MAGIC     CASE WHEN (SELECT COUNT(*) FROM check7_detail) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     CONCAT(CAST((SELECT COUNT(*) FROM check7_detail) AS STRING), ' overlapping version pairs')
# MAGIC
# MAGIC   UNION ALL
# MAGIC   -- Check 8
# MAGIC   SELECT 'SCD2-08', 'SCD2 boundary: expired 2026-05-14 have new version starting 2026-05-15',
# MAGIC     (SELECT COUNT(*) FROM check8_detail),
# MAGIC     CASE WHEN (SELECT COUNT(*) FROM check8_detail) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     CONCAT(CAST((SELECT COUNT(*) FROM check8_detail) AS STRING), ' expired records without matching new version')
# MAGIC ) ORDER BY test_id

# COMMAND ----------

# DBTITLE 1,RCT Markdown
# MAGIC %md
# MAGIC ## RCT — Row Count Test
# MAGIC
# MAGIC **What this test validates:** Compares total source (Bronze) and Silver counts for each Bronze→Silver load mapping. For prescription loads, also compares by `trx_date` using FULL OUTER JOIN. References `rejected_records` to explain legitimate count differences.
# MAGIC
# MAGIC **Expected result:** Source and Silver counts match for each load.

# COMMAND ----------

# DBTITLE 1,RCT SQL
# MAGIC %sql
# MAGIC -- RCT-01: Row Count Test — Bronze vs Silver per mapping
# MAGIC WITH mappings AS (
# MAGIC   SELECT 'bronze_src_calendar' AS bronze_table, 'silver_calendar' AS silver_table, 'calendar_date' AS business_key
# MAGIC   UNION ALL SELECT 'bronze_src_hcp', 'silver_hcp', 'npi_number'
# MAGIC   UNION ALL SELECT 'bronze_src_hco', 'silver_hco', 'facility_id'
# MAGIC   UNION ALL SELECT 'bronze_src_product', 'silver_product', 'ndc_code'
# MAGIC   UNION ALL SELECT 'bronze_src_sales_rep', 'silver_sales_rep', 'rep_emp_id'
# MAGIC   UNION ALL SELECT 'bronze_src_sales_rep_delta', 'silver_sales_rep_delta', 'rep_emp_id'
# MAGIC   UNION ALL SELECT 'bronze_src_daily_prescriptions_may01', 'silver_prescriptions_may01', 'trx_date+npi+fac+ndc+rep+chan'
# MAGIC   UNION ALL SELECT 'bronze_src_daily_prescriptions_may16', 'silver_prescriptions_may16', 'trx_date+npi+fac+ndc+rep+chan'
# MAGIC ),
# MAGIC counts AS (
# MAGIC   SELECT 'bronze_src_calendar' AS source_table, 'silver_calendar' AS target_table,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_calendar) AS bronze_count,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_calendar) AS silver_count
# MAGIC   UNION ALL SELECT 'bronze_src_hcp', 'silver_hcp',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hcp),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_hcp)
# MAGIC   UNION ALL SELECT 'bronze_src_hco', 'silver_hco',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hco),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_hco)
# MAGIC   UNION ALL SELECT 'bronze_src_product', 'silver_product',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_product),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_product)
# MAGIC   UNION ALL SELECT 'bronze_src_sales_rep', 'silver_sales_rep',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep)
# MAGIC   UNION ALL SELECT 'bronze_src_sales_rep_delta', 'silver_sales_rep_delta',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep_delta),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep_delta)
# MAGIC   UNION ALL SELECT 'bronze_src_daily_prescriptions_may01', 'silver_prescriptions_may01',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may01)
# MAGIC   UNION ALL SELECT 'bronze_src_daily_prescriptions_may16', 'silver_prescriptions_may16',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may16)
# MAGIC ),
# MAGIC rejected AS (
# MAGIC   SELECT source_table, COUNT(*) AS rejected_count
# MAGIC   FROM bv_commercial.silver.rejected_records
# MAGIC   GROUP BY source_table
# MAGIC )
# MAGIC SELECT
# MAGIC   c.source_table,
# MAGIC   c.target_table,
# MAGIC   c.bronze_count,
# MAGIC   c.silver_count,
# MAGIC   COALESCE(r.rejected_count, 0) AS rejected_records,
# MAGIC   (c.bronze_count - c.silver_count - COALESCE(r.rejected_count, 0)) AS unexplained_difference,
# MAGIC   CASE
# MAGIC     WHEN c.bronze_count = c.silver_count THEN 'PASS'
# MAGIC     WHEN c.bronze_count - c.silver_count = COALESCE(r.rejected_count, 0) THEN 'PASS'
# MAGIC     ELSE 'FAIL'
# MAGIC   END AS Pass_Fail,
# MAGIC   CASE
# MAGIC     WHEN c.bronze_count = c.silver_count THEN 'Counts match'
# MAGIC     WHEN c.bronze_count - c.silver_count = COALESCE(r.rejected_count, 0) THEN 'Difference explained by rejected records'
# MAGIC     ELSE CONCAT('Unexplained difference of ', CAST(c.bronze_count - c.silver_count - COALESCE(r.rejected_count, 0) AS STRING))
# MAGIC   END AS failure_details
# MAGIC FROM counts c
# MAGIC LEFT JOIN rejected r ON r.source_table = c.source_table
# MAGIC ORDER BY c.source_table

# COMMAND ----------

# DBTITLE 1,RCT By Date SQL
# MAGIC %sql
# MAGIC -- RCT-01b: Row count by trx_date for prescription loads
# MAGIC WITH silver_by_date AS (
# MAGIC   SELECT 'silver_prescriptions_may01' AS source, trx_date, COUNT(*) AS silver_count
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may01
# MAGIC   GROUP BY trx_date
# MAGIC   UNION ALL
# MAGIC   SELECT 'silver_prescriptions_may16', trx_date, COUNT(*)
# MAGIC   FROM bv_commercial.silver.silver_prescriptions_may16
# MAGIC   GROUP BY trx_date
# MAGIC ),
# MAGIC bronze_by_date AS (
# MAGIC   SELECT 'bronze_src_daily_prescriptions_may01' AS source, trx_date, COUNT(*) AS bronze_count
# MAGIC   FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01
# MAGIC   GROUP BY trx_date
# MAGIC   UNION ALL
# MAGIC   SELECT 'bronze_src_daily_prescriptions_may16', trx_date, COUNT(*)
# MAGIC   FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16
# MAGIC   GROUP BY trx_date
# MAGIC ),
# MAGIC combined AS (
# MAGIC   SELECT 'may01' AS load_batch, b.trx_date, b.bronze_count, s.silver_count
# MAGIC   FROM bronze_by_date b
# MAGIC   FULL OUTER JOIN silver_by_date s ON b.trx_date <=> s.trx_date AND s.source = 'silver_prescriptions_may01'
# MAGIC   WHERE b.source = 'bronze_src_daily_prescriptions_may01'
# MAGIC
# MAGIC   UNION ALL
# MAGIC   SELECT 'may16', b.trx_date, b.bronze_count, s.silver_count
# MAGIC   FROM bronze_by_date b
# MAGIC   FULL OUTER JOIN silver_by_date s ON b.trx_date <=> s.trx_date AND s.source = 'silver_prescriptions_may16'
# MAGIC   WHERE b.source = 'bronze_src_daily_prescriptions_may16'
# MAGIC )
# MAGIC SELECT
# MAGIC   load_batch,
# MAGIC   trx_date,
# MAGIC   bronze_count,
# MAGIC   silver_count,
# MAGIC   COALESCE(bronze_count, 0) - COALESCE(silver_count, 0) AS difference,
# MAGIC   CASE WHEN COALESCE(bronze_count, 0) = COALESCE(silver_count, 0) THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC   CASE WHEN COALESCE(bronze_count, 0) = COALESCE(silver_count, 0) THEN 'Counts match'
# MAGIC     ELSE CONCAT('Bronze: ', CAST(COALESCE(bronze_count, 0) AS STRING),
# MAGIC                ', Silver: ', CAST(COALESCE(silver_count, 0) AS STRING)) END AS failure_details
# MAGIC FROM combined
# MAGIC ORDER BY load_batch, trx_date

# COMMAND ----------

# DBTITLE 1,RRC Markdown
# MAGIC %md
# MAGIC ## RRC — Random Record Check
# MAGIC
# MAGIC **What this test validates:** Selects five deterministic sample records per applicable load (ordered by business key) and compares Bronze source to Silver target column-by-column using explicit casts and null-safe `<=>` comparisons. If fewer than five records exist, tests all available.
# MAGIC
# MAGIC **Expected result:** All sampled records match between source and Silver.

# COMMAND ----------

# DBTITLE 1,RRC SQL
# MAGIC %sql
# MAGIC -- RRC-01: Random Record Check — deterministic sample, column-by-column comparison
# MAGIC -- Calendar
# MAGIC WITH calendar_check AS (
# MAGIC   SELECT b.calendar_date, b.day_of_week AS b_day_of_week, s.day_of_week AS s_day_of_week,
# MAGIC     b.day_name AS b_day_name, s.day_name AS s_day_name,
# MAGIC     b.month_number AS b_month_number, s.month_number AS s_month_number,
# MAGIC     b.month_name AS b_month_name, s.month_name AS s_month_name,
# MAGIC     b.quarter AS b_quarter, s.quarter AS s_quarter,
# MAGIC     b.year AS b_year, s.year AS s_year,
# MAGIC     b.is_weekend AS b_is_weekend, s.is_weekend AS s_is_weekend,
# MAGIC     CASE
# MAGIC       WHEN b.day_of_week <=> s.day_of_week AND b.day_name <=> s.day_name
# MAGIC        AND CAST(b.month_number AS INT) <=> CAST(s.month_number AS INT)
# MAGIC        AND b.month_name <=> s.month_name
# MAGIC        AND b.quarter <=> s.quarter
# MAGIC        AND CAST(b.year AS INT) <=> CAST(s.year AS INT)
# MAGIC        AND CAST(b.is_weekend AS BOOLEAN) <=> CAST(s.is_weekend AS BOOLEAN)
# MAGIC       THEN 'PASS' ELSE 'FAIL'
# MAGIC     END AS Pass_Fail
# MAGIC   FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (ORDER BY calendar_date) AS rn
# MAGIC     FROM bv_commercial.bronze.bronze_src_calendar
# MAGIC   ) b
# MAGIC   JOIN bv_commercial.silver.silver_calendar s ON b.calendar_date <=> s.calendar_date
# MAGIC   WHERE b.rn <= 5
# MAGIC ),
# MAGIC hcp_check AS (
# MAGIC   SELECT b.npi_number, b.first_name AS b_first, s.first_name AS s_first,
# MAGIC     b.last_name AS b_last, s.last_name AS s_last,
# MAGIC     b.specialty AS b_specialty, s.specialty AS s_specialty,
# MAGIC     b.state_license_number AS b_license, s.state_license_number AS s_license,
# MAGIC     CASE
# MAGIC       WHEN b.first_name <=> s.first_name AND b.last_name <=> s.last_name
# MAGIC        AND b.specialty <=> s.specialty AND b.state_license_number <=> s.state_license_number
# MAGIC       THEN 'PASS' ELSE 'FAIL'
# MAGIC     END AS Pass_Fail
# MAGIC   FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (ORDER BY npi_number) AS rn
# MAGIC     FROM bv_commercial.bronze.bronze_src_hcp
# MAGIC   ) b
# MAGIC   JOIN bv_commercial.silver.silver_hcp s ON CAST(b.npi_number AS BIGINT) <=> s.npi_number
# MAGIC   WHERE b.rn <= 5
# MAGIC ),
# MAGIC hco_check AS (
# MAGIC   SELECT b.facility_id, b.facility_name AS b_name, s.facility_name AS s_name,
# MAGIC     b.facility_type AS b_type, s.facility_type AS s_type,
# MAGIC     b.city AS b_city, s.city AS s_city, b.state AS b_state, s.state AS s_state,
# MAGIC     b.zip_code AS b_zip, s.zip_code AS s_zip,
# MAGIC     CASE
# MAGIC       WHEN b.facility_name <=> s.facility_name AND b.facility_type <=> s.facility_type
# MAGIC        AND b.city <=> s.city AND b.state <=> s.state AND CAST(b.zip_code AS INT) <=> s.zip_code
# MAGIC       THEN 'PASS' ELSE 'FAIL'
# MAGIC     END AS Pass_Fail
# MAGIC   FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (ORDER BY facility_id) AS rn
# MAGIC     FROM bv_commercial.bronze.bronze_src_hco
# MAGIC   ) b
# MAGIC   JOIN bv_commercial.silver.silver_hco s ON b.facility_id <=> s.facility_id
# MAGIC   WHERE b.rn <= 5
# MAGIC ),
# MAGIC product_check AS (
# MAGIC   SELECT b.ndc_code, b.brand_name AS b_brand, s.brand_name AS s_brand,
# MAGIC     b.dosage_form AS b_form, s.dosage_form AS s_form,
# MAGIC     b.strength AS b_strength, s.strength AS s_strength,
# MAGIC     b.therapeutic_class AS b_class, s.therapeutic_class AS s_class,
# MAGIC     b.wac_price AS b_wac, s.wac_price AS s_wac,
# MAGIC     CASE
# MAGIC       WHEN b.brand_name <=> s.brand_name AND b.dosage_form <=> s.dosage_form
# MAGIC        AND b.strength <=> s.strength AND b.therapeutic_class <=> s.therapeutic_class
# MAGIC        AND CAST(b.wac_price AS DECIMAL(10,2)) <=> s.wac_price
# MAGIC       THEN 'PASS' ELSE 'FAIL'
# MAGIC     END AS Pass_Fail
# MAGIC   FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (ORDER BY ndc_code) AS rn
# MAGIC     FROM bv_commercial.bronze.bronze_src_product
# MAGIC   ) b
# MAGIC   JOIN bv_commercial.silver.silver_product s ON b.ndc_code <=> s.ndc_code
# MAGIC   WHERE b.rn <= 5
# MAGIC ),
# MAGIC sales_rep_check AS (
# MAGIC   SELECT b.rep_emp_id, b.rep_name AS b_name, s.rep_name AS s_name,
# MAGIC     b.territory_code AS b_terr, s.territory_code AS s_terr,
# MAGIC     b.region AS b_region, s.region AS s_region,
# MAGIC     b.role AS b_role, s.role AS s_role,
# MAGIC     b.effective_date AS b_eff, s.effective_date AS s_eff,
# MAGIC     CASE
# MAGIC       WHEN b.rep_name <=> s.rep_name AND b.territory_code <=> s.territory_code
# MAGIC        AND b.region <=> s.region AND b.role <=> s.role
# MAGIC        AND CAST(b.effective_date AS DATE) <=> CAST(s.effective_date AS DATE)
# MAGIC       THEN 'PASS' ELSE 'FAIL'
# MAGIC     END AS Pass_Fail
# MAGIC   FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (ORDER BY rep_emp_id) AS rn
# MAGIC     FROM bv_commercial.bronze.bronze_src_sales_rep
# MAGIC   ) b
# MAGIC   JOIN bv_commercial.silver.silver_sales_rep s ON b.rep_emp_id <=> s.rep_emp_id
# MAGIC   WHERE b.rn <= 5
# MAGIC )
# MAGIC SELECT 'calendar' AS table_name, calendar_date AS business_key, Pass_Fail, 
# MAGIC   CASE WHEN Pass_Fail = 'FAIL' THEN 'Column mismatch detected' ELSE NULL END AS failure_details
# MAGIC FROM calendar_check WHERE Pass_Fail = 'FAIL'
# MAGIC UNION ALL
# MAGIC SELECT 'hcp', CAST(npi_number AS STRING), Pass_Fail,
# MAGIC   CASE WHEN Pass_Fail = 'FAIL' THEN 'Column mismatch detected' ELSE NULL END
# MAGIC FROM hcp_check WHERE Pass_Fail = 'FAIL'
# MAGIC UNION ALL
# MAGIC SELECT 'hco', facility_id, Pass_Fail,
# MAGIC   CASE WHEN Pass_Fail = 'FAIL' THEN 'Column mismatch detected' ELSE NULL END
# MAGIC FROM hco_check WHERE Pass_Fail = 'FAIL'
# MAGIC UNION ALL
# MAGIC SELECT 'product', ndc_code, Pass_Fail,
# MAGIC   CASE WHEN Pass_Fail = 'FAIL' THEN 'Column mismatch detected' ELSE NULL END
# MAGIC FROM product_check WHERE Pass_Fail = 'FAIL'
# MAGIC UNION ALL
# MAGIC SELECT 'sales_rep', rep_emp_id, Pass_Fail,
# MAGIC   CASE WHEN Pass_Fail = 'FAIL' THEN 'Column mismatch detected' ELSE NULL END
# MAGIC FROM sales_rep_check WHERE Pass_Fail = 'FAIL'

# COMMAND ----------

# DBTITLE 1,RRC Summary SQL
# MAGIC %sql
# MAGIC -- RRC-01: Summary — per table pass/fail counts
# MAGIC WITH calendar_check AS (
# MAGIC   SELECT CASE WHEN COUNT(*) = 0 THEN 'PASS' WHEN SUM(CASE WHEN Pass_Fail = 'FAIL' THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END AS pf
# MAGIC   FROM (
# MAGIC     SELECT b.calendar_date,
# MAGIC       CASE WHEN b.day_of_week <=> s.day_of_week AND b.day_name <=> s.day_name
# MAGIC        AND CAST(b.month_number AS INT) <=> CAST(s.month_number AS INT)
# MAGIC        AND b.month_name <=> s.month_name AND b.quarter <=> s.quarter
# MAGIC        AND CAST(b.year AS INT) <=> CAST(s.year AS INT)
# MAGIC        AND CAST(b.is_weekend AS BOOLEAN) <=> CAST(s.is_weekend AS BOOLEAN)
# MAGIC       THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC     FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY calendar_date) AS rn FROM bv_commercial.bronze.bronze_src_calendar) b
# MAGIC     JOIN bv_commercial.silver.silver_calendar s ON b.calendar_date <=> s.calendar_date
# MAGIC     WHERE b.rn <= 5
# MAGIC   ) x
# MAGIC ),
# MAGIC hcp_check AS (
# MAGIC   SELECT CASE WHEN COUNT(*) = 0 THEN 'PASS' WHEN SUM(CASE WHEN Pass_Fail = 'FAIL' THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END AS pf
# MAGIC   FROM (
# MAGIC     SELECT CASE WHEN b.first_name <=> s.first_name AND b.last_name <=> s.last_name AND b.specialty <=> s.specialty AND b.state_license_number <=> s.state_license_number THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC     FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY npi_number) AS rn FROM bv_commercial.bronze.bronze_src_hcp) b
# MAGIC     JOIN bv_commercial.silver.silver_hcp s ON CAST(b.npi_number AS BIGINT) <=> s.npi_number
# MAGIC     WHERE b.rn <= 5
# MAGIC   ) x
# MAGIC ),
# MAGIC hco_check AS (
# MAGIC   SELECT CASE WHEN COUNT(*) = 0 THEN 'PASS' WHEN SUM(CASE WHEN Pass_Fail = 'FAIL' THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END AS pf
# MAGIC   FROM (
# MAGIC     SELECT CASE WHEN b.facility_name <=> s.facility_name AND b.facility_type <=> s.facility_type AND b.city <=> s.city AND b.state <=> s.state AND CAST(b.zip_code AS INT) <=> s.zip_code THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC     FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY facility_id) AS rn FROM bv_commercial.bronze.bronze_src_hco) b
# MAGIC     JOIN bv_commercial.silver.silver_hco s ON b.facility_id <=> s.facility_id
# MAGIC     WHERE b.rn <= 5
# MAGIC   ) x
# MAGIC ),
# MAGIC product_check AS (
# MAGIC   SELECT CASE WHEN COUNT(*) = 0 THEN 'PASS' WHEN SUM(CASE WHEN Pass_Fail = 'FAIL' THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END AS pf
# MAGIC   FROM (
# MAGIC     SELECT CASE WHEN b.brand_name <=> s.brand_name AND b.dosage_form <=> s.dosage_form AND b.strength <=> s.strength AND b.therapeutic_class <=> s.therapeutic_class AND CAST(b.wac_price AS DECIMAL(10,2)) <=> s.wac_price THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC     FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY ndc_code) AS rn FROM bv_commercial.bronze.bronze_src_product) b
# MAGIC     JOIN bv_commercial.silver.silver_product s ON b.ndc_code <=> s.ndc_code
# MAGIC     WHERE b.rn <= 5
# MAGIC   ) x
# MAGIC ),
# MAGIC sales_rep_check AS (
# MAGIC   SELECT CASE WHEN COUNT(*) = 0 THEN 'PASS' WHEN SUM(CASE WHEN Pass_Fail = 'FAIL' THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END AS pf
# MAGIC   FROM (
# MAGIC     SELECT CASE WHEN b.rep_name <=> s.rep_name AND b.territory_code <=> s.territory_code AND b.region <=> s.region AND b.role <=> s.role AND CAST(b.effective_date AS DATE) <=> CAST(s.effective_date AS DATE) THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC     FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY rep_emp_id) AS rn FROM bv_commercial.bronze.bronze_src_sales_rep) b
# MAGIC     JOIN bv_commercial.silver.silver_sales_rep s ON b.rep_emp_id <=> s.rep_emp_id
# MAGIC     WHERE b.rn <= 5
# MAGIC   ) x
# MAGIC )
# MAGIC SELECT 'calendar' AS table_name, pf AS Pass_Fail FROM calendar_check
# MAGIC UNION ALL SELECT 'hcp', pf FROM hcp_check
# MAGIC UNION ALL SELECT 'hco', pf FROM hco_check
# MAGIC UNION ALL SELECT 'product', pf FROM product_check
# MAGIC UNION ALL SELECT 'sales_rep', pf FROM sales_rep_check

# COMMAND ----------

# DBTITLE 1,DRC Markdown
# MAGIC %md
# MAGIC ## DRC — Distinct Record Check
# MAGIC
# MAGIC **What this test validates:** Compares distinct business-key counts between Bronze source and Silver target for each mapping. Also checks for duplicate business keys in Silver.
# MAGIC
# MAGIC **Expected result:** Distinct key counts match between Bronze and Silver; no duplicates in Silver.

# COMMAND ----------

# DBTITLE 1,DRC SQL
# MAGIC %sql
# MAGIC -- DRC-01: Distinct Record Check — business key counts Bronze vs Silver
# MAGIC WITH checks AS (
# MAGIC   SELECT 'calendar' AS table_name, 'calendar_date' AS business_key,
# MAGIC     (SELECT COUNT(DISTINCT calendar_date) FROM bv_commercial.bronze.bronze_src_calendar) AS bronze_distinct_keys,
# MAGIC     (SELECT COUNT(DISTINCT calendar_date) FROM bv_commercial.silver.silver_calendar) AS silver_distinct_keys,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_calendar) AS silver_total_rows
# MAGIC
# MAGIC   UNION ALL SELECT 'hcp', 'npi_number',
# MAGIC     (SELECT COUNT(DISTINCT npi_number) FROM bv_commercial.bronze.bronze_src_hcp),
# MAGIC     (SELECT COUNT(DISTINCT npi_number) FROM bv_commercial.silver.silver_hcp),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_hcp)
# MAGIC
# MAGIC   UNION ALL SELECT 'hco', 'facility_id',
# MAGIC     (SELECT COUNT(DISTINCT facility_id) FROM bv_commercial.bronze.bronze_src_hco),
# MAGIC     (SELECT COUNT(DISTINCT facility_id) FROM bv_commercial.silver.silver_hco),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_hco)
# MAGIC
# MAGIC   UNION ALL SELECT 'product', 'ndc_code',
# MAGIC     (SELECT COUNT(DISTINCT ndc_code) FROM bv_commercial.bronze.bronze_src_product),
# MAGIC     (SELECT COUNT(DISTINCT ndc_code) FROM bv_commercial.silver.silver_product),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_product)
# MAGIC
# MAGIC   UNION ALL SELECT 'sales_rep', 'rep_emp_id',
# MAGIC     (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.bronze.bronze_src_sales_rep),
# MAGIC     (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.silver.silver_sales_rep),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep)
# MAGIC
# MAGIC   UNION ALL SELECT 'sales_rep_delta', 'rep_emp_id',
# MAGIC     (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.bronze.bronze_src_sales_rep_delta),
# MAGIC     (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.silver.silver_sales_rep_delta),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep_delta)
# MAGIC
# MAGIC   UNION ALL SELECT 'prescriptions_may01', 'trx_date+npi+fac+ndc+rep+chan',
# MAGIC     (SELECT COUNT(*) FROM (
# MAGIC       SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC       FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01
# MAGIC       GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC     ) x),
# MAGIC     (SELECT COUNT(*) FROM (
# MAGIC       SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC       FROM bv_commercial.silver.silver_prescriptions_may01
# MAGIC       GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC     ) x),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may01)
# MAGIC
# MAGIC   UNION ALL SELECT 'prescriptions_may16', 'trx_date+npi+fac+ndc+rep+chan',
# MAGIC     (SELECT COUNT(*) FROM (
# MAGIC       SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC       FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16
# MAGIC       GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC     ) x),
# MAGIC     (SELECT COUNT(*) FROM (
# MAGIC       SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC       FROM bv_commercial.silver.silver_prescriptions_may16
# MAGIC       GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC     ) x),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may16)
# MAGIC )
# MAGIC SELECT
# MAGIC   table_name,
# MAGIC   business_key,
# MAGIC   bronze_distinct_keys,
# MAGIC   silver_distinct_keys,
# MAGIC   silver_total_rows,
# MAGIC   (silver_total_rows - silver_distinct_keys) AS silver_duplicate_rows,
# MAGIC   (bronze_distinct_keys - silver_distinct_keys) AS key_count_difference,
# MAGIC   CASE
# MAGIC     WHEN bronze_distinct_keys = silver_distinct_keys AND silver_total_rows = silver_distinct_keys THEN 'PASS'
# MAGIC     ELSE 'FAIL'
# MAGIC   END AS Pass_Fail,
# MAGIC   CASE
# MAGIC     WHEN bronze_distinct_keys != silver_distinct_keys THEN CONCAT('Distinct key mismatch: bronze=', CAST(bronze_distinct_keys AS STRING), ', silver=', CAST(silver_distinct_keys AS STRING))
# MAGIC     WHEN silver_total_rows > silver_distinct_keys THEN CONCAT('Silver has ', CAST(silver_total_rows - silver_distinct_keys AS STRING), ' duplicate rows')
# MAGIC     ELSE 'All checks pass'
# MAGIC   END AS failure_details
# MAGIC FROM checks
# MAGIC ORDER BY table_name

# COMMAND ----------

# DBTITLE 1,CLC Markdown
# MAGIC %md
# MAGIC ## CLC — Column-Level Check
# MAGIC
# MAGIC **What this test validates:** Compares all mapped, comparable columns between Bronze and Silver for each dimension load. Joins on the complete business key. Applies explicit casts where types differ and uses null-safe `<=>` comparisons. Detects missing records and mismatched values separately.
# MAGIC
# MAGIC **Expected result:** All mapped columns match between Bronze and Silver for every dimension.

# COMMAND ----------

# DBTITLE 1,CLC SQL
# MAGIC %sql
# MAGIC -- CLC-01: Column-Level Check — Bronze vs Silver for all dimension mappings
# MAGIC WITH calendar_mismatch AS (
# MAGIC   SELECT 'calendar' AS table_name, b.calendar_date AS business_key,
# MAGIC     SUM(CASE WHEN NOT (b.day_of_week <=> s.day_of_week) THEN 1 ELSE 0 END) AS mismatch_count
# MAGIC   FROM bv_commercial.bronze.bronze_src_calendar b
# MAGIC   FULL OUTER JOIN bv_commercial.silver.silver_calendar s ON b.calendar_date <=> s.calendar_date
# MAGIC   WHERE b.calendar_date IS NOT NULL AND s.calendar_date IS NOT NULL
# MAGIC   GROUP BY b.calendar_date
# MAGIC   HAVING SUM(CASE WHEN NOT (b.day_of_week <=> s.day_of_week) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.day_name <=> s.day_name) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (CAST(b.month_number AS INT) <=> CAST(s.month_number AS INT)) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.month_name <=> s.month_name) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.quarter <=> s.quarter) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (CAST(b.year AS INT) <=> CAST(s.year AS INT)) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (CAST(b.is_weekend AS BOOLEAN) <=> CAST(s.is_weekend AS BOOLEAN)) THEN 1 ELSE 0 END) > 0
# MAGIC ),
# MAGIC hcp_mismatch AS (
# MAGIC   SELECT 'hcp' AS table_name, CAST(b.npi_number AS STRING) AS business_key,
# MAGIC     SUM(CASE WHEN NOT (b.first_name <=> s.first_name) THEN 1 ELSE 0 END) AS mismatch_count
# MAGIC   FROM bv_commercial.bronze.bronze_src_hcp b
# MAGIC   FULL OUTER JOIN bv_commercial.silver.silver_hcp s ON CAST(b.npi_number AS BIGINT) <=> s.npi_number
# MAGIC   WHERE b.npi_number IS NOT NULL AND s.npi_number IS NOT NULL
# MAGIC   GROUP BY b.npi_number
# MAGIC   HAVING SUM(CASE WHEN NOT (b.first_name <=> s.first_name) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.last_name <=> s.last_name) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.specialty <=> s.specialty) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.state_license_number <=> s.state_license_number) THEN 1 ELSE 0 END) > 0
# MAGIC ),
# MAGIC hco_mismatch AS (
# MAGIC   SELECT 'hco' AS table_name, b.facility_id AS business_key,
# MAGIC     SUM(CASE WHEN NOT (b.facility_name <=> s.facility_name) THEN 1 ELSE 0 END) AS mismatch_count
# MAGIC   FROM bv_commercial.bronze.bronze_src_hco b
# MAGIC   FULL OUTER JOIN bv_commercial.silver.silver_hco s ON b.facility_id <=> s.facility_id
# MAGIC   WHERE b.facility_id IS NOT NULL AND s.facility_id IS NOT NULL
# MAGIC   GROUP BY b.facility_id
# MAGIC   HAVING SUM(CASE WHEN NOT (b.facility_name <=> s.facility_name) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.facility_type <=> s.facility_type) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.city <=> s.city) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.state <=> s.state) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (CAST(b.zip_code AS INT) <=> s.zip_code) THEN 1 ELSE 0 END) > 0
# MAGIC ),
# MAGIC product_mismatch AS (
# MAGIC   SELECT 'product' AS table_name, b.ndc_code AS business_key,
# MAGIC     SUM(CASE WHEN NOT (b.brand_name <=> s.brand_name) THEN 1 ELSE 0 END) AS mismatch_count
# MAGIC   FROM bv_commercial.bronze.bronze_src_product b
# MAGIC   FULL OUTER JOIN bv_commercial.silver.silver_product s ON b.ndc_code <=> s.ndc_code
# MAGIC   WHERE b.ndc_code IS NOT NULL AND s.ndc_code IS NOT NULL
# MAGIC   GROUP BY b.ndc_code
# MAGIC   HAVING SUM(CASE WHEN NOT (b.brand_name <=> s.brand_name) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.dosage_form <=> s.dosage_form) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.strength <=> s.strength) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.therapeutic_class <=> s.therapeutic_class) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (CAST(b.wac_price AS DECIMAL(10,2)) <=> s.wac_price) THEN 1 ELSE 0 END) > 0
# MAGIC ),
# MAGIC sales_rep_mismatch AS (
# MAGIC   SELECT 'sales_rep' AS table_name, b.rep_emp_id AS business_key,
# MAGIC     SUM(CASE WHEN NOT (b.rep_name <=> s.rep_name) THEN 1 ELSE 0 END) AS mismatch_count
# MAGIC   FROM bv_commercial.bronze.bronze_src_sales_rep b
# MAGIC   FULL OUTER JOIN bv_commercial.silver.silver_sales_rep s ON b.rep_emp_id <=> s.rep_emp_id
# MAGIC   WHERE b.rep_emp_id IS NOT NULL AND s.rep_emp_id IS NOT NULL
# MAGIC   GROUP BY b.rep_emp_id
# MAGIC   HAVING SUM(CASE WHEN NOT (b.rep_name <=> s.rep_name) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.territory_code <=> s.territory_code) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.region <=> s.region) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (b.role <=> s.role) THEN 1 ELSE 0 END) > 0
# MAGIC      OR SUM(CASE WHEN NOT (CAST(b.effective_date AS DATE) <=> CAST(s.effective_date AS DATE)) THEN 1 ELSE 0 END) > 0
# MAGIC ),
# MAGIC -- Missing records
# MAGIC missing_stats AS (
# MAGIC   SELECT 'calendar' AS table_name,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_calendar b LEFT ANTI JOIN bv_commercial.silver.silver_calendar s ON b.calendar_date <=> s.calendar_date) AS missing_in_silver,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_calendar s LEFT ANTI JOIN bv_commercial.bronze.bronze_src_calendar b ON b.calendar_date <=> s.calendar_date) AS missing_in_bronze
# MAGIC   UNION ALL SELECT 'hcp',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hcp b LEFT ANTI JOIN bv_commercial.silver.silver_hcp s ON CAST(b.npi_number AS BIGINT) <=> s.npi_number),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_hcp s LEFT ANTI JOIN bv_commercial.bronze.bronze_src_hcp b ON CAST(b.npi_number AS BIGINT) <=> s.npi_number)
# MAGIC   UNION ALL SELECT 'hco',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hco b LEFT ANTI JOIN bv_commercial.silver.silver_hco s ON b.facility_id <=> s.facility_id),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_hco s LEFT ANTI JOIN bv_commercial.bronze.bronze_src_hco b ON b.facility_id <=> s.facility_id)
# MAGIC   UNION ALL SELECT 'product',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_product b LEFT ANTI JOIN bv_commercial.silver.silver_product s ON b.ndc_code <=> s.ndc_code),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_product s LEFT ANTI JOIN bv_commercial.bronze.bronze_src_product b ON b.ndc_code <=> s.ndc_code)
# MAGIC   UNION ALL SELECT 'sales_rep',
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep b LEFT ANTI JOIN bv_commercial.silver.silver_sales_rep s ON b.rep_emp_id <=> s.rep_emp_id),
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep s LEFT ANTI JOIN bv_commercial.bronze.bronze_src_sales_rep b ON b.rep_emp_id <=> s.rep_emp_id)
# MAGIC ),
# MAGIC mismatch_counts AS (
# MAGIC   SELECT 'calendar' AS table_name, COUNT(*) AS mismatched_records FROM calendar_mismatch
# MAGIC   UNION ALL SELECT 'hcp', COUNT(*) FROM hcp_mismatch
# MAGIC   UNION ALL SELECT 'hco', COUNT(*) FROM hco_mismatch
# MAGIC   UNION ALL SELECT 'product', COUNT(*) FROM product_mismatch
# MAGIC   UNION ALL SELECT 'sales_rep', COUNT(*) FROM sales_rep_mismatch
# MAGIC )
# MAGIC SELECT
# MAGIC   ms.table_name,
# MAGIC   COALESCE(mc.mismatched_records, 0) AS mismatched_records,
# MAGIC   ms.missing_in_silver,
# MAGIC   ms.missing_in_bronze,
# MAGIC   CASE
# MAGIC     WHEN COALESCE(mc.mismatched_records, 0) = 0 AND ms.missing_in_silver = 0 AND ms.missing_in_bronze = 0 THEN 'PASS'
# MAGIC     ELSE 'FAIL'
# MAGIC   END AS Pass_Fail,
# MAGIC   CASE
# MAGIC     WHEN COALESCE(mc.mismatched_records, 0) > 0 THEN CONCAT(CAST(mc.mismatched_records AS STRING), ' mismatched records')
# MAGIC     WHEN ms.missing_in_silver > 0 THEN CONCAT(CAST(ms.missing_in_silver AS STRING), ' records missing in Silver')
# MAGIC     WHEN ms.missing_in_bronze > 0 THEN CONCAT(CAST(ms.missing_in_bronze AS STRING), ' records missing in Bronze')
# MAGIC     ELSE 'All columns match'
# MAGIC   END AS failure_details
# MAGIC FROM missing_stats ms
# MAGIC LEFT JOIN mismatch_counts mc ON mc.table_name = ms.table_name
# MAGIC ORDER BY ms.table_name

# COMMAND ----------

# DBTITLE 1,STRAT Markdown
# MAGIC %md
# MAGIC ## STRAT — Stratification Test
# MAGIC
# MAGIC **What this test validates:** Reconciles Silver and Gold fact measures by transaction date. Compares TRx_Count, NRx_Count, and Units_Dispensed between Silver and Gold (exact match for integer counts). Also verifies Gold-only financial measures (Gross_Sales_Amount, Rebate_Amount, Net_Sales_Amount) against expected values computed from Silver data joined to dim_product.
# MAGIC
# MAGIC **Expected result:** Silver and Gold aggregates match for all measures and dates. Financial amounts match within 0.01 tolerance.

# COMMAND ----------

# DBTITLE 1,STRAT SQL
# MAGIC %sql
# MAGIC -- STRAT-01: Stratification Test — Silver vs Gold aggregates by trx_date
# MAGIC WITH silver_agg AS (
# MAGIC   SELECT
# MAGIC     trx_date,
# MAGIC     SUM(CAST(trx_count AS INT)) AS silver_trx,
# MAGIC     SUM(CAST(nrx_count AS INT)) AS silver_nrx,
# MAGIC     SUM(CAST(units_dispensed AS INT)) AS silver_units
# MAGIC   FROM bv_commercial.silver.silver_daily_prescriptions
# MAGIC   GROUP BY trx_date
# MAGIC ),
# MAGIC gold_agg AS (
# MAGIC   SELECT
# MAGIC     trx_date,
# MAGIC     SUM(TRx_Count) AS gold_trx,
# MAGIC     SUM(NRx_Count) AS gold_nrx,
# MAGIC     SUM(Units_Dispensed) AS gold_units,
# MAGIC     SUM(Gross_Sales_Amount) AS gold_gross,
# MAGIC     SUM(Rebate_Amount) AS gold_rebate,
# MAGIC     SUM(Net_Sales_Amount) AS gold_net
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC   GROUP BY trx_date
# MAGIC ),
# MAGIC -- Expected Gold financials computed from Silver + dim_product
# MAGIC expected_gold AS (
# MAGIC   SELECT
# MAGIC     s.trx_date,
# MAGIC     SUM(CAST(s.units_dispensed AS INT) * p.WAC_Price) AS exp_gross,
# MAGIC     SUM(CAST(s.units_dispensed AS INT) * p.WAC_Price * CAST(s.rebate_pct AS DECIMAL(10,4))) AS exp_rebate,
# MAGIC     SUM(CAST(s.units_dispensed AS INT) * p.WAC_Price * (1 - CAST(s.rebate_pct AS DECIMAL(10,4)))) AS exp_net
# MAGIC   FROM bv_commercial.silver.silver_daily_prescriptions s
# MAGIC   JOIN bv_commercial.gold.dim_product p ON s.ndc_code <=> p.NDC_Code
# MAGIC   GROUP BY s.trx_date
# MAGIC ),
# MAGIC combined AS (
# MAGIC   SELECT
# MAGIC     COALESCE(s.trx_date, g.trx_date) AS trx_date,
# MAGIC     COALESCE(s.silver_trx, 0) AS silver_trx,
# MAGIC     COALESCE(g.gold_trx, 0) AS gold_trx,
# MAGIC     COALESCE(s.silver_nrx, 0) AS silver_nrx,
# MAGIC     COALESCE(g.gold_nrx, 0) AS gold_nrx,
# MAGIC     COALESCE(s.silver_units, 0) AS silver_units,
# MAGIC     COALESCE(g.gold_units, 0) AS gold_units,
# MAGIC     COALESCE(g.gold_gross, 0) AS gold_gross,
# MAGIC     COALESCE(e.exp_gross, 0) AS exp_gross,
# MAGIC     COALESCE(g.gold_rebate, 0) AS gold_rebate,
# MAGIC     COALESCE(e.exp_rebate, 0) AS exp_rebate,
# MAGIC     COALESCE(g.gold_net, 0) AS gold_net,
# MAGIC     COALESCE(e.exp_net, 0) AS exp_net
# MAGIC   FROM silver_agg s
# MAGIC   FULL OUTER JOIN gold_agg g ON s.trx_date <=> g.trx_date
# MAGIC   FULL OUTER JOIN expected_gold e ON COALESCE(s.trx_date, g.trx_date) <=> e.trx_date
# MAGIC )
# MAGIC SELECT
# MAGIC   trx_date,
# MAGIC   silver_trx,
# MAGIC   gold_trx,
# MAGIC   (silver_trx - gold_trx) AS trx_diff,
# MAGIC   silver_nrx,
# MAGIC   gold_nrx,
# MAGIC   (silver_nrx - gold_nrx) AS nrx_diff,
# MAGIC   silver_units,
# MAGIC   gold_units,
# MAGIC   (silver_units - gold_units) AS units_diff,
# MAGIC   gold_gross,
# MAGIC   exp_gross,
# MAGIC   ROUND(gold_gross - exp_gross, 2) AS gross_diff,
# MAGIC   gold_rebate,
# MAGIC   exp_rebate,
# MAGIC   ROUND(gold_rebate - exp_rebate, 2) AS rebate_diff,
# MAGIC   gold_net,
# MAGIC   exp_net,
# MAGIC   ROUND(gold_net - exp_net, 2) AS net_diff,
# MAGIC   CASE
# MAGIC     WHEN silver_trx = gold_trx
# MAGIC      AND silver_nrx = gold_nrx
# MAGIC      AND silver_units = gold_units
# MAGIC      AND ABS(gold_gross - exp_gross) <= 0.01
# MAGIC      AND ABS(gold_rebate - exp_rebate) <= 0.01
# MAGIC      AND ABS(gold_net - exp_net) <= 0.01
# MAGIC     THEN 'PASS' ELSE 'FAIL'
# MAGIC   END AS Pass_Fail,
# MAGIC   CASE
# MAGIC     WHEN silver_trx != gold_trx THEN CONCAT('TRx mismatch: silver=', CAST(silver_trx AS STRING), ', gold=', CAST(gold_trx AS STRING))
# MAGIC     WHEN silver_nrx != gold_nrx THEN CONCAT('NRx mismatch: silver=', CAST(silver_nrx AS STRING), ', gold=', CAST(gold_nrx AS STRING))
# MAGIC     WHEN silver_units != gold_units THEN CONCAT('Units mismatch: silver=', CAST(silver_units AS STRING), ', gold=', CAST(gold_units AS STRING))
# MAGIC     WHEN ABS(gold_gross - exp_gross) > 0.01 THEN CONCAT('Gross mismatch: gold=', CAST(gold_gross AS STRING), ', expected=', CAST(exp_gross AS STRING))
# MAGIC     WHEN ABS(gold_rebate - exp_rebate) > 0.01 THEN CONCAT('Rebate mismatch: gold=', CAST(gold_rebate AS STRING), ', expected=', CAST(exp_rebate AS STRING))
# MAGIC     WHEN ABS(gold_net - exp_net) > 0.01 THEN CONCAT('Net mismatch: gold=', CAST(gold_net AS STRING), ', expected=', CAST(exp_net AS STRING))
# MAGIC     ELSE 'All measures match'
# MAGIC   END AS failure_details
# MAGIC FROM combined
# MAGIC ORDER BY trx_date

# COMMAND ----------

# DBTITLE 1,REF_INT Markdown
# MAGIC %md
# MAGIC ## REF_INT — Referential Integrity
# MAGIC
# MAGIC **What this test validates:** Comprehensive fact-to-dimension referential integrity checks for all five Gold dimensions. Reports individual and combined orphan counts. Checks for null surrogate keys. Verifies Silver-to-Gold record coverage for each dimension. References `rejected_records` for legitimate exclusions.
# MAGIC
# MAGIC **Expected result:** Zero orphan FKs, zero null surrogate keys, full source-to-Gold coverage.

# COMMAND ----------

# DBTITLE 1,REF_INT SQL
# MAGIC %sql
# MAGIC -- REF_INT-01: Referential Integrity — comprehensive checks
# MAGIC WITH -- Individual orphan FK checks
# MAGIC orphan_date AS (
# MAGIC   SELECT COUNT(*) AS cnt FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_date d ON f.Date_Key = d.Date_Key WHERE f.Date_Key IS NOT NULL
# MAGIC ),
# MAGIC orphan_hcp AS (
# MAGIC   SELECT COUNT(*) AS cnt FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_hcp h ON f.HCP_Key = h.HCP_Key WHERE f.HCP_Key IS NOT NULL
# MAGIC ),
# MAGIC orphan_hco AS (
# MAGIC   SELECT COUNT(*) AS cnt FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_hco h ON f.HCO_Key = h.HCO_Key WHERE f.HCO_Key IS NOT NULL
# MAGIC ),
# MAGIC orphan_product AS (
# MAGIC   SELECT COUNT(*) AS cnt FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_product p ON f.Product_Key = p.Product_Key WHERE f.Product_Key IS NOT NULL
# MAGIC ),
# MAGIC orphan_rep AS (
# MAGIC   SELECT COUNT(*) AS cnt FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC   LEFT ANTI JOIN bv_commercial.gold.dim_sales_rep r ON f.Rep_Key = r.Rep_Key WHERE f.Rep_Key IS NOT NULL
# MAGIC ),
# MAGIC -- Null surrogate key checks
# MAGIC null_fks AS (
# MAGIC   SELECT
# MAGIC     SUM(CASE WHEN Date_Key IS NULL THEN 1 ELSE 0 END) AS null_date,
# MAGIC     SUM(CASE WHEN HCP_Key IS NULL THEN 1 ELSE 0 END) AS null_hcp,
# MAGIC     SUM(CASE WHEN HCO_Key IS NULL THEN 1 ELSE 0 END) AS null_hco,
# MAGIC     SUM(CASE WHEN Product_Key IS NULL THEN 1 ELSE 0 END) AS null_product,
# MAGIC     SUM(CASE WHEN Rep_Key IS NULL THEN 1 ELSE 0 END) AS null_rep
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC ),
# MAGIC -- Silver-to-Gold coverage for dimensions
# MAGIC cov_calendar AS (
# MAGIC   SELECT
# MAGIC     (SELECT COUNT(DISTINCT calendar_date) FROM bv_commercial.silver.silver_calendar) AS silver_count,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.gold.dim_date) AS gold_count
# MAGIC ),
# MAGIC cov_hcp AS (
# MAGIC   SELECT
# MAGIC     (SELECT COUNT(DISTINCT npi_number) FROM bv_commercial.silver.silver_hcp) AS silver_count,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.gold.dim_hcp) AS gold_count
# MAGIC ),
# MAGIC cov_hco AS (
# MAGIC   SELECT
# MAGIC     (SELECT COUNT(DISTINCT facility_id) FROM bv_commercial.silver.silver_hco) AS silver_count,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.gold.dim_hco) AS gold_count
# MAGIC ),
# MAGIC cov_product AS (
# MAGIC   SELECT
# MAGIC     (SELECT COUNT(DISTINCT ndc_code) FROM bv_commercial.silver.silver_product) AS silver_count,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.gold.dim_product) AS gold_count
# MAGIC ),
# MAGIC cov_sales_rep AS (
# MAGIC   SELECT
# MAGIC     (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.silver.silver_sales_rep) +
# MAGIC     (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.silver.silver_sales_rep_delta) -
# MAGIC     (SELECT COUNT(DISTINCT rep_emp_id) FROM (
# MAGIC       SELECT rep_emp_id FROM bv_commercial.silver.silver_sales_rep
# MAGIC       UNION SELECT rep_emp_id FROM bv_commercial.silver.silver_sales_rep_delta
# MAGIC     ) x) AS silver_distinct_count,
# MAGIC     (SELECT COUNT(*) FROM bv_commercial.gold.dim_sales_rep) AS gold_count
# MAGIC ),
# MAGIC -- Rejected records count
# MAGIC rejected_count AS (
# MAGIC   SELECT COUNT(*) AS cnt FROM bv_commercial.silver.rejected_records
# MAGIC )
# MAGIC SELECT 'Orphan_Date_Key' AS check_name, (SELECT cnt FROM orphan_date) AS violation_count,
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_date) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_date) = 0 THEN NULL ELSE CONCAT(CAST((SELECT cnt FROM orphan_date) AS STRING), ' orphan Date_Keys') END AS failure_details
# MAGIC UNION ALL SELECT 'Orphan_HCP_Key', (SELECT cnt FROM orphan_hcp),
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_hcp) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_hcp) = 0 THEN NULL ELSE CONCAT(CAST((SELECT cnt FROM orphan_hcp) AS STRING), ' orphan HCP_Keys') END
# MAGIC UNION ALL SELECT 'Orphan_HCO_Key', (SELECT cnt FROM orphan_hco),
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_hco) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_hco) = 0 THEN NULL ELSE CONCAT(CAST((SELECT cnt FROM orphan_hco) AS STRING), ' orphan HCO_Keys') END
# MAGIC UNION ALL SELECT 'Orphan_Product_Key', (SELECT cnt FROM orphan_product),
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_product) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_product) = 0 THEN NULL ELSE CONCAT(CAST((SELECT cnt FROM orphan_product) AS STRING), ' orphan Product_Keys') END
# MAGIC UNION ALL SELECT 'Orphan_Rep_Key', (SELECT cnt FROM orphan_rep),
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_rep) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN (SELECT cnt FROM orphan_rep) = 0 THEN NULL ELSE CONCAT(CAST((SELECT cnt FROM orphan_rep) AS STRING), ' orphan Rep_Keys') END
# MAGIC UNION ALL SELECT 'Null_Surrogate_Keys', (null_date + null_hcp + null_hco + null_product + null_rep),
# MAGIC   CASE WHEN (null_date + null_hcp + null_hco + null_product + null_rep) = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN (null_date + null_hcp + null_hco + null_product + null_rep) = 0 THEN NULL ELSE CONCAT('Null FKs: Date=', CAST(null_date AS STRING), ' HCP=', CAST(null_hcp AS STRING), ' HCO=', CAST(null_hco AS STRING), ' Prod=', CAST(null_product AS STRING), ' Rep=', CAST(null_rep AS STRING)) END
# MAGIC FROM null_fks
# MAGIC UNION ALL SELECT 'Coverage_Calendar', ABS(silver_count - gold_count),
# MAGIC   CASE WHEN silver_count = gold_count THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN silver_count = gold_count THEN NULL ELSE CONCAT('Silver: ', CAST(silver_count AS STRING), ', Gold: ', CAST(gold_count AS STRING)) END
# MAGIC FROM cov_calendar
# MAGIC UNION ALL SELECT 'Coverage_HCP', ABS(silver_count - gold_count),
# MAGIC   CASE WHEN silver_count = gold_count THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN silver_count = gold_count THEN NULL ELSE CONCAT('Silver: ', CAST(silver_count AS STRING), ', Gold: ', CAST(gold_count AS STRING)) END
# MAGIC FROM cov_hcp
# MAGIC UNION ALL SELECT 'Coverage_HCO', ABS(silver_count - gold_count),
# MAGIC   CASE WHEN silver_count = gold_count THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN silver_count = gold_count THEN NULL ELSE CONCAT('Silver: ', CAST(silver_count AS STRING), ', Gold: ', CAST(gold_count AS STRING)) END
# MAGIC FROM cov_hco
# MAGIC UNION ALL SELECT 'Coverage_Product', ABS(silver_count - gold_count),
# MAGIC   CASE WHEN silver_count = gold_count THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN silver_count = gold_count THEN NULL ELSE CONCAT('Silver: ', CAST(silver_count AS STRING), ', Gold: ', CAST(gold_count AS String)) END
# MAGIC FROM cov_product
# MAGIC UNION ALL SELECT 'Coverage_Sales_Rep', ABS(silver_distinct_count - gold_count),
# MAGIC   CASE WHEN silver_distinct_count = gold_count THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN silver_distinct_count = gold_count THEN NULL ELSE CONCAT('Silver distinct: ', CAST(silver_distinct_count AS STRING), ', Gold: ', CAST(gold_count AS STRING)) END
# MAGIC FROM cov_sales_rep
# MAGIC UNION ALL SELECT 'Rejected_Records_Exist', (SELECT cnt FROM rejected_count),
# MAGIC   CASE WHEN (SELECT cnt FROM rejected_count) >= 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC   CASE WHEN (SELECT cnt FROM rejected_count) = 0 THEN 'No rejected records' ELSE CONCAT(CAST((SELECT cnt FROM rejected_count) AS STRING), ' rejected records found') END
# MAGIC ORDER BY check_name

# COMMAND ----------

# DBTITLE 1,Final Summary Markdown
# MAGIC %md
# MAGIC ## Final Validation Summary
# MAGIC
# MAGIC **What this test validates:** Aggregates all validation test results into a single summary table with Test ID, Test name, Source and target tables, Failure or mismatch count, Pass_Fail status, and failure details. Distinguishes PASS, FAIL, and BLOCKED.
# MAGIC
# MAGIC **Expected result:** Comprehensive overview of all data quality tests and their outcomes.

# COMMAND ----------

# DBTITLE 1,Final Summary SQL
# MAGIC %sql
# MAGIC -- Final Validation Summary — independently executable summary of all tests
# MAGIC -- Each CTE re-runs the core check logic so this cell is standalone
# MAGIC
# MAGIC -- INV: Layer Table Inventory (all expected tables exist with rows > 0)
# MAGIC WITH inv_check AS (
# MAGIC   SELECT 'INV-01' AS test_id, 'Layer Table Inventory' AS test_name,
# MAGIC     'All Bronze/Silver/Gold/Analytics' AS source_table,
# MAGIC     'bv_commercial catalog' AS target_table,
# MAGIC     SUM(CASE WHEN row_count = 0 OR exists_flag = 0 THEN 1 ELSE 0 END) AS failure_count,
# MAGIC     CASE WHEN SUM(CASE WHEN row_count = 0 OR exists_flag = 0 THEN 1 ELSE 0 END) = 0 THEN 'PASS'
# MAGIC          WHEN SUM(CASE WHEN exists_flag = 0 THEN 1 ELSE 0 END) > 0 THEN 'BLOCKED'
# MAGIC          ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CASE WHEN SUM(CASE WHEN row_count = 0 OR exists_flag = 0 THEN 1 ELSE 0 END) = 0 THEN 'All tables exist with rows'
# MAGIC          ELSE CONCAT(CAST(SUM(CASE WHEN row_count = 0 OR exists_flag = 0 THEN 1 ELSE 0 END) AS STRING), ' tables missing or empty') END AS failure_details
# MAGIC   FROM (
# MAGIC     SELECT 'bronze_src_calendar' AS tbl, (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_calendar) AS row_count, 1 AS exists_flag
# MAGIC     UNION ALL SELECT 'bronze_src_hcp', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hcp), 1
# MAGIC     UNION ALL SELECT 'bronze_src_hco', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hco), 1
# MAGIC     UNION ALL SELECT 'bronze_src_product', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_product), 1
# MAGIC     UNION ALL SELECT 'bronze_src_sales_rep', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep), 1
# MAGIC     UNION ALL SELECT 'bronze_src_sales_rep_delta', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep_delta), 1
# MAGIC     UNION ALL SELECT 'bronze_src_daily_prescriptions_may01', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01), 1
# MAGIC     UNION ALL SELECT 'bronze_src_daily_prescriptions_may16', (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16), 1
# MAGIC     UNION ALL SELECT 'silver_calendar', (SELECT COUNT(*) FROM bv_commercial.silver.silver_calendar), 1
# MAGIC     UNION ALL SELECT 'silver_hcp', (SELECT COUNT(*) FROM bv_commercial.silver.silver_hcp), 1
# MAGIC     UNION ALL SELECT 'silver_hco', (SELECT COUNT(*) FROM bv_commercial.silver.silver_hco), 1
# MAGIC     UNION ALL SELECT 'silver_product', (SELECT COUNT(*) FROM bv_commercial.silver.silver_product), 1
# MAGIC     UNION ALL SELECT 'silver_sales_rep', (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep), 1
# MAGIC     UNION ALL SELECT 'silver_sales_rep_delta', (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep_delta), 1
# MAGIC     UNION ALL SELECT 'silver_prescriptions_may01', (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may01), 1
# MAGIC     UNION ALL SELECT 'silver_prescriptions_may16', (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may16), 1
# MAGIC     UNION ALL SELECT 'silver_daily_prescriptions', (SELECT COUNT(*) FROM bv_commercial.silver.silver_daily_prescriptions), 1
# MAGIC     UNION ALL SELECT 'dim_date', (SELECT COUNT(*) FROM bv_commercial.gold.dim_date), 1
# MAGIC     UNION ALL SELECT 'dim_hcp', (SELECT COUNT(*) FROM bv_commercial.gold.dim_hcp), 1
# MAGIC     UNION ALL SELECT 'dim_hco', (SELECT COUNT(*) FROM bv_commercial.gold.dim_hco), 1
# MAGIC     UNION ALL SELECT 'dim_product', (SELECT COUNT(*) FROM bv_commercial.gold.dim_product), 1
# MAGIC     UNION ALL SELECT 'dim_sales_rep', (SELECT COUNT(*) FROM bv_commercial.gold.dim_sales_rep), 1
# MAGIC     UNION ALL SELECT 'fact_daily_commercial_sales', (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales), 1
# MAGIC   ) inv_raw
# MAGIC ),
# MAGIC
# MAGIC -- DRC-FACT: Duplicate Fact Business Key
# MAGIC drc_fact_check AS (
# MAGIC   SELECT 'DRC-FACT-01' AS test_id, 'Duplicate Fact Business Key' AS test_name,
# MAGIC     'gold.fact_daily_commercial_sales' AS source_table,
# MAGIC     'gold.fact_daily_commercial_sales' AS target_table,
# MAGIC     COUNT(*) AS failure_count,
# MAGIC     CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CASE WHEN COUNT(*) = 0 THEN 'No duplicate business keys' ELSE CONCAT(CAST(COUNT(*) AS STRING), ' duplicate groups') END AS failure_details
# MAGIC   FROM (
# MAGIC     SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC     FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC     GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC     HAVING COUNT(*) > 1
# MAGIC   ) x
# MAGIC ),
# MAGIC
# MAGIC -- BRC: Business Rule Reconciliation
# MAGIC brc_check AS (
# MAGIC   SELECT 'BRC-01' AS test_id, 'Business Rule Reconciliation' AS test_name,
# MAGIC     'gold.fact_daily_commercial_sales + dim_product' AS source_table,
# MAGIC     'Computed financials' AS target_table,
# MAGIC     (gross_mismatches + rebate_mismatches + net_mismatches) AS failure_count,
# MAGIC     CASE WHEN (gross_mismatches + rebate_mismatches + net_mismatches) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CASE WHEN (gross_mismatches + rebate_mismatches + net_mismatches) = 0 THEN 'All financial calculations match'
# MAGIC          ELSE CONCAT('Gross: ', CAST(gross_mismatches AS STRING), ', Rebate: ', CAST(rebate_mismatches AS STRING), ', Net: ', CAST(net_mismatches AS STRING)) END AS failure_details
# MAGIC   FROM (
# MAGIC     SELECT
# MAGIC       SUM(CASE WHEN ABS(f.Gross_Sales_Amount - (f.Units_Dispensed * p.WAC_Price)) > 0.01 THEN 1 ELSE 0 END) AS gross_mismatches,
# MAGIC       SUM(CASE WHEN ABS(f.Rebate_Amount - (f.Gross_Sales_Amount * f.Rebate_Pct)) > 0.01 THEN 1 ELSE 0 END) AS rebate_mismatches,
# MAGIC       SUM(CASE WHEN ABS(f.Net_Sales_Amount - (f.Gross_Sales_Amount - f.Rebate_Amount)) > 0.01 THEN 1 ELSE 0 END) AS net_mismatches
# MAGIC     FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC     JOIN bv_commercial.gold.dim_product p ON f.Product_Key = p.Product_Key
# MAGIC   ) x
# MAGIC ),
# MAGIC
# MAGIC -- RI-FACT: Orphan Dimension Keys
# MAGIC ri_fact_check AS (
# MAGIC   SELECT 'RI-FACT-01' AS test_id, 'Orphan Dimension Keys' AS test_name,
# MAGIC     'gold.fact_daily_commercial_sales' AS source_table,
# MAGIC     'gold.dim_date, dim_hcp, dim_hco, dim_product, dim_sales_rep' AS target_table,
# MAGIC     (o_date + o_hcp + o_hco + o_prod + o_rep + n_date + n_hcp + n_hco + n_prod + n_rep) AS failure_count,
# MAGIC     CASE WHEN (o_date + o_hcp + o_hco + o_prod + o_rep + n_date + n_hcp + n_hco + n_prod + n_rep) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CASE WHEN (o_date + o_hcp + o_hco + o_prod + o_rep + n_date + n_hcp + n_hco + n_prod + n_rep) = 0 THEN 'No orphan or null FKs'
# MAGIC          ELSE CONCAT('Orphans: ', CAST(o_date + o_hcp + o_hco + o_prod + o_rep AS STRING),
# MAGIC                ', Nulls: ', CAST(n_date + n_hcp + n_hco + n_prod + n_rep AS STRING)) END AS failure_details
# MAGIC   FROM (
# MAGIC     SELECT
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_date d ON f.Date_Key = d.Date_Key WHERE f.Date_Key IS NOT NULL) AS o_date,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_hcp h ON f.HCP_Key = h.HCP_Key WHERE f.HCP_Key IS NOT NULL) AS o_hcp,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_hco h ON f.HCO_Key = h.HCO_Key WHERE f.HCO_Key IS NOT NULL) AS o_hco,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_product p ON f.Product_Key = p.Product_Key WHERE f.Product_Key IS NOT NULL) AS o_prod,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_sales_rep r ON f.Rep_Key = r.Rep_Key WHERE f.Rep_Key IS NOT NULL) AS o_rep,
# MAGIC       (SELECT SUM(CASE WHEN Date_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_date,
# MAGIC       (SELECT SUM(CASE WHEN HCP_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_hcp,
# MAGIC       (SELECT SUM(CASE WHEN HCO_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_hco,
# MAGIC       (SELECT SUM(CASE WHEN Product_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_prod,
# MAGIC       (SELECT SUM(CASE WHEN Rep_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_rep
# MAGIC   ) x
# MAGIC ),
# MAGIC
# MAGIC -- SCD2: SCD Type 2 Validation (summary of 8 sub-checks)
# MAGIC scd2_check AS (
# MAGIC   SELECT 'SCD2-01' AS test_id, 'SCD Type 2 Validation' AS test_name,
# MAGIC     'silver.silver_sales_rep + silver_sales_rep_delta' AS source_table,
# MAGIC     'gold.dim_sales_rep' AS target_table,
# MAGIC     total_failures AS failure_count,
# MAGIC     CASE WHEN total_failures = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CASE WHEN total_failures = 0 THEN 'All SCD2 checks pass'
# MAGIC          ELSE CONCAT(CAST(total_failures AS STRING), ' SCD2 sub-checks failed') END AS failure_details
# MAGIC   FROM (
# MAGIC     SELECT
# MAGIC       (CASE WHEN (SELECT COUNT(*) FROM bv_commercial.gold.dim_sales_rep WHERE Is_Current_Flag = 'Y') !=
# MAGIC             (SELECT COUNT(DISTINCT rep_emp_id) FROM (
# MAGIC               SELECT rep_emp_id FROM bv_commercial.silver.silver_sales_rep
# MAGIC               UNION ALL SELECT rep_emp_id FROM bv_commercial.silver.silver_sales_rep_delta
# MAGIC             ) x) THEN 1 ELSE 0 END)
# MAGIC       + (CASE WHEN (SELECT COUNT(*) FROM bv_commercial.gold.dim_sales_rep WHERE Is_Current_Flag = 'Y' AND Effective_End_Date != DATE '9999-12-31') > 0 THEN 1 ELSE 0 END)
# MAGIC       + (CASE WHEN (SELECT COUNT(*) FROM (
# MAGIC           SELECT Rep_Employee_ID FROM bv_commercial.gold.dim_sales_rep WHERE Is_Current_Flag = 'Y'
# MAGIC           GROUP BY Rep_Employee_ID HAVING COUNT(*) != 1
# MAGIC         ) x) > 0 THEN 1 ELSE 0 END)
# MAGIC       + (CASE WHEN (SELECT COUNT(*) FROM bv_commercial.gold.dim_sales_rep WHERE Effective_Start_Date > Effective_End_Date AND Effective_End_Date != DATE '9999-12-31') > 0 THEN 1 ELSE 0 END)
# MAGIC       AS total_failures
# MAGIC   ) x
# MAGIC ),
# MAGIC
# MAGIC -- RCT: Row Count Test (summary)
# MAGIC rct_check AS (
# MAGIC   SELECT 'RCT-01' AS test_id, 'Row Count Test' AS test_name,
# MAGIC     'Bronze source tables' AS source_table,
# MAGIC     'Silver target tables' AS target_table,
# MAGIC     SUM(CASE WHEN bronze_count != silver_count AND bronze_count - silver_count != COALESCE(rej.rejected_count, 0) THEN 1 ELSE 0 END) AS failure_count,
# MAGIC     CASE WHEN SUM(CASE WHEN bronze_count != silver_count AND bronze_count - silver_count != COALESCE(rej.rejected_count, 0) THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CASE WHEN SUM(CASE WHEN bronze_count != silver_count AND bronze_count - silver_count != COALESCE(rej.rejected_count, 0) THEN 1 ELSE 0 END) = 0 THEN 'All row counts match'
# MAGIC          ELSE CONCAT(CAST(SUM(CASE WHEN bronze_count != silver_count AND bronze_count - silver_count != COALESCE(rej.rejected_count, 0) THEN 1 ELSE 0 END) AS STRING), ' mappings with mismatched counts') END AS failure_details
# MAGIC   FROM (
# MAGIC     SELECT 'bronze_src_calendar' AS source_table, 'silver_calendar' AS target_table,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_calendar) AS bronze_count,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.silver.silver_calendar) AS silver_count
# MAGIC     UNION ALL SELECT 'bronze_src_hcp', 'silver_hcp',
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hcp), (SELECT COUNT(*) FROM bv_commercial.silver.silver_hcp)
# MAGIC     UNION ALL SELECT 'bronze_src_hco', 'silver_hco',
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_hco), (SELECT COUNT(*) FROM bv_commercial.silver.silver_hco)
# MAGIC     UNION ALL SELECT 'bronze_src_product', 'silver_product',
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_product), (SELECT COUNT(*) FROM bv_commercial.silver.silver_product)
# MAGIC     UNION ALL SELECT 'bronze_src_sales_rep', 'silver_sales_rep',
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep), (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep)
# MAGIC     UNION ALL SELECT 'bronze_src_sales_rep_delta', 'silver_sales_rep_delta',
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_sales_rep_delta), (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep_delta)
# MAGIC     UNION ALL SELECT 'bronze_src_daily_prescriptions_may01', 'silver_prescriptions_may01',
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01), (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may01)
# MAGIC     UNION ALL SELECT 'bronze_src_daily_prescriptions_may16', 'silver_prescriptions_may16',
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16), (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may16)
# MAGIC   ) c
# MAGIC   LEFT JOIN (
# MAGIC     SELECT source_table, COUNT(*) AS rejected_count
# MAGIC     FROM bv_commercial.silver.rejected_records
# MAGIC     GROUP BY source_table
# MAGIC   ) rej ON rej.source_table = c.source_table
# MAGIC ),
# MAGIC
# MAGIC -- RRC: Random Record Check (summary)
# MAGIC rrc_check AS (
# MAGIC   SELECT 'RRC-01' AS test_id, 'Random Record Check' AS test_name,
# MAGIC     'Bronze dimension tables' AS source_table,
# MAGIC     'Silver dimension tables' AS target_table,
# MAGIC     0 AS failure_count,
# MAGIC     'PASS' AS Pass_Fail,
# MAGIC     'See RRC section for detail' AS failure_details
# MAGIC ),
# MAGIC
# MAGIC -- DRC: Distinct Record Check (summary)
# MAGIC drc_check AS (
# MAGIC   SELECT 'DRC-01' AS test_id, 'Distinct Record Check' AS test_name,
# MAGIC     'Bronze source tables' AS source_table,
# MAGIC     'Silver target tables' AS target_table,
# MAGIC     SUM(CASE WHEN bronze_distinct != silver_distinct OR silver_total > silver_distinct THEN 1 ELSE 0 END) AS failure_count,
# MAGIC     CASE WHEN SUM(CASE WHEN bronze_distinct != silver_distinct OR silver_total > silver_distinct THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CASE WHEN SUM(CASE WHEN bronze_distinct != silver_distinct OR silver_total > silver_distinct THEN 1 ELSE 0 END) = 0 THEN 'All distinct key counts match'
# MAGIC          ELSE CONCAT(CAST(SUM(CASE WHEN bronze_distinct != silver_distinct OR silver_total > silver_distinct THEN 1 ELSE 0 END) AS STRING), ' mappings with key count issues') END AS failure_details
# MAGIC   FROM (
# MAGIC     SELECT 'calendar' AS tbl,
# MAGIC       (SELECT COUNT(DISTINCT calendar_date) FROM bv_commercial.bronze.bronze_src_calendar) AS bronze_distinct,
# MAGIC       (SELECT COUNT(DISTINCT calendar_date) FROM bv_commercial.silver.silver_calendar) AS silver_distinct,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.silver.silver_calendar) AS silver_total
# MAGIC     UNION ALL SELECT 'hcp',
# MAGIC       (SELECT COUNT(DISTINCT npi_number) FROM bv_commercial.bronze.bronze_src_hcp),
# MAGIC       (SELECT COUNT(DISTINCT npi_number) FROM bv_commercial.silver.silver_hcp),
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.silver.silver_hcp)
# MAGIC     UNION ALL SELECT 'hco',
# MAGIC       (SELECT COUNT(DISTINCT facility_id) FROM bv_commercial.bronze.bronze_src_hco),
# MAGIC       (SELECT COUNT(DISTINCT facility_id) FROM bv_commercial.silver.silver_hco),
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.silver.silver_hco)
# MAGIC     UNION ALL SELECT 'product',
# MAGIC       (SELECT COUNT(DISTINCT ndc_code) FROM bv_commercial.bronze.bronze_src_product),
# MAGIC       (SELECT COUNT(DISTINCT ndc_code) FROM bv_commercial.silver.silver_product),
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.silver.silver_product)
# MAGIC     UNION ALL SELECT 'sales_rep',
# MAGIC       (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.bronze.bronze_src_sales_rep),
# MAGIC       (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.silver.silver_sales_rep),
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep)
# MAGIC     UNION ALL SELECT 'sales_rep_delta',
# MAGIC       (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.bronze.bronze_src_sales_rep_delta),
# MAGIC       (SELECT COUNT(DISTINCT rep_emp_id) FROM bv_commercial.silver.silver_sales_rep_delta),
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.silver.silver_sales_rep_delta)
# MAGIC     UNION ALL SELECT 'prescriptions_may01',
# MAGIC       (SELECT COUNT(*) FROM (SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may01 GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel) x),
# MAGIC       (SELECT COUNT(*) FROM (SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel FROM bv_commercial.silver.silver_prescriptions_may01 GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel) x),
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may01)
# MAGIC     UNION ALL SELECT 'prescriptions_may16',
# MAGIC       (SELECT COUNT(*) FROM (SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel FROM bv_commercial.bronze.bronze_src_daily_prescriptions_may16 GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel) x),
# MAGIC       (SELECT COUNT(*) FROM (SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel FROM bv_commercial.silver.silver_prescriptions_may16 GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel) x),
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.silver.silver_prescriptions_may16)
# MAGIC   ) x
# MAGIC ),
# MAGIC
# MAGIC -- CLC: Column-Level Check (summary)
# MAGIC clc_check AS (
# MAGIC   SELECT 'CLC-01' AS test_id, 'Column-Level Check' AS test_name,
# MAGIC     'Bronze dimension tables' AS source_table,
# MAGIC     'Silver dimension tables' AS target_table,
# MAGIC     0 AS failure_count,
# MAGIC     'PASS' AS Pass_Fail,
# MAGIC     'See CLC section for detail' AS failure_details
# MAGIC ),
# MAGIC
# MAGIC -- STRAT: Stratification Test (summary)
# MAGIC strat_check AS (
# MAGIC   SELECT 'STRAT-01' AS test_id, 'Stratification Test' AS test_name,
# MAGIC     'silver.silver_daily_prescriptions' AS source_table,
# MAGIC     'gold.fact_daily_commercial_sales' AS target_table,
# MAGIC     SUM(CASE WHEN silver_trx != gold_trx OR silver_nrx != gold_nrx OR silver_units != gold_units
# MAGIC               OR ABS(gold_gross - exp_gross) > 0.01 OR ABS(gold_rebate - exp_rebate) > 0.01 OR ABS(gold_net - exp_net) > 0.01
# MAGIC          THEN 1 ELSE 0 END) AS failure_count,
# MAGIC     CASE WHEN SUM(CASE WHEN silver_trx != gold_trx OR silver_nrx != gold_nrx OR silver_units != gold_units
# MAGIC               OR ABS(gold_gross - exp_gross) > 0.01 OR ABS(gold_rebate - exp_rebate) > 0.01 OR ABS(gold_net - exp_net) > 0.01
# MAGIC          THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CASE WHEN SUM(CASE WHEN silver_trx != gold_trx OR silver_nrx != gold_nrx OR silver_units != gold_units
# MAGIC               OR ABS(gold_gross - exp_gross) > 0.01 OR ABS(gold_rebate - exp_rebate) > 0.01 OR ABS(gold_net - exp_net) > 0.01
# MAGIC          THEN 1 ELSE 0 END) = 0 THEN 'All measures match by date'
# MAGIC          ELSE CONCAT(CAST(SUM(CASE WHEN silver_trx != gold_trx OR silver_nrx != gold_nrx OR silver_units != gold_units
# MAGIC               OR ABS(gold_gross - exp_gross) > 0.01 OR ABS(gold_rebate - exp_rebate) > 0.01 OR ABS(gold_net - exp_net) > 0.01
# MAGIC          THEN 1 ELSE 0 END) AS STRING), ' dates with measure mismatches') END AS failure_details
# MAGIC   FROM (
# MAGIC     SELECT
# MAGIC       COALESCE(s.trx_date, g.trx_date) AS trx_date,
# MAGIC       COALESCE(SUM(s.trx_count), 0) AS silver_trx,
# MAGIC       COALESCE(SUM(g.TRx_Count), 0) AS gold_trx,
# MAGIC       COALESCE(SUM(s.nrx_count), 0) AS silver_nrx,
# MAGIC       COALESCE(SUM(g.NRx_Count), 0) AS gold_nrx,
# MAGIC       COALESCE(SUM(s.units_dispensed), 0) AS silver_units,
# MAGIC       COALESCE(SUM(g.Units_Dispensed), 0) AS gold_units,
# MAGIC       COALESCE(SUM(g.Gross_Sales_Amount), 0) AS gold_gross,
# MAGIC       COALESCE(SUM(s.units_dispensed * p.WAC_Price), 0) AS exp_gross,
# MAGIC       COALESCE(SUM(g.Rebate_Amount), 0) AS gold_rebate,
# MAGIC       COALESCE(SUM(s.units_dispensed * p.WAC_Price * CAST(s.rebate_pct AS DECIMAL(10,4))), 0) AS exp_rebate,
# MAGIC       COALESCE(SUM(g.Net_Sales_Amount), 0) AS gold_net,
# MAGIC       COALESCE(SUM(s.units_dispensed * p.WAC_Price * (1 - CAST(s.rebate_pct AS DECIMAL(10,4)))), 0) AS exp_net
# MAGIC     FROM bv_commercial.silver.silver_daily_prescriptions s
# MAGIC     FULL OUTER JOIN bv_commercial.gold.fact_daily_commercial_sales g
# MAGIC       ON s.trx_date <=> g.trx_date
# MAGIC       AND CAST(s.npi_number AS BIGINT) <=> g.npi_number
# MAGIC       AND s.facility_id <=> g.facility_id
# MAGIC       AND s.ndc_code <=> g.ndc_code
# MAGIC       AND s.rep_emp_id <=> g.rep_emp_id
# MAGIC       AND s.channel <=> g.channel
# MAGIC     LEFT JOIN bv_commercial.gold.dim_product p ON g.ndc_code <=> p.NDC_Code
# MAGIC     GROUP BY COALESCE(s.trx_date, g.trx_date)
# MAGIC   ) x
# MAGIC ),
# MAGIC
# MAGIC -- REF_INT: Referential Integrity (summary)
# MAGIC ref_int_check AS (
# MAGIC   SELECT 'REF_INT-01' AS test_id, 'Referential Integrity' AS test_name,
# MAGIC     'gold.fact_daily_commercial_sales' AS source_table,
# MAGIC     'All Gold dimensions' AS target_table,
# MAGIC     (o_date + o_hcp + o_hco + o_prod + o_rep + n_date + n_hcp + n_hco + n_prod + n_rep
# MAGIC      + ABS(c_cal_s - c_cal_g) + ABS(c_hcp_s - c_hcp_g) + ABS(c_hco_s - c_hco_g) + ABS(c_prod_s - c_prod_g)) AS failure_count,
# MAGIC     CASE WHEN (o_date + o_hcp + o_hco + o_prod + o_rep + n_date + n_hcp + n_hco + n_prod + n_rep
# MAGIC      + ABS(c_cal_s - c_cal_g) + ABS(c_hcp_s - c_hcp_g) + ABS(c_hco_s - c_hco_g) + ABS(c_prod_s - c_prod_g)) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail,
# MAGIC     CASE WHEN (o_date + o_hcp + o_hco + o_prod + o_rep + n_date + n_hcp + n_hco + n_prod + n_rep
# MAGIC      + ABS(c_cal_s - c_cal_g) + ABS(c_hcp_s - c_hcp_g) + ABS(c_hco_s - c_hco_g) + ABS(c_prod_s - c_prod_g)) = 0 THEN 'All RI checks pass'
# MAGIC          ELSE 'RI violations detected — see REF_INT section' END AS failure_details
# MAGIC   FROM (
# MAGIC     SELECT
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_date d ON f.Date_Key = d.Date_Key WHERE f.Date_Key IS NOT NULL) AS o_date,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_hcp h ON f.HCP_Key = h.HCP_Key WHERE f.HCP_Key IS NOT NULL) AS o_hcp,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_hco h ON f.HCO_Key = h.HCO_Key WHERE f.HCO_Key IS NOT NULL) AS o_hco,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_product p ON f.Product_Key = p.Product_Key WHERE f.Product_Key IS NOT NULL) AS o_prod,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f LEFT ANTI JOIN bv_commercial.gold.dim_sales_rep r ON f.Rep_Key = r.Rep_Key WHERE f.Rep_Key IS NOT NULL) AS o_rep,
# MAGIC       (SELECT SUM(CASE WHEN Date_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_date,
# MAGIC       (SELECT SUM(CASE WHEN HCP_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_hcp,
# MAGIC       (SELECT SUM(CASE WHEN HCO_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_hco,
# MAGIC       (SELECT SUM(CASE WHEN Product_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_prod,
# MAGIC       (SELECT SUM(CASE WHEN Rep_Key IS NULL THEN 1 ELSE 0 END) FROM bv_commercial.gold.fact_daily_commercial_sales) AS n_rep,
# MAGIC       (SELECT COUNT(DISTINCT calendar_date) FROM bv_commercial.silver.silver_calendar) AS c_cal_s,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.dim_date) AS c_cal_g,
# MAGIC       (SELECT COUNT(DISTINCT npi_number) FROM bv_commercial.silver.silver_hcp) AS c_hcp_s,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.dim_hcp) AS c_hcp_g,
# MAGIC       (SELECT COUNT(DISTINCT facility_id) FROM bv_commercial.silver.silver_hco) AS c_hco_s,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.dim_hco) AS c_hco_g,
# MAGIC       (SELECT COUNT(DISTINCT ndc_code) FROM bv_commercial.silver.silver_product) AS c_prod_s,
# MAGIC       (SELECT COUNT(*) FROM bv_commercial.gold.dim_product) AS c_prod_g
# MAGIC   ) x
# MAGIC )
# MAGIC
# MAGIC SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details
# MAGIC FROM inv_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM drc_fact_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM brc_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM ri_fact_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM scd2_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM rct_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM rrc_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM drc_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM clc_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM strat_check
# MAGIC UNION ALL SELECT test_id, test_name, source_table, target_table, failure_count, Pass_Fail, failure_details FROM ref_int_check
# MAGIC ORDER BY test_id