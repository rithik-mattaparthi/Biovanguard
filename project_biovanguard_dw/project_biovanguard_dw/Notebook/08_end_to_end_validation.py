# Databricks notebook source
# DBTITLE 1,Title and Description
# MAGIC %md
# MAGIC # 08 — End-to-End Validation
# MAGIC
# MAGIC This notebook runs read-only validation checks against `bv_commercial.gold.fact_daily_commercial_sales` and its supporting objects. No tables are created, modified, or dropped.
# MAGIC
# MAGIC ## Validation checks performed
# MAGIC 1. Fact grain uniqueness — no duplicate business keys
# MAGIC 2. Expected batch counts — 100 rows per batch, 200 total
# MAGIC 3. Foreign key integrity — all 5 dimension keys resolve (null check + orphan check)
# MAGIC 4. Business calculations — Gross, Rebate, Net formulas match stored values
# MAGIC 5. SCD2 point-in-time attribution — each fact row's Rep_Key is valid on its trx_date
# MAGIC 6. Control-table status — latest batch statuses from vw_fact_load_audit
# MAGIC 7. Source-to-target reconciliation — TRx totals match between silver source and gold fact
# MAGIC
# MAGIC ## Expected results
# MAGIC - 0 duplicate grain groups
# MAGIC - 0 null foreign keys
# MAGIC - 0 orphaned foreign keys
# MAGIC - 0 business calculation mismatches
# MAGIC - 0 SCD2 attribution mismatches
# MAGIC - Both batches SUCCESS or SKIPPED
# MAGIC - Source TRx = Target TRx for each batch

# COMMAND ----------

# DBTITLE 1,Step 1 — Fact grain uniqueness
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 1: Fact grain uniqueness check
# MAGIC -- ============================================================
# MAGIC -- The business grain is: trx_date + npi_number + facility_id + ndc_code + rep_emp_id + channel
# MAGIC -- If any group has COUNT(*) > 1, there are duplicate business records.
# MAGIC -- Expected: 0 duplicate groups (all rows have a unique grain)
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT 'GRAIN_DUPLICATE_GROUPS' AS check_name,
# MAGIC        COUNT(*) AS dup_groups
# MAGIC FROM (
# MAGIC   SELECT trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel,
# MAGIC          COUNT(*) AS cnt
# MAGIC   FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC   GROUP BY trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel
# MAGIC   HAVING COUNT(*) > 1
# MAGIC ) d;

# COMMAND ----------

# DBTITLE 1,Step 2 — Expected batch counts
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 2: Expected batch counts
# MAGIC -- ============================================================
# MAGIC -- Expected: 100 rows for BATCH_MAY01_INITIAL + 100 for BATCH_MAY16_INCREMENTAL = 200 total
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT _load_batch,
# MAGIC        COUNT(*) AS row_count
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC GROUP BY _load_batch
# MAGIC ORDER BY _load_batch;

# COMMAND ----------

# DBTITLE 1,Step 3 — Foreign key integrity
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 3: Foreign key integrity (null keys + orphaned keys)
# MAGIC -- ============================================================
# MAGIC -- Part A: Check for NULL foreign keys in the fact table
# MAGIC -- Part B: Check for orphaned keys (fact key does not exist in dimension)
# MAGIC -- Expected: All zeros (every fact row has valid dimension references)
# MAGIC -- ============================================================
# MAGIC
# MAGIC -- Part A: NULL foreign key counts
# MAGIC SELECT 'NULL_FK_CHECK' AS check_name,
# MAGIC        SUM(CASE WHEN Date_Key IS NULL THEN 1 ELSE 0 END) AS null_date_key,
# MAGIC        SUM(CASE WHEN HCP_Key IS NULL THEN 1 ELSE 0 END) AS null_hcp_key,
# MAGIC        SUM(CASE WHEN HCO_Key IS NULL THEN 1 ELSE 0 END) AS null_hco_key,
# MAGIC        SUM(CASE WHEN Product_Key IS NULL THEN 1 ELSE 0 END) AS null_product_key,
# MAGIC        SUM(CASE WHEN Rep_Key IS NULL THEN 1 ELSE 0 END) AS null_rep_key
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales;
# MAGIC
# MAGIC -- Part B: Orphaned foreign key counts (fact key missing in dimension table)
# MAGIC SELECT 'ORPHAN_FK_CHECK' AS check_name,
# MAGIC        (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC         LEFT JOIN bv_commercial.gold.dim_date d ON f.Date_Key = d.Date_Key
# MAGIC         WHERE d.Date_Key IS NULL) AS orphan_date_keys,
# MAGIC        (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC         LEFT JOIN bv_commercial.gold.dim_hcp h ON f.HCP_Key = h.HCP_Key
# MAGIC         WHERE h.HCP_Key IS NULL) AS orphan_hcp_keys,
# MAGIC        (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC         LEFT JOIN bv_commercial.gold.dim_hco o ON f.HCO_Key = o.HCO_Key
# MAGIC         WHERE o.HCO_Key IS NULL) AS orphan_hco_keys,
# MAGIC        (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC         LEFT JOIN bv_commercial.gold.dim_product p ON f.Product_Key = p.Product_Key
# MAGIC         WHERE p.Product_Key IS NULL) AS orphan_product_keys,
# MAGIC        (SELECT COUNT(*) FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC         LEFT JOIN bv_commercial.gold.dim_sales_rep r ON f.Rep_Key = r.Rep_Key
# MAGIC         WHERE r.Rep_Key IS NULL) AS orphan_rep_keys;

# COMMAND ----------

# DBTITLE 1,Step 4 — Business calculation validation
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 4: Business calculation validation
# MAGIC -- ============================================================
# MAGIC -- Formulas to verify:
# MAGIC --   Gross_Sales_Amount = Units_Dispensed × WAC_Price
# MAGIC --   Rebate_Amount = Gross_Sales_Amount × Rebate_Pct
# MAGIC --   Net_Sales_Amount = Gross_Sales_Amount − Rebate_Amount
# MAGIC -- Expected: 0 mismatches for each formula
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT 'BUSINESS_CALC_CHECK' AS check_name,
# MAGIC        SUM(CASE WHEN ABS(f.Gross_Sales_Amount - f.Units_Dispensed * p.WAC_Price) > 0.01 THEN 1 ELSE 0 END) AS gross_mismatches,
# MAGIC        SUM(CASE WHEN ABS(f.Rebate_Amount - f.Gross_Sales_Amount * f.Rebate_Pct) > 0.01 THEN 1 ELSE 0 END) AS rebate_mismatches,
# MAGIC        SUM(CASE WHEN ABS(f.Net_Sales_Amount - (f.Gross_Sales_Amount - f.Rebate_Amount)) > 0.01 THEN 1 ELSE 0 END) AS net_mismatches
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC LEFT JOIN bv_commercial.gold.dim_product p ON f.Product_Key = p.Product_Key;

# COMMAND ----------

# DBTITLE 1,Step 5 — SCD2 point-in-time attribution
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 5: SCD2 point-in-time Rep_Key attribution
# MAGIC -- ============================================================
# MAGIC -- Each fact row's Rep_Key should resolve to a dim_sales_rep version
# MAGIC -- whose Effective_Start_Date <= trx_date <= Effective_End_Date.
# MAGIC -- The loader uses exactly this join to assign Rep_Key at load time.
# MAGIC -- Expected: 0 mismatched rows
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT 'SCD2_ATTRIBUTION_CHECK' AS check_name,
# MAGIC        COUNT(*) AS mismatched_rows
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC LEFT JOIN bv_commercial.gold.dim_sales_rep r
# MAGIC   ON r.Rep_Key = f.Rep_Key
# MAGIC WHERE f.trx_date NOT BETWEEN r.Effective_Start_Date AND r.Effective_End_Date;

# COMMAND ----------

# DBTITLE 1,Step 6 — Control-table status
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 6: Control-table status
# MAGIC -- ============================================================
# MAGIC -- Shows the latest control row per batch from vw_load_control.
# MAGIC -- Expected: both production batches show SUCCESS or SKIPPED.
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT load_id, table_name, batch_name, watermark_date, rows_processed, status, load_started_at, load_completed_at
# MAGIC FROM bv_commercial.analytics.vw_load_control
# MAGIC WHERE load_id IN (
# MAGIC   SELECT MAX(load_id) FROM bv_commercial.analytics.vw_load_control
# MAGIC   WHERE batch_name IN ('BATCH_MAY01_INITIAL', 'BATCH_MAY16_INCREMENTAL')
# MAGIC   GROUP BY batch_name
# MAGIC )
# MAGIC ORDER BY batch_name;

# COMMAND ----------

# DBTITLE 1,Step 6b — Full control-table history
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 6b: Full control-table history (direct query)
# MAGIC -- ============================================================
# MAGIC -- This shows ALL control rows for the two production batches,
# MAGIC -- directly from the fact_load_control table (not the audit view).
# MAGIC -- Each row represents one attempt (SUCCESS, SKIPPED, FAILED, etc.).
# MAGIC -- Expected: Both batches have at least one SUCCESS; later rows are SKIPPED.
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT load_id, table_name, batch_name, watermark_date, rows_processed, status, load_started_at, load_completed_at
# MAGIC FROM bv_commercial.analytics.vw_load_control
# MAGIC WHERE batch_name IN ('BATCH_MAY01_INITIAL', 'BATCH_MAY16_INCREMENTAL')
# MAGIC ORDER BY load_id DESC;

# COMMAND ----------

# DBTITLE 1,Step 7 — Source-to-target reconciliation
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 7: Source-to-target reconciliation
# MAGIC -- ============================================================
# MAGIC -- Compares TRx totals between the silver source tables and the gold fact table,
# MAGIC -- broken out by batch. If the totals match, all source rows were loaded.
# MAGIC -- Expected: source_trx = target_trx for each batch.
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT 'BATCH_MAY01_INITIAL' AS batch_id,
# MAGIC        (SELECT SUM(trx_count) FROM bv_commercial.silver.silver_prescriptions_may01) AS source_trx,
# MAGIC        (SELECT SUM(TRx_Count) FROM bv_commercial.gold.fact_daily_commercial_sales WHERE _load_batch = 'BATCH_MAY01_INITIAL') AS target_trx,
# MAGIC        CASE WHEN (SELECT SUM(trx_count) FROM bv_commercial.silver.silver_prescriptions_may01)
# MAGIC                  = (SELECT SUM(TRx_Count) FROM bv_commercial.gold.fact_daily_commercial_sales WHERE _load_batch = 'BATCH_MAY01_INITIAL')
# MAGIC             THEN 'MATCH' ELSE 'MISMATCH' END AS reconciliation_status
# MAGIC UNION ALL
# MAGIC SELECT 'BATCH_MAY16_INCREMENTAL',
# MAGIC        (SELECT SUM(trx_count) FROM bv_commercial.silver.silver_prescriptions_may16),
# MAGIC        (SELECT SUM(TRx_Count) FROM bv_commercial.gold.fact_daily_commercial_sales WHERE _load_batch = 'BATCH_MAY16_INCREMENTAL'),
# MAGIC        CASE WHEN (SELECT SUM(trx_count) FROM bv_commercial.silver.silver_prescriptions_may16)
# MAGIC                  = (SELECT SUM(TRx_Count) FROM bv_commercial.gold.fact_daily_commercial_sales WHERE _load_batch = 'BATCH_MAY16_INCREMENTAL')
# MAGIC             THEN 'MATCH' ELSE 'MISMATCH' END;

# COMMAND ----------

# DBTITLE 1,Step 8 — Summary totals
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 8: Summary totals and overall pass/fail
# MAGIC -- ============================================================
# MAGIC -- Displays the aggregate measures across the entire fact table.
# MAGIC -- Expected totals (from prior validation):
# MAGIC --   TRx: 1,920 | NRx: 737 | Units: 1,920
# MAGIC --   Gross: $5,386,925.00 | Rebate: $729,395.50 | Net: $4,657,529.50
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT 'OVERALL_TOTALS' AS check_name,
# MAGIC        COUNT(*) AS total_fact_rows,
# MAGIC        SUM(TRx_Count) AS total_trx,
# MAGIC        SUM(NRx_Count) AS total_nrx,
# MAGIC        SUM(Units_Dispensed) AS total_units,
# MAGIC        SUM(Gross_Sales_Amount) AS total_gross_sales,
# MAGIC        SUM(Rebate_Amount) AS total_rebate,
# MAGIC        SUM(Net_Sales_Amount) AS total_net_sales
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales;