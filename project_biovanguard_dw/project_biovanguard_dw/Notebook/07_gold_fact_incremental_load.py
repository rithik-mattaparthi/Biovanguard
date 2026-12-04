# Databricks notebook source
# DBTITLE 1,Title and Description
# MAGIC %md
# MAGIC # 07 — Gold Fact Incremental Load (BATCH_MAY16_INCREMENTAL)
# MAGIC
# MAGIC This notebook loads the incremental batch of prescription data into `bv_commercial.gold.fact_daily_commercial_sales` using the same control-table-driven stored procedure `load_fact_batch`.
# MAGIC
# MAGIC ## What this notebook does
# MAGIC - Step 1: Calls the stored procedure to load BATCH_MAY16_INCREMENTAL from `silver_prescriptions_may16`
# MAGIC - Step 2: Displays the latest control-table status for this batch
# MAGIC - Step 3: Displays per-batch row counts in the fact table
# MAGIC
# MAGIC ## Idempotency & duplicate prevention
# MAGIC The procedure uses an MERGE on the full business grain (`trx_date + npi_number + facility_id + ndc_code + rep_emp_id + channel`). On reruns:
# MAGIC - If the source fingerprint matches a prior SUCCESS → SKIPPED_ALREADY_LOADED (no rows touched)
# MAGIC - If a row already exists with the same grain → no duplicate is created
# MAGIC - If a row exists but measures differ → source restatement wins (UPDATE, counted as a correction)
# MAGIC - The control table (`fact_load_control`) is never bypassed — every run is logged
# MAGIC
# MAGIC ## Expected behavior
# MAGIC Since this batch already has a SUCCESSFUL load history with the same source fingerprint, the procedure will return `SKIPPED_ALREADY_LOADED` — the fact table will not be modified.
# MAGIC
# MAGIC ## Business grain
# MAGIC `trx_date + npi_number + facility_id + ndc_code + rep_emp_id + channel`
# MAGIC
# MAGIC ## Measures
# MAGIC - Gross_Sales_Amount = Units_Dispensed × WAC_Price
# MAGIC - Rebate_Amount = Gross_Sales_Amount × Rebate_Pct
# MAGIC - Net_Sales_Amount = Gross_Sales_Amount − Rebate_Amount

# COMMAND ----------

# DBTITLE 1,Step 1 — Call the stored procedure
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 1: Load BATCH_MAY16_INCREMENTAL via control-table-driven procedure
# MAGIC -- ============================================================
# MAGIC -- The procedure load_fact_batch() does the following:
# MAGIC --   1. Checks the batch registry (fact_batch_source_v) for the batch_id
# MAGIC --   2. Computes an MD5 source fingerprint
# MAGIC --   3. If a prior SUCCESS exists with the same fingerprint -> SKIPPED_ALREADY_LOADED
# MAGIC --   4. If no prior SUCCESS or fingerprint differs -> claims IN_PROGRESS, stages, MERGEs, finalizes
# MAGIC --   5. The MERGE prevents duplicate business records on reruns
# MAGIC --   6. If a grain-matched row has differing measures -> source restatement UPDATE (correction policy)
# MAGIC --   7. All writes are idempotent — safe to rerun
# MAGIC --
# MAGIC -- Parameters:
# MAGIC --   p_batch_id = 'BATCH_MAY16_INCREMENTAL'
# MAGIC --   p_force   = false  (respect idempotency skip, never bypass control table)
# MAGIC -- ============================================================
# MAGIC
# MAGIC CALL bv_commercial.analytics.load_fact_batch('BATCH_MAY16_INCREMENTAL', false);

# COMMAND ----------

# DBTITLE 1,Step 1b — Set watermark_date
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 1b: Set watermark_date on the latest control row
# MAGIC -- ============================================================
# MAGIC -- The stored procedure does not set watermark_date (added post-creation).
# MAGIC -- This UPDATE is idempotent — only sets watermark_date if it is NULL.
# MAGIC -- Watermark = 2026-05-16 (the trx_date of the MAY16 source data).
# MAGIC -- ============================================================
# MAGIC
# MAGIC UPDATE bv_commercial.analytics.fact_load_control
# MAGIC SET watermark_date = DATE '2026-05-16'
# MAGIC WHERE batch_id = 'BATCH_MAY16_INCREMENTAL'
# MAGIC   AND watermark_date IS NULL;

# COMMAND ----------

# DBTITLE 1,Step 2 — Display latest control-table status
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 2: Show the latest control-table entry for BATCH_MAY16_INCREMENTAL
# MAGIC -- ============================================================
# MAGIC -- vw_load_control exposes the 8 standard control columns.
# MAGIC -- This shows the latest control row for this batch.
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT load_id, table_name, batch_name, watermark_date, rows_processed, status, load_started_at, load_completed_at
# MAGIC FROM bv_commercial.analytics.vw_load_control
# MAGIC WHERE load_id = (
# MAGIC   SELECT MAX(load_id) FROM bv_commercial.analytics.vw_load_control
# MAGIC   WHERE batch_name = 'BATCH_MAY16_INCREMENTAL'
# MAGIC );

# COMMAND ----------

# DBTITLE 1,Step 3 — Display per-batch row counts
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 3: Show row counts per batch in the fact table
# MAGIC -- ============================================================
# MAGIC -- Expected: 100 rows for BATCH_MAY01_INITIAL + 100 for BATCH_MAY16_INCREMENTAL = 200 total
# MAGIC -- This confirms no duplicates were created by the incremental load.
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT _load_batch,
# MAGIC        COUNT(*) AS row_count
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC GROUP BY _load_batch
# MAGIC ORDER BY _load_batch;