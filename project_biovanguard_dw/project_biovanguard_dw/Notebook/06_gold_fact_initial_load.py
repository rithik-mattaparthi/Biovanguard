# Databricks notebook source
# DBTITLE 1,Title and Description
# MAGIC %md
# MAGIC # 06 — Gold Fact Initial Load (BATCH_MAY01_INITIAL)
# MAGIC
# MAGIC This notebook loads the initial batch of prescription data into `bv_commercial.gold.fact_daily_commercial_sales` using the control-table-driven stored procedure `load_fact_batch`.
# MAGIC
# MAGIC ## What this notebook does
# MAGIC - Step 1: Calls the stored procedure to load BATCH_MAY01_INITIAL from `silver_prescriptions_may01`
# MAGIC - Step 2: Displays the latest control-table status for this batch
# MAGIC - Step 3: Displays per-batch row counts in the fact table
# MAGIC
# MAGIC ## Expected behavior
# MAGIC Since both batches already have a SUCCESSFUL load history with the same source fingerprint, the procedure will return `SKIPPED_ALREADY_LOADED` — the fact table will not be modified.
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
# MAGIC -- STEP 1: Load BATCH_MAY01_INITIAL via control-table-driven procedure
# MAGIC -- ============================================================
# MAGIC -- The procedure load_fact_batch() does the following:
# MAGIC --   1. Checks the batch registry (fact_batch_source_v) for the batch_id
# MAGIC --   2. Computes an MD5 source fingerprint
# MAGIC --   3. If a prior SUCCESS exists with the same fingerprint -> SKIPPED_ALREADY_LOADED
# MAGIC --   4. If no prior SUCCESS or fingerprint differs -> claims IN_PROGRESS, stages, MERGEs, finalizes
# MAGIC --   5. All writes are idempotent — safe to rerun
# MAGIC --
# MAGIC -- Parameters:
# MAGIC --   p_batch_id = 'BATCH_MAY01_INITIAL'
# MAGIC --   p_force   = false  (respect idempotency skip)
# MAGIC -- ============================================================
# MAGIC
# MAGIC CALL bv_commercial.analytics.load_fact_batch('BATCH_MAY01_INITIAL', false);

# COMMAND ----------

# DBTITLE 1,Step 1b — Set watermark_date
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 1b: Set watermark_date on the latest control row
# MAGIC -- ============================================================
# MAGIC -- The stored procedure does not set watermark_date (added post-creation).
# MAGIC -- This UPDATE is idempotent — only sets watermark_date if it is NULL.
# MAGIC -- Watermark = 2026-05-01 (the trx_date of the MAY01 source data).
# MAGIC -- ============================================================
# MAGIC
# MAGIC UPDATE bv_commercial.analytics.fact_load_control
# MAGIC SET watermark_date = DATE '2026-05-01'
# MAGIC WHERE batch_id = 'BATCH_MAY01_INITIAL'
# MAGIC   AND watermark_date IS NULL;

# COMMAND ----------

# DBTITLE 1,Step 2 — Display latest control-table status
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 2: Show the latest control-table entry for BATCH_MAY01_INITIAL
# MAGIC -- ============================================================
# MAGIC -- vw_load_control exposes the 8 standard control columns.
# MAGIC -- This shows the latest control row for this batch.
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT load_id, table_name, batch_name, watermark_date, rows_processed, status, load_started_at, load_completed_at
# MAGIC FROM bv_commercial.analytics.vw_load_control
# MAGIC WHERE load_id = (
# MAGIC   SELECT MAX(load_id) FROM bv_commercial.analytics.vw_load_control
# MAGIC   WHERE batch_name = 'BATCH_MAY01_INITIAL'
# MAGIC );

# COMMAND ----------

# DBTITLE 1,Step 3 — Display per-batch row counts
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- STEP 3: Show row counts per batch in the fact table
# MAGIC -- ============================================================
# MAGIC -- Expected: 100 rows for BATCH_MAY01_INITIAL + 100 for BATCH_MAY16_INCREMENTAL = 200 total
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT _load_batch,
# MAGIC        COUNT(*) AS row_count
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales
# MAGIC GROUP BY _load_batch
# MAGIC ORDER BY _load_batch;