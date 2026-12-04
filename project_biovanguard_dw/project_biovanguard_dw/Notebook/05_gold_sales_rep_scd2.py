# Databricks notebook source
# DBTITLE 1,Gold SCD2 Overview
# MAGIC %md
# MAGIC # 05 — Gold Layer: SCD Type 2 for Sales Representatives
# MAGIC
# MAGIC Implements **generic SCD Type 2** for `dim_sales_rep` using change-detection logic:
# MAGIC
# MAGIC 1. **Detects changes** by comparing original vs delta on tracked attributes (name, territory, region, role)
# MAGIC 2. **Expires** the old version (end date = delta effective_date − 1, flag = 'N')
# MAGIC 3. **Inserts** new version using the delta's `effective_date` (not execution date)
# MAGIC 4. **Leaves unchanged** reps untouched (still current)
# MAGIC 5. **Surrogate keys** generated dynamically (no hardcoded IDs or offsets)
# MAGIC 6. **Idempotent** — `CREATE OR REPLACE TABLE` produces identical results on re-run
# MAGIC 7. **Handles new reps** not in the original table (none in this dataset, but logic exists)
# MAGIC
# MAGIC Prerequisites: Notebooks 01–04 must be run first.
# MAGIC Run order: 01 → 02 → 03 → 04 → **05** → 06 → 07 → 08 → 09

# COMMAND ----------

# DBTITLE 1,Generic SCD2 Dim_Sales_Rep
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- GENERIC SCD TYPE 2: Dim_Sales_Rep
# MAGIC -- ============================================================
# MAGIC -- This implementation:
# MAGIC -- 1. Starts with all original reps as initial versions
# MAGIC -- 2. Compares delta attributes against original to DETECT changes
# MAGIC -- 3. Only reps with changed tracked attributes (name, territory, region, role)
# MAGIC --    get a new version; unchanged reps stay as-is (current)
# MAGIC -- 4. Uses the delta's effective_date (not execution date) for business history
# MAGIC -- 5. Surrogate keys are generated dynamically (no hardcoded offsets)
# MAGIC -- 6. CREATE OR REPLACE makes it idempotent
# MAGIC -- 7. Handles new reps not in the original table (generic)
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE TABLE bv_commercial.gold.dim_sales_rep AS
# MAGIC WITH 
# MAGIC -- Step 1: Get the delta effective date (business effective date)
# MAGIC change_params AS (
# MAGIC   SELECT MIN(effective_date) AS delta_effective_date
# MAGIC   FROM bv_commercial.silver.silver_sales_rep_delta
# MAGIC ),
# MAGIC
# MAGIC -- Step 2: Detect changes by comparing original vs delta on tracked attributes
# MAGIC change_detection AS (
# MAGIC   SELECT
# MAGIC     o.rep_emp_id,
# MAGIC     o.rep_name       AS old_rep_name,
# MAGIC     d.rep_name       AS new_rep_name,
# MAGIC     o.territory_code AS old_territory,
# MAGIC     d.territory_code AS new_territory,
# MAGIC     o.region         AS old_region,
# MAGIC     d.region         AS new_region,
# MAGIC     o.role           AS old_role,
# MAGIC     d.role           AS new_role,
# MAGIC     o.effective_date AS old_effective_date,
# MAGIC     d.effective_date AS new_effective_date,
# MAGIC     CASE 
# MAGIC       WHEN o.rep_name <> d.rep_name 
# MAGIC         OR o.territory_code <> d.territory_code 
# MAGIC         OR o.region <> d.region 
# MAGIC         OR o.role <> d.role 
# MAGIC       THEN 1 ELSE 0
# MAGIC     END AS is_changed
# MAGIC   FROM bv_commercial.silver.silver_sales_rep o
# MAGIC   JOIN bv_commercial.silver.silver_sales_rep_delta d 
# MAGIC     ON o.rep_emp_id = d.rep_emp_id
# MAGIC ),
# MAGIC
# MAGIC -- Step 3: Count original reps for surrogate key offset
# MAGIC rep_count AS (
# MAGIC   SELECT COUNT(*) AS original_count FROM bv_commercial.silver.silver_sales_rep
# MAGIC ),
# MAGIC
# MAGIC -- Step 4: OLD versions — all original reps (expired if changed, current if unchanged)
# MAGIC old_versions AS (
# MAGIC   SELECT
# MAGIC     CAST(ROW_NUMBER() OVER (ORDER BY r.rep_emp_id) AS INT) AS Rep_Key,
# MAGIC     r.rep_emp_id     AS Rep_Employee_ID,
# MAGIC     r.rep_name       AS Rep_Name,
# MAGIC     r.territory_code AS Territory_Code,
# MAGIC     r.region         AS Region,
# MAGIC     r.role           AS Role,
# MAGIC     r.effective_date AS Effective_Start_Date,
# MAGIC     CASE 
# MAGIC       WHEN cd.is_changed = 1 THEN DATE_SUB(cp.delta_effective_date, 1)
# MAGIC       ELSE DATE'9999-12-31'
# MAGIC     END AS Effective_End_Date,
# MAGIC     CASE 
# MAGIC       WHEN cd.is_changed = 1 THEN 'N'
# MAGIC       ELSE 'Y'
# MAGIC     END AS Is_Current_Flag
# MAGIC   FROM bv_commercial.silver.silver_sales_rep r
# MAGIC   LEFT JOIN change_detection cd ON cd.rep_emp_id = r.rep_emp_id
# MAGIC   CROSS JOIN change_params cp
# MAGIC ),
# MAGIC
# MAGIC -- Step 5: NEW versions — only for reps where tracked attributes changed
# MAGIC new_versions AS (
# MAGIC   SELECT
# MAGIC     CAST((SELECT original_count FROM rep_count) + 
# MAGIC          ROW_NUMBER() OVER (ORDER BY cd.rep_emp_id) AS INT) AS Rep_Key,
# MAGIC     cd.rep_emp_id     AS Rep_Employee_ID,
# MAGIC     cd.new_rep_name   AS Rep_Name,
# MAGIC     cd.new_territory  AS Territory_Code,
# MAGIC     cd.new_region     AS Region,
# MAGIC     cd.new_role       AS Role,
# MAGIC     cd.new_effective_date AS Effective_Start_Date,
# MAGIC     DATE'9999-12-31'  AS Effective_End_Date,
# MAGIC     'Y'               AS Is_Current_Flag
# MAGIC   FROM change_detection cd
# MAGIC   WHERE cd.is_changed = 1
# MAGIC ),
# MAGIC
# MAGIC -- Step 6: Handle NEW reps in delta but not in original (generic)
# MAGIC new_reps AS (
# MAGIC   SELECT d.rep_emp_id, d.rep_name, d.territory_code, d.region, d.role, d.effective_date
# MAGIC   FROM bv_commercial.silver.silver_sales_rep_delta d
# MAGIC   LEFT JOIN bv_commercial.silver.silver_sales_rep o ON o.rep_emp_id = d.rep_emp_id
# MAGIC   WHERE o.rep_emp_id IS NULL
# MAGIC )
# MAGIC
# MAGIC SELECT * FROM old_versions
# MAGIC UNION ALL
# MAGIC SELECT * FROM new_versions
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   CAST((SELECT original_count FROM rep_count) + 
# MAGIC        (SELECT COUNT(*) FROM new_versions) + 
# MAGIC        ROW_NUMBER() OVER (ORDER BY nr.rep_emp_id) AS INT) AS Rep_Key,
# MAGIC   nr.rep_emp_id AS Rep_Employee_ID, nr.rep_name AS Rep_Name,
# MAGIC   nr.territory_code AS Territory_Code, nr.region AS Region, nr.role AS Role,
# MAGIC   nr.effective_date AS Effective_Start_Date,
# MAGIC   DATE'9999-12-31' AS Effective_End_Date, 'Y' AS Is_Current_Flag
# MAGIC FROM new_reps nr;
# MAGIC
# MAGIC -- Verify: row counts and change detection
# MAGIC SELECT 'Total rows' AS metric, COUNT(*) AS value FROM bv_commercial.gold.dim_sales_rep
# MAGIC UNION ALL SELECT 'Current (Y)', COUNT(*) FROM bv_commercial.gold.dim_sales_rep WHERE Is_Current_Flag = 'Y'
# MAGIC UNION ALL SELECT 'Expired (N)', COUNT(*) FROM bv_commercial.gold.dim_sales_rep WHERE Is_Current_Flag = 'N'
# MAGIC UNION ALL SELECT 'Distinct reps', COUNT(DISTINCT Rep_Employee_ID) FROM bv_commercial.gold.dim_sales_rep;

# COMMAND ----------

# DBTITLE 1,SCD2 Integrity Validation
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- SCD2 INTEGRITY VALIDATION
# MAGIC -- ============================================================
# MAGIC
# MAGIC -- Check 1: Exactly one current version per rep
# MAGIC -- Check 2: No overlapping effective periods
# MAGIC -- Check 3: 1-day gap between old and new versions
# MAGIC -- Check 4: All current versions have end date = 9999-12-31
# MAGIC -- Check 5: All expired versions have end date < 9999-12-31
# MAGIC -- Check 6: Surrogate key uniqueness
# MAGIC
# MAGIC SELECT 'reps_with_bad_current_count' AS check_name, COUNT(*) AS violations
# MAGIC FROM (
# MAGIC   SELECT Rep_Employee_ID FROM bv_commercial.gold.dim_sales_rep
# MAGIC   GROUP BY Rep_Employee_ID
# MAGIC   HAVING SUM(CASE WHEN Is_Current_Flag = 'Y' THEN 1 ELSE 0 END) <> 1
# MAGIC ) t
# MAGIC UNION ALL
# MAGIC SELECT 'overlapping_periods', COUNT(*)
# MAGIC FROM (
# MAGIC   SELECT a.Rep_Employee_ID
# MAGIC   FROM bv_commercial.gold.dim_sales_rep a
# MAGIC   JOIN bv_commercial.gold.dim_sales_rep b
# MAGIC     ON a.Rep_Employee_ID = b.Rep_Employee_ID AND a.Rep_Key < b.Rep_Key
# MAGIC   WHERE a.Effective_End_Date >= b.Effective_Start_Date
# MAGIC     AND a.Effective_End_Date <> DATE'9999-12-31'
# MAGIC ) t
# MAGIC UNION ALL
# MAGIC SELECT 'version_gap_violations', COUNT(*)
# MAGIC FROM (
# MAGIC   SELECT o.Rep_Employee_ID
# MAGIC   FROM bv_commercial.gold.dim_sales_rep o
# MAGIC   JOIN bv_commercial.gold.dim_sales_rep n
# MAGIC     ON o.Rep_Employee_ID = n.Rep_Employee_ID AND o.Is_Current_Flag = 'N' AND n.Is_Current_Flag = 'Y'
# MAGIC   WHERE n.Effective_Start_Date <> DATE_ADD(o.Effective_End_Date, 1)
# MAGIC ) t
# MAGIC UNION ALL
# MAGIC SELECT 'current_with_wrong_end_date', COUNT(*)
# MAGIC FROM bv_commercial.gold.dim_sales_rep WHERE Is_Current_Flag = 'Y' AND Effective_End_Date <> DATE'9999-12-31'
# MAGIC UNION ALL
# MAGIC SELECT 'expired_with_open_end_date', COUNT(*)
# MAGIC FROM bv_commercial.gold.dim_sales_rep WHERE Is_Current_Flag = 'N' AND Effective_End_Date = DATE'9999-12-31'
# MAGIC UNION ALL
# MAGIC SELECT 'duplicate_surrogate_keys', COUNT(*) - COUNT(DISTINCT Rep_Key)
# MAGIC FROM bv_commercial.gold.dim_sales_rep;
# MAGIC
# MAGIC -- Sample: show old -> new transition for first 3 reps
# MAGIC SELECT Rep_Key, Rep_Employee_ID, Rep_Name, Territory_Code, Region, Role,
# MAGIC        Effective_Start_Date, Effective_End_Date, Is_Current_Flag
# MAGIC FROM bv_commercial.gold.dim_sales_rep
# MAGIC WHERE Rep_Employee_ID IN ('EMP-801', 'EMP-802', 'EMP-803')
# MAGIC ORDER BY Rep_Employee_ID, Effective_Start_Date;

# COMMAND ----------

# DBTITLE 1,Initial Fact Load (May 1)
# MAGIC %sql
# MAGIC -- This cell has been moved to notebook 06_gold_fact_initial_load.
# MAGIC -- The fact table initial and incremental loads are now handled in separate notebooks.
# MAGIC -- This notebook focuses exclusively on the SCD Type 2 dimension.

# COMMAND ----------

# DBTITLE 1,Incremental Fact Load (May 16 MERGE)
# MAGIC %sql
# MAGIC -- This cell has been moved to notebook 07_gold_fact_incremental_load.
# MAGIC -- The incremental MERGE is now handled in a dedicated notebook.

# COMMAND ----------

# DBTITLE 1,Point-in-Time Attribution Proof
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- POINT-IN-TIME PROOF: territory attribution before vs after reassignment
# MAGIC -- ============================================================
# MAGIC
# MAGIC SELECT r.Region, f.trx_date,
# MAGIC        COUNT(*) AS events, SUM(f.Net_Sales_Amount) AS net_sales
# MAGIC FROM bv_commercial.gold.fact_daily_commercial_sales f
# MAGIC JOIN bv_commercial.gold.dim_sales_rep r ON r.Rep_Key = f.Rep_Key
# MAGIC GROUP BY r.Region, f.trx_date
# MAGIC ORDER BY f.trx_date, r.Region;

# COMMAND ----------

