# Databricks notebook source
# DBTITLE 1,Static Dimensions Overview
# MAGIC %md
# MAGIC # 04 — Gold Layer: Static Dimensions
# MAGIC
# MAGIC Builds the 4 non-SCD2 dimensions in `bv_commercial.gold`:
# MAGIC
# MAGIC * **dim_date** — smart key `Date_Key` = YYYYMMDD. `Is_Holiday` defaults to 'N' (source does not provide holiday data).
# MAGIC * **dim_hcp** — surrogate key by ROW_NUMBER ordered by NPI_Number
# MAGIC * **dim_hco** — surrogate key by ROW_NUMBER ordered by Facility_ID
# MAGIC * **dim_product** — surrogate key by ROW_NUMBER ordered by NDC_Code
# MAGIC
# MAGIC All keys are generated dynamically (no hardcoded offsets). Uses `CREATE OR REPLACE TABLE` for idempotent re-runs.
# MAGIC
# MAGIC Run order: 01 → 02 → 03 → **04** → 05 → 06 → 07 → 08 → 09

# COMMAND ----------

# DBTITLE 1,Build Static Dimensions
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- DIM_DATE: smart key = YYYYMMDD
# MAGIC -- Is_Holiday = 'N' for all rows because source does not provide holiday indicator.
# MAGIC -- This is documented, not invented.
# MAGIC -- ============================================================
# MAGIC CREATE OR REPLACE TABLE bv_commercial.gold.dim_date AS
# MAGIC SELECT
# MAGIC   CAST(date_format(calendar_date, 'yyyyMMdd') AS INT) AS Date_Key,
# MAGIC   calendar_date AS Calendar_Date,
# MAGIC   day_of_week AS Day_Of_Week, day_name AS Day_Name,
# MAGIC   month_number AS Month_Number, month_name AS Month_Name,
# MAGIC   quarter AS Quarter, year AS Year,
# MAGIC   is_weekend AS Is_Weekend,
# MAGIC   'N' AS Is_Holiday
# MAGIC FROM bv_commercial.silver.silver_calendar;
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- DIM_HCP: surrogate key by ROW_NUMBER ordered by NPI
# MAGIC -- ============================================================
# MAGIC CREATE OR REPLACE TABLE bv_commercial.gold.dim_hcp AS
# MAGIC SELECT
# MAGIC   CAST(ROW_NUMBER() OVER (ORDER BY npi_number) AS INT) AS HCP_Key,
# MAGIC   npi_number AS NPI_Number,
# MAGIC   first_name AS First_Name, last_name AS Last_Name,
# MAGIC   specialty AS Specialty, state_license_number AS State_License_Number
# MAGIC FROM bv_commercial.silver.silver_hcp;
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- DIM_HCO: surrogate key by ROW_NUMBER ordered by Facility_ID
# MAGIC -- ============================================================
# MAGIC CREATE OR REPLACE TABLE bv_commercial.gold.dim_hco AS
# MAGIC SELECT
# MAGIC   CAST(ROW_NUMBER() OVER (ORDER BY facility_id) AS INT) AS HCO_Key,
# MAGIC   facility_id AS Facility_ID, facility_name AS Facility_Name, facility_type AS Facility_Type,
# MAGIC   city AS City, state AS State, zip_code AS Zip_Code
# MAGIC FROM bv_commercial.silver.silver_hco;
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- DIM_PRODUCT: surrogate key by ROW_NUMBER ordered by NDC
# MAGIC -- ============================================================
# MAGIC CREATE OR REPLACE TABLE bv_commercial.gold.dim_product AS
# MAGIC SELECT
# MAGIC   CAST(ROW_NUMBER() OVER (ORDER BY ndc_code) AS INT) AS Product_Key,
# MAGIC   ndc_code AS NDC_Code, brand_name AS Brand_Name, dosage_form AS Dosage_Form,
# MAGIC   strength AS Strength, therapeutic_class AS Therapeutic_Class,
# MAGIC   CAST(wac_price AS DECIMAL(10,2)) AS WAC_Price
# MAGIC FROM bv_commercial.silver.silver_product;
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- VERIFY: row counts
# MAGIC -- ============================================================
# MAGIC SELECT 'dim_date' AS dim, COUNT(*) AS rows FROM bv_commercial.gold.dim_date
# MAGIC UNION ALL SELECT 'dim_hcp', COUNT(*) FROM bv_commercial.gold.dim_hcp
# MAGIC UNION ALL SELECT 'dim_hco', COUNT(*) FROM bv_commercial.gold.dim_hco
# MAGIC UNION ALL SELECT 'dim_product', COUNT(*) FROM bv_commercial.gold.dim_product;