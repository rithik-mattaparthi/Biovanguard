# Databricks notebook source
# DBTITLE 1,BioVanguard Commercial Analytics - Project Overview
# MAGIC %md
# MAGIC # BioVanguard Therapeutics - Commercial Analytics Data Warehouse
# MAGIC
# MAGIC ## Project Overview
# MAGIC
# MAGIC This notebook documents the complete Life Sciences Commercial Analytics Data Warehouse built entirely within Databricks using a medallion architecture (Bronze → Silver → Gold).
# MAGIC
# MAGIC ## Architecture
# MAGIC
# MAGIC | Layer | Schema | Purpose | Tables |
# MAGIC |---|---|---|---|
# MAGIC | Bronze | `bv_commercial.bronze` | Raw CSV ingestion with metadata | 8 Delta tables |
# MAGIC | Silver | `bv_commercial.silver` | Validation, cleaning, standardization, RI checks | 8 clean tables + 2 audit tables |
# MAGIC | Gold | `bv_commercial.gold` | Dimensional model with SCD Type 2 | 5 dimensions + 1 fact table |
# MAGIC | Analytics | `bv_commercial.analytics` | Business-ready analytics views | 4 views + mapping table |
# MAGIC
# MAGIC ## Key Metrics
# MAGIC
# MAGIC * **8 source files** ingested
# MAGIC * **93 validation checks** - all PASS
# MAGIC * **5 dimensions** + **1 fact table** (200 rows, 1920 TRx)
# MAGIC * **$5.39M** total gross sales | **$4.66M** total net sales
# MAGIC * **SCD Type 2** on Dim_Sales_Rep: 50 rows (25 current, 25 expired)
# MAGIC * **0** null surrogate keys | **0** duplicate business keys | **0** referential integrity violations
# MAGIC
# MAGIC ## Source Files
# MAGIC
# MAGIC 1. `src_calendar.csv` (92 rows) - Calendar dates May-Jun 2026
# MAGIC 2. `src_hcp.csv` (50 rows) - Healthcare Providers
# MAGIC 3. `src_hco.csv` (25 rows) - Healthcare Organizations
# MAGIC 4. `src_product.csv` (25 rows) - Pharmaceutical Products
# MAGIC 5. `src_sales_rep.csv` (25 rows) - Sales Reps (initial)
# MAGIC 6. `src_sales_rep_delta.csv` (25 rows) - Sales Rep territory changes
# MAGIC 7. `src_daily_prescriptions_may01.csv` (100 rows) - Initial prescription batch
# MAGIC 8. `src_daily_prescriptions_may16.csv` (100 rows) - Incremental prescription batch

# COMMAND ----------

# DBTITLE 1,Source-to-Target Mapping
# MAGIC %md
# MAGIC # SOURCE-TO-TARGET MAPPING
# MAGIC
# MAGIC ## Bronze Layer: Source CSV → Bronze Delta Tables
# MAGIC
# MAGIC | Source File | Bronze Table | Rows | Key Columns |
# MAGIC |---|---|---|---|
# MAGIC | src_calendar.csv | bronze_src_calendar | 92 | calendar_date |
# MAGIC | src_hcp.csv | bronze_src_hcp | 50 | npi_number |
# MAGIC | src_hco.csv | bronze_src_hco | 25 | facility_id |
# MAGIC | src_product.csv | bronze_src_product | 25 | ndc_code |
# MAGIC | src_sales_rep.csv | bronze_src_sales_rep | 25 | rep_emp_id |
# MAGIC | src_sales_rep_delta.csv | bronze_src_sales_rep_delta | 25 | rep_emp_id |
# MAGIC | src_daily_prescriptions_may01.csv | bronze_src_daily_prescriptions_may01 | 100 | trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel |
# MAGIC | src_daily_prescriptions_may16.csv | bronze_src_daily_prescriptions_may16 | 100 | trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel |
# MAGIC
# MAGIC ## Silver Layer: Bronze → Silver (Validation & Standardization)
# MAGIC
# MAGIC | Silver Table | Source | Transformations | Validation |
# MAGIC |---|---|---|---|
# MAGIC | silver_calendar | bronze_src_calendar | CAST dates, TRIM strings | Null checks, duplicate check, weekend flag validation |
# MAGIC | silver_hcp | bronze_src_hcp | CAST npi to LONG, TRIM strings | Null checks, dup check, 10-digit NPI validation |
# MAGIC | silver_hco | bronze_src_hco | TRIM strings, CAST zip | Null checks, dup check, 2-char state validation |
# MAGIC | silver_product | bronze_src_product | TRIM strings, CAST WAC to DECIMAL | Null checks, dup check, WAC > 0 validation |
# MAGIC | silver_sales_rep | bronze_src_sales_rep | TRIM strings, CAST date | Null checks, dup check |
# MAGIC | silver_sales_rep_delta | bronze_src_sales_rep_delta | TRIM strings, CAST date | Null checks, dup check, effective_date consistency |
# MAGIC | silver_prescriptions_may01 | bronze_src_daily_prescriptions_may01 | Type casting, TRIM | Null checks, counts >= 0, rebate 0-1, RI checks |
# MAGIC | silver_prescriptions_may16 | bronze_src_daily_prescriptions_may16 | Type casting, TRIM | Null checks, counts >= 0, rebate 0-1, RI checks |
# MAGIC
# MAGIC ## Gold Layer: Silver → Dimensions & Fact
# MAGIC
# MAGIC ### Dim_Date (92 rows)
# MAGIC | Source Column | Target Column | Type | Transformation |
# MAGIC |---|---|---|---|
# MAGIC | calendar_date | Date_Key | INT | YYYYMMDD format |
# MAGIC | calendar_date | Calendar_Date | DATE | Direct |
# MAGIC | day_of_week | Day_Of_Week | INT | Direct |
# MAGIC | day_name | Day_Name | STRING | Trim |
# MAGIC | month_number | Month_Number | INT | Direct |
# MAGIC | month_name | Month_Name | STRING | Trim |
# MAGIC | quarter | Quarter | STRING | Trim |
# MAGIC | year | Year | INT | Direct |
# MAGIC | is_weekend | Is_Weekend | STRING | Trim |
# MAGIC | (derived) | Is_Holiday | STRING | Default 'N' |
# MAGIC
# MAGIC ### Dim_HCP (50 rows) - Business Key: NPI_Number
# MAGIC | Source Column | Target Column | Type | Key |
# MAGIC |---|---|---|---|
# MAGIC | (ROW_NUMBER) | HCP_Key | INT | Surrogate PK |
# MAGIC | npi_number | NPI_Number | LONG | Business Key |
# MAGIC | first_name | First_Name | STRING | |
# MAGIC | last_name | Last_Name | STRING | |
# MAGIC | specialty | Specialty | STRING | |
# MAGIC | state_license_number | State_License_Number | STRING | |
# MAGIC
# MAGIC ### Dim_HCO (25 rows) - Business Key: Facility_ID
# MAGIC | Source Column | Target Column | Type | Key |
# MAGIC |---|---|---|---|
# MAGIC | (ROW_NUMBER) | HCO_Key | INT | Surrogate PK |
# MAGIC | facility_id | Facility_ID | STRING | Business Key |
# MAGIC | facility_name | Facility_Name | STRING | |
# MAGIC | facility_type | Facility_Type | STRING | |
# MAGIC | city | City | STRING | |
# MAGIC | state | State | STRING | |
# MAGIC | zip_code | Zip_Code | INT | |
# MAGIC
# MAGIC ### Dim_Product (25 rows) - Business Key: NDC_Code
# MAGIC | Source Column | Target Column | Type | Key |
# MAGIC |---|---|---|---|
# MAGIC | (ROW_NUMBER) | Product_Key | INT | Surrogate PK |
# MAGIC | ndc_code | NDC_Code | STRING | Business Key |
# MAGIC | brand_name | Brand_Name | STRING | |
# MAGIC | dosage_form | Dosage_Form | STRING | |
# MAGIC | strength | Strength | STRING | |
# MAGIC | therapeutic_class | Therapeutic_Class | STRING | |
# MAGIC | wac_price | WAC_Price | DECIMAL(10,2) | |
# MAGIC
# MAGIC ### Dim_Sales_Rep (50 rows) - Business Key: Rep_Employee_ID (SCD Type 2)
# MAGIC | Source Column | Target Column | Type | Key |
# MAGIC |---|---|---|---|
# MAGIC | (ROW_NUMBER) | Rep_Key | INT | Surrogate PK |
# MAGIC | rep_emp_id | Rep_Employee_ID | STRING | Business Key |
# MAGIC | rep_name | Rep_Name | STRING | |
# MAGIC | territory_code | Territory_Code | STRING | SCD2 tracked |
# MAGIC | region | Region | STRING | SCD2 tracked |
# MAGIC | role | Role | STRING | SCD2 tracked |
# MAGIC | effective_date | Effective_Start_Date | DATE | SCD2 start |
# MAGIC | (delta_eff_date - 1) | Effective_End_Date | DATE | SCD2 end |
# MAGIC | (derived) | Is_Current_Flag | STRING | Y/N flag |
# MAGIC
# MAGIC ### Fact_Daily_Commercial_Sales (200 rows)
# MAGIC | Source Column | Target Column | Type | Transformation |
# MAGIC |---|---|---|---|
# MAGIC | trx_date | Date_Key | INT | Join to Dim_Date |
# MAGIC | npi_number | HCP_Key | INT | Join to Dim_HCP |
# MAGIC | facility_id | HCO_Key | INT | Join to Dim_HCO |
# MAGIC | ndc_code | Product_Key | INT | Join to Dim_Product |
# MAGIC | rep_emp_id | Rep_Key | INT | Join to Dim_Sales_Rep (SCD2 point-in-time) |
# MAGIC | trx_count | TRx_Count | INT | Direct |
# MAGIC | nrx_count | NRx_Count | INT | Direct |
# MAGIC | units_dispensed | Units_Dispensed | INT | Direct |
# MAGIC | units * WAC_Price | Gross_Sales_Amount | DECIMAL(18,2) | Calculated |
# MAGIC | Gross * Rebate_Pct | Rebate_Amount | DECIMAL(18,2) | Calculated |
# MAGIC | Gross - Rebate | Net_Sales_Amount | DECIMAL(18,2) | Calculated |
# MAGIC | rebate_pct | Rebate_Pct | DECIMAL(5,4) | Direct |

# COMMAND ----------

# DBTITLE 1,Logical Data Model
# MAGIC %md
# MAGIC # LOGICAL DATA MODEL
# MAGIC
# MAGIC ## Star Schema: 5 Dimensions + 1 Fact Table
# MAGIC
# MAGIC ```
# MAGIC                     Dim_Date (92 rows)
# MAGIC                     |
# MAGIC                     | Date_Key (PK)
# MAGIC                     |
# MAGIC Dim_HCP (50 rows)   |        Dim_HCO (25 rows)
# MAGIC   |                 |          |
# MAGIC   | HCP_Key (PK)    |          | HCO_Key (PK)
# MAGIC   |                 |          |
# MAGIC   +-------+---------+----------+----------+
# MAGIC   |       |         |          |          |
# MAGIC   |       |   Fact_Daily_Commercial_Sales (200 rows)
# MAGIC   |       |         |          |          |
# MAGIC   |       |         |          |          |
# MAGIC   |       |         |          |     Dim_Product (25 rows)
# MAGIC   |       |         |          |       |
# MAGIC   |       |         |          |       | Product_Key (PK)
# MAGIC   |       |         |          |       |
# MAGIC   |       |         |          |       |
# MAGIC   +-------+---------+----------+-------+
# MAGIC                             |
# MAGIC                       Dim_Sales_Rep (50 rows, SCD2)
# MAGIC                             |
# MAGIC                             | Rep_Key (PK)
# MAGIC ```
# MAGIC
# MAGIC ## Relationships (Cardinality)
# MAGIC
# MAGIC | From | To | Join Key | Cardinality | Type |
# MAGIC |---|---|---|---|---|
# MAGIC | Fact.Date_Key | Dim_Date.Date_Key | Date_Key | Many-to-One | Inner |
# MAGIC | Fact.HCP_Key | Dim_HCP.HCP_Key | HCP_Key | Many-to-One | Inner |
# MAGIC | Fact.HCO_Key | Dim_HCO.HCO_Key | HCO_Key | Many-to-One | Inner |
# MAGIC | Fact.Product_Key | Dim_Product.Product_Key | Product_Key | Many-to-One | Inner |
# MAGIC | Fact.Rep_Key | Dim_Sales_Rep.Rep_Key | Rep_Key | Many-to-One | Inner (SCD2 point-in-time) |
# MAGIC
# MAGIC ## Fact Table Grain
# MAGIC
# MAGIC **Business Key**: (trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel)
# MAGIC
# MAGIC **Grain**: One row per daily prescription event per HCP per HCO per product per sales rep per engagement channel.
# MAGIC
# MAGIC ## SCD Type 2 Design (Dim_Sales_Rep)
# MAGIC
# MAGIC * **Business Key**: Rep_Employee_ID (e.g., EMP-801)
# MAGIC * **Surrogate Key**: Rep_Key (sequential, new key per version)
# MAGIC * **Tracked Attributes**: Territory_Code, Region, Role
# MAGIC * **Effective Dates**: Effective_Start_Date, Effective_End_Date (9999-12-31 for current)
# MAGIC * **Current Flag**: Is_Current_Flag (Y/N)
# MAGIC * **Point-in-time Resolution**: Fact joins where trx_date BETWEEN Effective_Start_Date AND Effective_End_Date
# MAGIC * **Change Scenario**: All 25 reps reassigned effective 2026-05-15 (territory, region, role changes)
# MAGIC * **Result**: 50 total rows (25 expired on 2026-05-14, 25 current from 2026-05-15)

# COMMAND ----------

# DBTITLE 1,Physical Data Model (SQL DDL)
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- PHYSICAL DATA MODEL - SQL DDL
# MAGIC -- ============================================================
# MAGIC -- Catalog: bv_commercial
# MAGIC -- Schemas: bronze, silver, gold, analytics
# MAGIC -- ============================================================
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- BRONZE LAYER (8 tables - raw CSV ingestion)
# MAGIC -- ============================================================
# MAGIC -- All Bronze tables use: CREATE OR REPLACE TABLE for idempotent reruns
# MAGIC -- Include _ingestion_timestamp and _source_file_name metadata columns
# MAGIC
# MAGIC -- CREATE TABLE bv_commercial.bronze.bronze_src_calendar (...)
# MAGIC -- CREATE TABLE bv_commercial.bronze.bronze_src_hcp (...)
# MAGIC -- CREATE TABLE bv_commercial.bronze.bronze_src_hco (...)
# MAGIC -- CREATE TABLE bv_commercial.bronze.bronze_src_product (...)
# MAGIC -- CREATE TABLE bv_commercial.bronze.bronze_src_sales_rep (...)
# MAGIC -- CREATE TABLE bv_commercial.bronze.bronze_src_sales_rep_delta (...)
# MAGIC -- CREATE TABLE bv_commercial.bronze.bronze_src_daily_prescriptions_may01 (...)
# MAGIC -- CREATE TABLE bv_commercial.bronze.bronze_src_daily_prescriptions_may16 (...)
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- SILVER LAYER (8 clean tables + 2 audit tables)
# MAGIC -- ============================================================
# MAGIC
# MAGIC -- Validation audit trail
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.silver.validation_results (
# MAGIC     validation_id STRING NOT NULL,
# MAGIC     validation_type STRING NOT NULL,
# MAGIC     table_name STRING NOT NULL,
# MAGIC     check_description STRING,
# MAGIC     expected_value STRING,
# MAGIC     actual_value STRING,
# MAGIC     status STRING NOT NULL,  -- PASS, WARN, FAIL
# MAGIC     failed_records LONG DEFAULT 0,
# MAGIC     validation_timestamp TIMESTAMP
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC -- Rejected records audit trail
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.silver.rejected_records (
# MAGIC     rejection_id STRING NOT NULL,
# MAGIC     source_table STRING NOT NULL,
# MAGIC     rejection_reason STRING,
# MAGIC     rejected_data STRING,  -- JSON representation of rejected row
# MAGIC     rejection_timestamp TIMESTAMP
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- GOLD LAYER - DIMENSIONS
# MAGIC -- ============================================================
# MAGIC
# MAGIC -- Dim_Date: 92 rows
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.gold.Dim_Date (
# MAGIC     Date_Key INT NOT NULL,         -- Surrogate PK (YYYYMMDD format)
# MAGIC     Calendar_Date DATE NOT NULL,   -- Business key
# MAGIC     Day_Of_Week INT,
# MAGIC     Day_Name STRING,
# MAGIC     Month_Number INT,
# MAGIC     Month_Name STRING,
# MAGIC     Quarter STRING,
# MAGIC     Year INT,
# MAGIC     Is_Weekend STRING,             -- Y/N
# MAGIC     Is_Holiday STRING DEFAULT 'N'  -- Y/N (not in source, defaulted)
# MAGIC ) USING DELTA;
# MAGIC -- Note: Date_Key is derived from calendar_date, not auto-incremented.
# MAGIC -- Enforced: uniqueness via source data (one row per calendar_date).
# MAGIC
# MAGIC -- Dim_HCP: 50 rows
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.gold.Dim_HCP (
# MAGIC     HCP_Key INT NOT NULL,           -- Surrogate PK (ROW_NUMBER)
# MAGIC     NPI_Number LONG NOT NULL,       -- Business key (10-digit)
# MAGIC     First_Name STRING,
# MAGIC     Last_Name STRING,
# MAGIC     Specialty STRING,
# MAGIC     State_License_Number STRING
# MAGIC ) USING DELTA;
# MAGIC -- Note: HCP_Key assigned via ROW_NUMBER() OVER (ORDER BY NPI_Number).
# MAGIC -- Enforced: NPI uniqueness validated in Silver layer.
# MAGIC
# MAGIC -- Dim_HCO: 25 rows
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.gold.Dim_HCO (
# MAGIC     HCO_Key INT NOT NULL,           -- Surrogate PK (ROW_NUMBER)
# MAGIC     Facility_ID STRING NOT NULL,    -- Business key
# MAGIC     Facility_Name STRING,
# MAGIC     Facility_Type STRING,
# MAGIC     City STRING,
# MAGIC     State STRING,
# MAGIC     Zip_Code INT
# MAGIC ) USING DELTA;
# MAGIC -- Note: HCO_Key assigned via ROW_NUMBER() OVER (ORDER BY Facility_ID).
# MAGIC
# MAGIC -- Dim_Product: 25 rows
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.gold.Dim_Product (
# MAGIC     Product_Key INT NOT NULL,       -- Surrogate PK (ROW_NUMBER)
# MAGIC     NDC_Code STRING NOT NULL,      -- Business key
# MAGIC     Brand_Name STRING,
# MAGIC     Dosage_Form STRING,
# MAGIC     Strength STRING,
# MAGIC     Therapeutic_Class STRING,
# MAGIC     WAC_Price DECIMAL(10,2)
# MAGIC ) USING DELTA;
# MAGIC -- Note: Product_Key assigned via ROW_NUMBER() OVER (ORDER BY NDC_Code).
# MAGIC
# MAGIC -- Dim_Sales_Rep: 50 rows (SCD Type 2)
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.gold.Dim_Sales_Rep (
# MAGIC     Rep_Key INT NOT NULL,              -- Surrogate PK (new key per version)
# MAGIC     Rep_Employee_ID STRING NOT NULL,  -- Business key (EMP-xxx)
# MAGIC     Rep_Name STRING,
# MAGIC     Territory_Code STRING,            -- SCD2 tracked attribute
# MAGIC     Region STRING,                    -- SCD2 tracked attribute
# MAGIC     Role STRING,                      -- SCD2 tracked attribute
# MAGIC     Effective_Start_Date DATE NOT NULL,
# MAGIC     Effective_End_Date DATE NOT NULL DEFAULT '9999-12-31',
# MAGIC     Is_Current_Flag STRING NOT NULL DEFAULT 'Y'  -- Y/N
# MAGIC ) USING DELTA;
# MAGIC -- Note: SCD2 constraints enforced via validation:
# MAGIC --   1. One current record per Rep_Employee_ID
# MAGIC --   2. No overlapping Effective_Start_Date/Effective_End_Date intervals
# MAGIC --   3. Expired records: Effective_End_Date = new_start - 1 day
# MAGIC --   4. New records: Effective_End_Date = 9999-12-31, Is_Current_Flag = 'Y'
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- GOLD LAYER - FACT TABLE
# MAGIC -- ============================================================
# MAGIC
# MAGIC -- Fact_Daily_Commercial_Sales: 200 rows
# MAGIC CREATE TABLE IF NOT EXISTS bv_commercial.gold.Fact_Daily_Commercial_Sales (
# MAGIC     -- Surrogate keys (FK to dimensions)
# MAGIC     Date_Key INT,                     -- FK -> Dim_Date.Date_Key
# MAGIC     HCP_Key INT,                      -- FK -> Dim_HCP.HCP_Key
# MAGIC     HCO_Key INT,                      -- FK -> Dim_HCO.HCO_Key
# MAGIC     Product_Key INT,                  -- FK -> Dim_Product.Product_Key
# MAGIC     Rep_Key INT,                      -- FK -> Dim_Sales_Rep.Rep_Key (SCD2 point-in-time)
# MAGIC     
# MAGIC     -- Business key columns (for MERGE deduplication)
# MAGIC     trx_date DATE,
# MAGIC     npi_number LONG,
# MAGIC     facility_id STRING,
# MAGIC     ndc_code STRING,
# MAGIC     rep_emp_id STRING,
# MAGIC     channel STRING,
# MAGIC     
# MAGIC     -- Measures
# MAGIC     TRx_Count INT,                    -- Total prescriptions
# MAGIC     NRx_Count INT,                    -- New prescriptions
# MAGIC     Units_Dispensed INT,              -- Units dispensed
# MAGIC     Gross_Sales_Amount DECIMAL(18,2), -- Units_Dispensed * WAC_Price
# MAGIC     Rebate_Amount DECIMAL(18,2),      -- Gross_Sales_Amount * Rebate_Pct
# MAGIC     Net_Sales_Amount DECIMAL(18,2),   -- Gross_Sales_Amount - Rebate_Amount
# MAGIC     Rebate_Pct DECIMAL(5,4),
# MAGIC     
# MAGIC     -- Metadata
# MAGIC     _load_timestamp TIMESTAMP,
# MAGIC     _load_batch STRING
# MAGIC ) USING DELTA;
# MAGIC -- Note: Databricks Delta Lake does not enforce primary/foreign key constraints.
# MAGIC -- These are informational and enforced via:
# MAGIC --   1. Silver layer referential integrity checks
# MAGIC --   2. Gold layer FK validation (all surrogate keys verified non-null)
# MAGIC --   3. MERGE on business key prevents duplicate fact records
# MAGIC -- Fact grain: (trx_date, npi_number, facility_id, ndc_code, rep_emp_id, channel) - verified unique
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- ANALYTICS LAYER - VIEWS
# MAGIC -- ============================================================
# MAGIC -- vw_territory_revenue: Revenue by rep, territory, region (SCD2 aware)
# MAGIC -- vw_prescription_demand: Daily Rx trends by HCP, HCO, channel
# MAGIC -- vw_product_performance: Revenue by product, brand, therapeutic class
# MAGIC -- vw_engagement_channel: Channel performance with avg net revenue per interaction

# COMMAND ----------

# DBTITLE 1,Validation and Pipeline Testing Report
# MAGIC %md
# MAGIC # VALIDATION AND PIPELINE TESTING REPORT
# MAGIC
# MAGIC ## Summary
# MAGIC
# MAGIC | Metric | Value |
# MAGIC |---|---|
# MAGIC | Total Validation Checks | 93 |
# MAGIC | Passed | 93 |
# MAGIC | Warnings | 0 |
# MAGIC | Failed | 0 |
# MAGIC | Rejected Records | 0 |
# MAGIC | Overall Status | **ALL PASS** |
# MAGIC
# MAGIC ## Validation Check Details
# MAGIC
# MAGIC ### 1. Count Checks (8 checks - Bronze vs Silver reconciliation)
# MAGIC | Check ID | Table | Expected | Actual | Status |
# MAGIC |---|---|---|---|---|
# MAGIC | CAL-04 | silver_calendar | 92 | 92 | PASS |
# MAGIC | HCP-04 | silver_hcp | 50 | 50 | PASS |
# MAGIC | HCO-04 | silver_hco | 25 | 25 | PASS |
# MAGIC | PROD-04 | silver_product | 25 | 25 | PASS |
# MAGIC | REP-03 | silver_sales_rep | 25 | 25 | PASS |
# MAGIC | DLT-04 | silver_sales_rep_delta | 25 | 25 | PASS |
# MAGIC | RX1-05 | silver_prescriptions_may01 | 100 | 100 | PASS |
# MAGIC | RX2-05 | silver_prescriptions_may16 | 100 | 100 | PASS |
# MAGIC
# MAGIC ### 2. Group-By Count Checks (3 checks)
# MAGIC | Check ID | Table | Group Column | Status |
# MAGIC |---|---|---|---|
# MAGIC | CAL-05 | silver_calendar | month_number | PASS |
# MAGIC | RX1-06 | silver_prescriptions_may01 | channel | PASS |
# MAGIC | RX2-06 | silver_prescriptions_may16 | channel | PASS |
# MAGIC
# MAGIC ### 3. Null/Blank Checks (57 checks)
# MAGIC All 57 column-level null/blank checks passed across 8 tables. Zero nulls or blanks found in any column.
# MAGIC
# MAGIC ### 4. Duplicate Detection Checks (6 checks)
# MAGIC | Check ID | Table | Key Columns | Duplicates | Status |
# MAGIC |---|---|---|---|---|
# MAGIC | CAL-02 | silver_calendar | calendar_date | 0 | PASS |
# MAGIC | HCP-02 | silver_hcp | npi_number | 0 | PASS |
# MAGIC | HCO-02 | silver_hco | facility_id | 0 | PASS |
# MAGIC | PROD-02 | silver_product | ndc_code | 0 | PASS |
# MAGIC | REP-02 | silver_sales_rep | rep_emp_id | 0 | PASS |
# MAGIC | DLT-02 | silver_sales_rep_delta | rep_emp_id | 0 | PASS |
# MAGIC
# MAGIC ### 5. Business Rule Validations (11 checks)
# MAGIC | Check ID | Table | Rule | Result | Status |
# MAGIC |---|---|---|---|---|
# MAGIC | CAL-03 | silver_calendar | is_weekend matches day_of_week | 0 mismatches | PASS |
# MAGIC | HCP-03 | silver_hcp | NPI must be 10 digits | 0 violations | PASS |
# MAGIC | HCO-03 | silver_hco | State must be 2 chars | 0 violations | PASS |
# MAGIC | PROD-03 | silver_product | WAC price must be > 0 | 0 violations | PASS |
# MAGIC | DLT-03 | silver_sales_rep_delta | All delta same effective_date | 1 unique date | PASS |
# MAGIC | RX1-02 | silver_prescriptions_may01 | TRx count >= 0 | 0 violations | PASS |
# MAGIC | RX1-03 | silver_prescriptions_may01 | Units dispensed >= 0 | 0 violations | PASS |
# MAGIC | RX1-04 | silver_prescriptions_may01 | Rebate pct 0-1 range | 0 violations | PASS |
# MAGIC | RX2-02 | silver_prescriptions_may16 | TRx count >= 0 | 0 violations | PASS |
# MAGIC | RX2-03 | silver_prescriptions_may16 | Units dispensed >= 0 | 0 violations | PASS |
# MAGIC | RX2-04 | silver_prescriptions_may16 | Rebate pct 0-1 range | 0 violations | PASS |
# MAGIC
# MAGIC ### 6. Referential Integrity Checks (8 checks)
# MAGIC | Check ID | Fact Table | FK | Dimension | Violations | Status |
# MAGIC |---|---|---|---|---|---|
# MAGIC | RI-MAY01-NPI | prescriptions_may01 | npi_number | silver_hcp | 0 | PASS |
# MAGIC | RI-MAY01-HCO | prescriptions_may01 | facility_id | silver_hco | 0 | PASS |
# MAGIC | RI-MAY01-NDC | prescriptions_may01 | ndc_code | silver_product | 0 | PASS |
# MAGIC | RI-MAY01-REP | prescriptions_may01 | rep_emp_id | silver_sales_rep | 0 | PASS |
# MAGIC | RI-MAY16-NPI | prescriptions_may16 | npi_number | silver_hcp | 0 | PASS |
# MAGIC | RI-MAY16-HCO | prescriptions_may16 | facility_id | silver_hco | 0 | PASS |
# MAGIC | RI-MAY16-NDC | prescriptions_may16 | ndc_code | silver_product | 0 | PASS |
# MAGIC | RI-MAY16-REP | prescriptions_may16 | rep_emp_id | silver_sales_rep | 0 | PASS |
# MAGIC
# MAGIC ### 7. SCD Type 2 Verification Checks
# MAGIC | Check | Description | Expected | Actual | Status |
# MAGIC |---|---|---|---|---|
# MAGIC | Multiple current per employee | Max 1 current per rep | 0 | 0 | PASS |
# MAGIC | Missing current per employee | Every rep has 1 current | 0 | 0 | PASS |
# MAGIC | Overlapping date intervals | No overlaps per rep | 0 | 0 | PASS |
# MAGIC | End date = start - 1 day | 1-day gap between versions | 25/25 | 25/25 | PASS |
# MAGIC
# MAGIC ### 8. Fact Table Validation
# MAGIC | Check | Description | Expected | Actual | Status |
# MAGIC |---|---|---|---|---|
# MAGIC | Idempotency | Re-run MERGE = no new rows | 200 | 200 | PASS |
# MAGIC | Grain uniqueness | No duplicate business keys | 0 | 0 | PASS |
# MAGIC | FK validation | All 5 dimension keys valid | 0 nulls | 0 nulls | PASS |
# MAGIC | Financial calc | Net = Gross - Rebate | 0 errors | 0 errors | PASS |
# MAGIC
# MAGIC ### 9. Incremental Load Reconciliation
# MAGIC | Metric | Count |
# MAGIC |---|---|
# MAGIC | Before count | 100 |
# MAGIC | Incoming (May 16) | 100 |
# MAGIC | Duplicates (skipped) | 0 |
# MAGIC | Null key rejects | 0 |
# MAGIC | Accepted (inserted) | 100 |
# MAGIC | After count | 200 |
# MAGIC | Reconciliation | **PASS** |

# COMMAND ----------

# DBTITLE 1,Executive Presentation (SCR Framework)
# MAGIC %md
# MAGIC # EXECUTIVE PRESENTATION - Situation / Complication / Resolution (SCR)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## SITUATION
# MAGIC
# MAGIC BioVanguard Therapeutics launched a new oncology portfolio and needed a commercial analytics platform to track daily prescription activity across 25 sales representatives covering 5 regions (Northeast, Mid-Atlantic, New York Metro, New England, Tri-State).
# MAGIC
# MAGIC **Initial State:**
# MAGIC * 50 healthcare providers (HCPs) prescribing across 25 healthcare organizations (HCOs)
# MAGIC * 25 pharmaceutical products (5 brands: OncoCure, ImmunoShield, OncoRadiance, CellVanguard, OncoSupport)
# MAGIC * 4 engagement channels: Face-to-Face, Virtual Detail, Digital Email, Speaker Program Detail
# MAGIC * Initial daily batch: 100 prescription events on May 1, 2026
# MAGIC * Total gross sales (May 1): $1,853,760 | Net sales: $1,615,525.50
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## COMPLICATION
# MAGIC
# MAGIC On May 15, 2026, all 25 sales representatives were reassigned to new territories, regions, and roles as part of a company-wide reorganization. Each representative moved to a different region:
# MAGIC
# MAGIC | Rep Group | Old Region | New Region |
# MAGIC |---|---|---|
# MAGIC | EMP-801 to 805 | Northeast | Mid-Atlantic |
# MAGIC | EMP-806 to 810 | Mid-Atlantic | New York Metro |
# MAGIC | EMP-811 to 815 | New York Metro | New England |
# MAGIC | EMP-816 to 820 | New England | Tri-State |
# MAGIC | EMP-821 to 825 | Tri-State | Northeast |
# MAGIC
# MAGIC **Risk without SCD Type 2:**
# MAGIC * Overwriting territory assignments would retroactively attribute May 1 sales to the NEW rep in the NEW territory
# MAGIC * Historical sales would be incorrectly attributed to representatives who were not responsible for those transactions
# MAGIC * Territory performance reporting would be distorted, leading to wrong compensation and strategic decisions
# MAGIC * Compliance and audit requirements for accurate point-in-time reporting would be violated
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## RESOLUTION
# MAGIC
# MAGIC We implemented a complete Life Sciences Commercial Analytics Data Warehouse in Databricks with SCD Type 2 on the Sales Rep dimension, ensuring point-in-time accuracy for all historical and future transactions.
# MAGIC
# MAGIC ### Architecture: Medallion Pattern
# MAGIC * **Bronze**: 8 source CSVs → Delta tables (idempotent, with metadata)
# MAGIC * **Silver**: 93 validation checks (all PASS) + referential integrity + audit trail
# MAGIC * **Gold**: Star schema with 5 dimensions + 1 fact table + 4 analytics views
# MAGIC
# MAGIC ### SCD Type 2 Implementation
# MAGIC * 50 total Dim_Sales_Rep records (25 expired, 25 current)
# MAGIC * May 1 fact records link to OLD rep versions (territory/region at time of transaction)
# MAGIC * May 16 fact records link to NEW rep versions (post-reassignment territory/region)
# MAGIC * Zero overlapping date intervals | One current record per employee | 1-day gap between versions
# MAGIC
# MAGIC ### Key Business Results
# MAGIC
# MAGIC #### Territory Revenue (SCD2 Point-in-Time Correct)
# MAGIC | Region | May 1 (Old Assignment) | May 16 (New Assignment) |
# MAGIC |---|---|---|
# MAGIC | Northeast | $103,785 net | $384,089 net |
# MAGIC | Mid-Atlantic | $171,955 net | $758,984 net |
# MAGIC | New York Metro | $354,178 net | $91,376 net |
# MAGIC | New England | $269,203 net | $1,595,842 net |
# MAGIC | Tri-State | $716,404 net | $211,713 net |
# MAGIC
# MAGIC #### Product Performance (Top 5 by Net Sales)
# MAGIC | Product | Strength | Net Sales |
# MAGIC |---|---|---|
# MAGIC | CellVanguard | High Dose | $1,721,520 |
# MAGIC | OncoRadiance | 50mg/mL | $560,898 |
# MAGIC | CellVanguard | Standard Dose | $542,375 |
# MAGIC | ImmunoShield | 400mg | $483,910 |
# MAGIC | OncoRadiance | 25mg/mL | $276,780 |
# MAGIC
# MAGIC #### Channel Performance
# MAGIC | Channel | Interactions | Net Sales | Avg Net/Interaction |
# MAGIC |---|---|---|---|
# MAGIC | Speaker Program Detail | 50 | $1,327,487 | $26,550 |
# MAGIC | Virtual Detail | 50 | $1,234,694 | $24,694 |
# MAGIC | Digital Email | 50 | $1,208,259 | $24,165 |
# MAGIC | Face-to-Face | 50 | $887,090 | $17,742 |
# MAGIC
# MAGIC #### Daily Trend
# MAGIC | Date | Day | TRx | Units | Gross | Net |
# MAGIC |---|---|---|---|---|---|
# MAGIC | May 1 (Fri) | Weekday | 787 | 787 | $1,853,760 | $1,615,526 |
# MAGIC | May 16 (Sat) | Weekend | 1,133 | 1,133 | $3,533,165 | $3,042,004 |
# MAGIC
# MAGIC ### Combined Totals
# MAGIC * **200** total prescription events
# MAGIC * **1,920** total TRx | **737** total NRx
# MAGIC * **$5,386,925** total gross sales
# MAGIC * **$729,396** total rebates
# MAGIC * **$4,657,530** total net sales
# MAGIC
# MAGIC ### Recommendations
# MAGIC 1. **Invest in Speaker Program Detail channel**: Highest avg net revenue per interaction ($26,550) - consider expanding program capacity
# MAGIC 2. **Monitor New England region**: Post-reassignment, New England jumped from $269K to $1.6M net - investigate drivers (likely high-value CellVanguard prescriptions)
# MAGIC 3. **Leverage CellVanguard portfolio**: $2.26M combined net sales (49% of total) - ensure supply chain readiness
# MAGIC 4. **Weekend prescription activity**: May 16 (Saturday) outperformed May 1 (Friday) by 90% in net sales - investigate if this is a trend or anomaly
# MAGIC 5. **Continue SCD2 discipline**: Any future territory changes must follow the same SCD2 pattern to maintain point-in-time accuracy for historical attribution

# COMMAND ----------

