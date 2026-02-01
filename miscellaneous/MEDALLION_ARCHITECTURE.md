# 📊 Data Architecture Guide - Medallion Architecture Explained

## 🎯 What is Bronze/Silver/Gold?

The **Medallion Architecture** (also called Bronze/Silver/Gold) is a modern data lakehouse design pattern that organizes data into three progressive layers of quality and refinement.

**Think of it like refining raw ore into pure gold:**
- 🪨 **Bronze** = Raw ore (unprocessed)
- 🥈 **Silver** = Refined metal (cleaned, validated)
- 🥇 **Gold** = Pure gold (analytics-ready)

---

## 🏗️ Traditional ETL vs Medallion Architecture

### Traditional ETL (Your Previous Experience)
```
┌──────────┐      ┌───────────┐      ┌──────────────┐
│ Staging  │ ---> │ Transform │ ---> │ Data Warehouse│
│ (Raw)    │      │ (ETL)     │      │ (Final)      │
└──────────┘      └───────────┘      └──────────────┘
```

### Medallion Architecture (This Project)
```
┌──────────┐      ┌──────────┐      ┌──────────┐
│ Bronze   │ ---> │ Silver   │ ---> │  Gold    │
│ (Raw)    │      │(Cleaned) │      │(Analytics)│
└──────────┘      └──────────┘      └──────────┘
```

**They're the same concept with different names!**

| Medallion | Traditional ETL | Purpose |
|-----------|-----------------|---------|
| **Bronze** | Staging / Landing / Raw | Exact copy from source |
| **Silver** | ODS / Cleansed / Integration | Validated, cleaned data |
| **Gold** | Data Warehouse / Dimensional / Presentation | Aggregated for analytics |

---

## 🪨 BRONZE Layer - "Raw Data Archive"

### Purpose
Store **exact copies** of data from the source system with **zero transformations**.

### What Goes Here
- Raw Parquet files from OpenDOSM API
- Exact schema from the source
- All records, even duplicates or errors
- Metadata: ingestion timestamp, source file path

### Key Rules
✅ **DO:**
- Keep identical to source data
- Append-only (never delete)
- Add metadata columns (ingestion_timestamp, source_file)
- Preserve data types from source

❌ **DON'T:**
- Clean or transform data
- Remove duplicates
- Fix data quality issues
- Change column names

### Example: Bronze Teachers Table

```sql
-- bronze.teachers_district_raw

CREATE TABLE bronze.teachers_district_raw (
    -- Original columns from OpenDOSM (unchanged)
    date DATE,
    state VARCHAR(50),
    district VARCHAR(100),
    stage VARCHAR(20),           -- "primary" or "secondary"
    sex VARCHAR(10),              -- "male", "female", "both"
    teachers INTEGER,
    
    -- Metadata columns (added by pipeline)
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(500),     -- S3 path or API endpoint
    data_hash VARCHAR(64),        -- For change detection
    
    -- Primary key (composite)
    PRIMARY KEY (date, state, district, stage, sex)
);
```

### Why Bronze Layer Exists
1. **Data Lineage** - Always trace back to original source
2. **Reprocessing** - Can rebuild Silver/Gold if needed
3. **Auditing** - Prove compliance with source data
4. **Debugging** - Compare transformed data to original

---

## 🥈 SILVER Layer - "Cleaned & Validated Data"

### Purpose
Create **clean, validated, business-ready** datasets that analysts can trust.

### What Goes Here
- Data quality validated (no nulls where required)
- Standardized formats (dates, names, codes)
- Deduplicated records
- Business logic applied (calculations, derivations)
- Conformed dimensions (standardized state/district names)

### Key Rules
✅ **DO:**
- Fix data quality issues
- Standardize naming conventions
- Remove duplicates
- Add business logic columns
- Document all transformations in dbt

❌ **DON'T:**
- Aggregate data (save for Gold)
- Join multiple sources without clear purpose
- Create complex metrics (save for Gold)

### Example: Silver Teachers Table

```sql
-- silver.teachers_cleaned

CREATE TABLE silver.teachers_cleaned AS
SELECT 
    -- Original fields (cleaned)
    date,
    INITCAP(state) AS state,                      -- "SELANGOR" → "Selangor"
    INITCAP(district) AS district,                -- "PETALING" → "Petaling"
    stage,
    sex,
    teachers,
    
    -- Derived fields (business logic)
    CASE 
        WHEN stage = 'primary' THEN 'Primary School'
        WHEN stage = 'secondary' THEN 'Secondary School'
    END AS stage_label,
    
    -- Data quality flags
    CASE 
        WHEN teachers = 0 THEN TRUE 
        ELSE FALSE 
    END AS is_zero_teachers_flag,
    
    -- Metadata
    ingestion_timestamp,
    CURRENT_TIMESTAMP AS transformed_timestamp
    
FROM bronze.teachers_district_raw

-- Data quality filters
WHERE 
    date IS NOT NULL
    AND state IS NOT NULL
    AND district IS NOT NULL
    AND teachers >= 0  -- Remove negative values (data errors)

-- Remove duplicates (keep most recent ingestion)
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY date, state, district, stage, sex 
    ORDER BY ingestion_timestamp DESC
) = 1;
```

### Transformations in Silver
1. **Standardization**
   - State names: "SELANGOR" → "Selangor"
   - District names: "PETALING" → "Petaling"
   - Consistent date formats

2. **Validation**
   - Remove nulls in required fields
   - Filter out negative teacher counts (errors)
   - Ensure valid state/district combinations

3. **Deduplication**
   - Keep latest record if duplicates exist
   - Use window functions (QUALIFY)

4. **Enrichment**
   - Add readable labels
   - Create data quality flags
   - Add transformation timestamps

---

## 🥇 GOLD Layer - "Analytics-Ready Aggregations"

### Purpose
Create **pre-aggregated, optimized tables** for dashboards and reporting.

### What Goes Here
- Fact tables (metrics by dimensions)
- Dimension tables (reference data)
- Pre-calculated KPIs
- Denormalized for fast queries
- Optimized for Power BI / Streamlit

### Key Rules
✅ **DO:**
- Aggregate metrics (SUM, AVG, COUNT)
- Join multiple Silver tables
- Create star/snowflake schemas
- Optimize for query performance
- Build for specific use cases

❌ **DON'T:**
- Store raw transactional data
- Create overly complex joins
- Duplicate Silver logic

### Example: Gold School Metrics Table

```sql
-- gold.fact_school_metrics_district
-- Purpose: District-level metrics for Power BI dashboard

CREATE TABLE gold.fact_school_metrics_district AS
SELECT 
    -- Dimensions (for filtering)
    t.date,
    t.state,
    t.district,
    
    -- School counts (from schools dataset)
    SUM(CASE WHEN s.stage = 'primary' THEN s.schools ELSE 0 END) AS primary_schools,
    SUM(CASE WHEN s.stage = 'secondary' THEN s.schools ELSE 0 END) AS secondary_schools,
    SUM(s.schools) AS total_schools,
    
    -- Student counts (from enrollment dataset)
    SUM(CASE WHEN e.stage = 'primary' THEN e.students ELSE 0 END) AS primary_students,
    SUM(CASE WHEN e.stage = 'secondary' THEN e.students ELSE 0 END) AS secondary_students,
    SUM(e.students) AS total_students,
    
    -- Teacher counts (from teachers dataset)
    SUM(CASE WHEN t.stage = 'primary' THEN t.teachers ELSE 0 END) AS primary_teachers,
    SUM(CASE WHEN t.stage = 'secondary' THEN t.teachers ELSE 0 END) AS secondary_teachers,
    SUM(t.teachers) AS total_teachers,
    
    -- **KEY METRICS** (Pre-calculated for dashboard)
    ROUND(SUM(e.students)::NUMERIC / NULLIF(SUM(t.teachers), 0), 2) AS student_teacher_ratio,
    ROUND(SUM(e.students)::NUMERIC / NULLIF(SUM(s.schools), 0), 0) AS avg_students_per_school,
    ROUND(SUM(t.teachers)::NUMERIC / NULLIF(SUM(s.schools), 0), 1) AS avg_teachers_per_school,
    
    -- Metadata
    CURRENT_TIMESTAMP AS created_timestamp

FROM silver.teachers_cleaned t
LEFT JOIN silver.schools_cleaned s 
    ON t.date = s.date 
    AND t.state = s.state 
    AND t.district = s.district 
    AND t.stage = s.stage
LEFT JOIN silver.enrollment_cleaned e 
    ON t.date = e.date 
    AND t.state = e.state 
    AND t.district = e.district 
    AND t.stage = e.stage

GROUP BY t.date, t.state, t.district;
```

### Why Gold Layer Exists
1. **Performance** - Pre-calculated metrics = fast dashboards
2. **Simplicity** - Power BI connects to simple, flat tables
3. **Consistency** - Everyone uses the same metric definitions
4. **Optimization** - Indexed, partitioned for speed

---

## 🔄 Data Flow Example - End to End

Let's trace **one record** through all three layers:

### 1️⃣ Bronze - Raw Data Arrives
```
Source: OpenDOSM API
File: teachers_district.parquet (2024-01-01)

Raw Record:
{
  "date": "2022-01-01",
  "state": "SELANGOR",
  "district": "PETALING",
  "stage": "primary",
  "sex": "both",
  "teachers": 1523
}

Bronze Table: Exact copy + metadata
| date       | state    | district | stage   | sex  | teachers | ingestion_timestamp |
|------------|----------|----------|---------|------|----------|---------------------|
| 2022-01-01 | SELANGOR | PETALING | primary | both | 1523     | 2024-01-29 02:00:00 |
```

### 2️⃣ Silver - Cleaned & Validated
```
dbt Model: silver_teachers_cleaned.sql

Transformations Applied:
✅ Standardize state name: "SELANGOR" → "Selangor"
✅ Standardize district: "PETALING" → "Petaling"
✅ Validate: teachers >= 0 ✓
✅ Add label: stage_label = "Primary School"
✅ Remove duplicates (if any)

Silver Table:
| date       | state    | district | stage   | sex  | teachers | stage_label      |
|------------|----------|----------|---------|------|----------|------------------|
| 2022-01-01 | Selangor | Petaling | primary | both | 1523     | Primary School   |
```

### 3️⃣ Gold - Aggregated for Analytics
```
dbt Model: fact_school_metrics_district.sql

Joins:
✅ Teachers (1523)
✅ Students (8,450 from enrollment dataset)
✅ Schools (14 from schools dataset)

Calculations:
✅ student_teacher_ratio = 8450 / 1523 = 5.5
✅ avg_students_per_school = 8450 / 14 = 604

Gold Table:
| date       | state    | district | total_teachers | total_students | student_teacher_ratio |
|------------|----------|----------|----------------|----------------|-----------------------|
| 2022-01-01 | Selangor | Petaling | 1523           | 8450           | 5.5                   |
```

### 4️⃣ Power BI - Dashboard Query
```sql
-- Power BI connects to Gold layer only
SELECT state, district, student_teacher_ratio
FROM gold.fact_school_metrics_district
WHERE date = '2022-01-01'
ORDER BY student_teacher_ratio ASC;

-- Fast query (no joins, pre-calculated)
```

---

## 📊 Summary Table - Quick Reference

| Layer | Traditional Name | Purpose | Key Activity | When to Use |
|-------|-----------------|---------|--------------|-------------|
| **Bronze** | Staging / Landing | Archive raw data | COPY from source | Data ingestion |
| **Silver** | Cleansed / ODS | Clean & validate | CLEAN, FILTER, DEDUPE | Data quality |
| **Gold** | Data Warehouse | Serve analytics | AGGREGATE, JOIN | Reporting |

---

## 🎯 Benefits of This Approach

### For Development
✅ **Incremental development** - Build layer by layer
✅ **Easy debugging** - Trace issues back to Bronze
✅ **Flexible** - Rebuild Silver/Gold without re-ingesting
✅ **Testable** - dbt tests at each layer

### For Production
✅ **Performance** - Power BI queries are fast (pre-aggregated)
✅ **Reliability** - Bronze is your backup
✅ **Maintainable** - Clear separation of concerns
✅ **Auditable** - Full data lineage

### For Your Portfolio
✅ **Modern** - Shows knowledge of current best practices
✅ **Industry standard** - Used by top companies (Databricks, Snowflake)
✅ **Scalable** - Proven architecture for large datasets
✅ **Professional** - Demonstrates understanding of data architecture

---

## 🤔 Common Questions

### Q: Why not just transform directly to Gold?
**A:** You lose the ability to:
- Reprocess if business logic changes
- Debug data quality issues
- Audit compliance
- Trace data lineage

### Q: Do I always need all three layers?
**A:** For small projects, you might skip Bronze. But for production systems and portfolios, all three layers show professional maturity.

### Q: Can I add more layers?
**A:** Yes! Some teams add:
- **Platinum** - For ML features
- **Raw** - Even before Bronze (landing zone)

### Q: How is this different from data warehouse star schema?
**A:** Gold layer often implements star schema (facts + dimensions). Silver is like the staging area before the warehouse.

---

## 📚 Further Reading

If you want to learn more:
- [Databricks Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)
- [dbt Best Practices](https://docs.getdbt.com/guides/best-practices)
- [Kimball vs Medallion](https://www.databricks.com/blog/2022/05/20/five-simple-steps-for-implementing-a-star-schema-in-databricks-with-delta-lake.html)

---

## ✅ Now You Know!

You understand:
- ✅ What Bronze/Silver/Gold means
- ✅ How it relates to traditional ETL
- ✅ What transformations happen at each layer
- ✅ Why this architecture is valuable

**Ready to build it in Phase 2!** 🚀