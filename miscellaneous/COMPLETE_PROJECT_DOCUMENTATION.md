# Sekolah Mana? - Malaysian School Performance Dashboard
## Complete Data Engineering Project Documentation

**Project Type:** End-to-End Data Engineering Pipeline  
**Data Source:** OpenDOSM (Malaysia Department of Statistics)  
**Tech Stack:** Docker, Airflow, PostgreSQL, dbt, Python  
**Architecture:** Medallion (Bronze → Silver → Gold)  
**Storage:** PostgreSQL + AWS S3  
**Created:** January 2026  

---

## 📋 Table of Contents

1. [Project Overview](#project-overview)
2. [Architecture](#architecture)
3. [Technology Stack](#technology-stack)
4. [Data Pipeline](#data-pipeline)
5. [Setup & Installation](#setup--installation)
6. [Data Models](#data-models)
7. [Usage Guide](#usage-guide)
8. [Maintenance](#maintenance)
9. [Troubleshooting](#troubleshooting)
10. [Future Enhancements](#future-enhancements)

---

## 🎯 Project Overview

### Purpose
Build an automated data pipeline to analyze Malaysian education system performance at national, state, and district levels, providing insights on:
- Student-teacher ratios
- School distribution and density
- Completion rates
- Gender parity in education
- District performance rankings

### Key Features
- ✅ Automated data ingestion from OpenDOSM API
- ✅ Backup storage in AWS S3
- ✅ Three-layer data architecture (Bronze/Silver/Gold)
- ✅ Comprehensive data transformations with dbt
- ✅ District performance rankings with composite scoring
- ✅ Orchestration with Apache Airflow
- ✅ Manual trigger for resource efficiency

### Business Value
- **For Parents:** Identify best-performing districts for school selection
- **For Educators:** Benchmark against state and national averages
- **For Policy Makers:** Identify districts needing resource allocation
- **For Researchers:** Access cleaned, analytics-ready education data

---

## 🏗️ Architecture

### System Architecture Diagram

```
┌─────────────────────────────────────────────────────────────┐
│                    OpenDOSM API                             │
│              (data.gov.my/education)                        │
└────────────────────┬────────────────────────────────────────┘
                     │
                     ▼
        ┌────────────────────────────┐
        │   Airflow DAG 1:           │
        │   opendosm_education_      │
        │   pipeline                 │
        │   (Data Ingestion)         │
        └─────┬──────────────┬───────┘
              │              │
              ▼              ▼
    ┌─────────────┐   ┌──────────────┐
    │   AWS S3    │   │  PostgreSQL  │
    │  (Backup)   │   │    Bronze    │
    │             │   │   (Raw Data) │
    └─────────────┘   └──────┬───────┘
                             │
                             ▼
                ┌────────────────────────────┐
                │   Airflow DAG 2:           │
                │   dbt_transformation_      │
                │   pipeline                 │
                │   (Data Transformation)    │
                └────────────┬───────────────┘
                             │
                   ┌─────────┴─────────┐
                   ▼                   ▼
         ┌──────────────┐    ┌──────────────┐
         │ PostgreSQL   │    │ PostgreSQL   │
         │   Silver     │    │    Gold      │
         │  (Cleaned)   │    │ (Analytics)  │
         └──────────────┘    └──────────────┘
                                     │
                                     ▼
                         ┌────────────────────┐
                         │   Dashboard        │
                         │   (Future Phase 4) │
                         └────────────────────┘
```

### Medallion Architecture

**Bronze Layer (Raw Data)**
- Direct copy from source
- Minimal transformations
- Deduplication only
- Preserves all source columns

**Silver Layer (Cleaned Data)**
- Standardized column names
- Data type conversions
- Added derived columns (year, flags)
- Quality filters applied
- Surrogate keys for joins

**Gold Layer (Analytics)**
- Aggregated metrics
- Business KPIs
- Performance rankings
- Ready for visualization

---

## 🔧 Technology Stack

### Core Technologies

| Component | Technology | Version | Purpose |
|-----------|-----------|---------|---------|
| **Orchestration** | Apache Airflow | 2.8.1 | Workflow management |
| **Database** | PostgreSQL | 15 | Data warehouse |
| **Transformation** | dbt | 1.11.2 | Data modeling |
| **Containerization** | Docker | Latest | Environment isolation |
| **Object Storage** | AWS S3 | - | Backup storage |
| **Language** | Python | 3.11 | Scripting & ETL |
| **Queue** | Redis | Latest | Airflow task queue |

### Python Libraries

```
apache-airflow==2.8.1
apache-airflow-providers-postgres==5.10.1
apache-airflow-providers-amazon==8.17.0
dbt-core==1.11.2
dbt-postgres==1.10.0
pandas==2.2.0
pyarrow==15.0.0
requests==2.31.0
psycopg2-binary==2.9.9
```

### Infrastructure

```
├── Docker Containers (5)
│   ├── airflow-webserver (UI: port 8081)
│   ├── airflow-scheduler (Orchestrator)
│   ├── airflow-worker (Task executor)
│   ├── postgres (Database: port 5432)
│   └── redis (Message broker)
│
├── PostgreSQL Schemas (4)
│   ├── bronze (Raw tables)
│   ├── public_silver (Cleaned tables)
│   ├── public_gold (Analytics tables)
│   └── metadata (Pipeline metadata)
│
└── AWS S3 Bucket
    └── sekolah-mana-opendosm-data
        └── raw/education/YYYY-MM-DD/*.parquet
```

---

## 📊 Data Pipeline

### Pipeline Components

#### 1. Data Sources (OpenDOSM API)

| Dataset | Description | Frequency | Rows | Columns |
|---------|-------------|-----------|------|---------|
| `teachers_district` | Teachers by district, stage, sex | Annual | 5,883 | 6 |
| `enrolment_school_district` | Student enrollment by district | Annual | 8,427 | 6 |
| `schools_district` | School counts by district, type | Annual | 2,993 | 6 |
| `completion_school_state` | Completion rates by state | Annual | 1,071 | 5 |

**API Endpoints:**
```
https://storage.data.gov.my/education/teachers_district.parquet
https://storage.data.gov.my/education/enrolment_school_district.parquet
https://storage.data.gov.my/education/schools_district.parquet
https://storage.data.gov.my/education/completion_school_state.parquet
```

#### 2. DAG 1: Data Ingestion (`opendosm_education_pipeline`)

**Purpose:** Download and load raw data

**Schedule:** Manual trigger (data updates annually)

**Tasks:**
1. `check_metadata` - Check if data has changed
2. `download_datasets` - Download Parquet files from OpenDOSM
3. `upload_to_s3` - Backup to AWS S3
4. `load_to_bronze` - Insert into PostgreSQL Bronze tables
5. `update_metadata` - Record ingestion timestamp
6. `cleanup_temp_files` - Remove temporary files

**Execution Time:** ~2-3 minutes

**Output:**
- Bronze tables populated with ~18,374 rows
- Parquet files backed up to S3
- Metadata table updated

#### 3. DAG 2: Data Transformation (`dbt_transformation_pipeline`)

**Purpose:** Transform raw data into analytics-ready tables

**Schedule:** Manual trigger (run after DAG 1)

**Tasks:**
1. `check_bronze_data` - Verify Bronze tables have data
2. `create_schemas` - Create Silver/Gold schemas
3. `install_dbt_packages` - Install dbt-utils
4. `dbt_debug` - Test database connection
5. `dbt_source_freshness` - Check data freshness
6. `run_silver_models` - Create cleaned tables
7. `test_silver_models` - Run data quality tests
8. `run_gold_models` - Create analytics tables
9. `test_gold_models` - Run analytics tests
10. `generate_dbt_docs` - Generate documentation
11. `log_transformation_results` - Log row counts

**Execution Time:** ~3-5 minutes

**Output:**
- Silver: 4 tables, ~18,374 rows
- Gold: 4 tables, ~4,060 rows
- dbt documentation generated

---

## 🗄️ Data Models

### Bronze Layer Tables

#### `bronze.teachers_district_raw`
```sql
CREATE TABLE bronze.teachers_district_raw (
    date DATE NOT NULL,
    state VARCHAR(100) NOT NULL,
    district VARCHAR(100) NOT NULL,
    stage VARCHAR(20) NOT NULL,              -- primary/secondary
    sex VARCHAR(10) NOT NULL,                -- male/female/both
    teachers INTEGER NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(500),
    data_hash VARCHAR(64),
    CONSTRAINT pk_teachers_raw PRIMARY KEY (date, state, district, stage, sex)
);
```
**Rows:** 5,883

#### `bronze.enrolment_school_district_raw`
```sql
CREATE TABLE bronze.enrolment_school_district_raw (
    date DATE NOT NULL,
    state VARCHAR(100) NOT NULL,
    district VARCHAR(100) NOT NULL,
    stage VARCHAR(20) NOT NULL,
    sex VARCHAR(10) NOT NULL,
    students INTEGER NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(500),
    data_hash VARCHAR(64),
    CONSTRAINT pk_enrolment_raw PRIMARY KEY (date, state, district, stage, sex)
);
```
**Rows:** 8,427

#### `bronze.schools_district_raw`
```sql
CREATE TABLE bronze.schools_district_raw (
    date DATE NOT NULL,
    state VARCHAR(100) NOT NULL,
    district VARCHAR(100) NOT NULL,
    stage VARCHAR(20) NOT NULL,
    type VARCHAR(50) NOT NULL,               -- kebangsaan/jenis_kebangsaan
    schools INTEGER NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(500),
    data_hash VARCHAR(64),
    CONSTRAINT pk_schools_raw PRIMARY KEY (date, state, district, stage, type)
);
```
**Rows:** 2,993

#### `bronze.completion_school_state_raw`
```sql
CREATE TABLE bronze.completion_school_state_raw (
    date DATE NOT NULL,
    state VARCHAR(100) NOT NULL,
    stage VARCHAR(50) NOT NULL,
    sex VARCHAR(10) NOT NULL,
    completion NUMERIC(5, 2),
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(500),
    data_hash VARCHAR(64),
    CONSTRAINT pk_completion_raw PRIMARY KEY (date, state, stage, sex)
);
```
**Rows:** 1,071

---

### Silver Layer Tables

#### `public_silver.teachers`
**Transformations:**
- Lowercase stage and sex values
- Extract year from date
- Add is_state_level and is_national_level flags
- Generate surrogate key

**Columns:** 12 (including derived columns)  
**Rows:** 5,883

#### `public_silver.enrollment`
**Transformations:**
- Standardize column names
- Add geographic level flags
- Generate surrogate key

**Columns:** 12  
**Rows:** 8,427

#### `public_silver.schools`
**Transformations:**
- Rename 'type' to 'school_type'
- Add level indicators
- Generate surrogate key

**Columns:** 12  
**Rows:** 2,993

#### `public_silver.completion`
**Transformations:**
- Add performance categories based on completion rate
- Generate surrogate key
- Add is_national_level flag

**Columns:** 11  
**Rows:** 1,071

---

### Gold Layer Tables

#### `public_gold.district_metrics`
**Purpose:** Comprehensive district-level metrics

**Key Metrics:**
- Total teachers, students, schools
- Gender breakdowns (male/female)
- Student-teacher ratio
- Students per school
- Teachers per school
- Gender parity percentages

**Granularity:** Year × State × District × Stage  
**Rows:** 3,469

**Sample Query:**
```sql
SELECT 
    district,
    state,
    stage,
    total_students,
    total_teachers,
    student_teacher_ratio,
    pct_female_students
FROM public_gold.district_metrics
WHERE year = 2024 AND stage = 'primary'
ORDER BY student_teacher_ratio
LIMIT 10;
```

#### `public_gold.state_kpis`
**Purpose:** State-level key performance indicators

**Key Metrics:**
- State totals (teachers, students, schools)
- Year-over-year growth rates
- Completion rate trends
- Resource allocation ratios

**Granularity:** Year × State  
**Rows:** 112

**Sample Query:**
```sql
SELECT 
    state,
    year,
    total_students,
    student_teacher_ratio,
    yoy_student_growth_pct,
    avg_completion_rate
FROM public_gold.state_kpis
WHERE year >= 2020
ORDER BY year DESC, total_students DESC;
```

#### `public_gold.national_trends`
**Purpose:** National-level time series analysis

**Key Metrics:**
- National totals by stage
- 3-year moving averages
- Year-over-year growth
- Gender parity trends

**Granularity:** Year × Stage  
**Rows:** 38

**Sample Query:**
```sql
SELECT 
    year,
    stage,
    total_students,
    student_teacher_ratio,
    ma3_student_teacher_ratio,
    yoy_student_growth_pct
FROM public_gold.national_trends
ORDER BY year DESC, stage;
```

#### `public_gold.district_rankings`
**Purpose:** District performance rankings with composite scoring

**Scoring Methodology:**
| Metric | Weight | Description |
|--------|--------|-------------|
| Student-Teacher Ratio | 30% | Lower is better (ideal: 15-20) |
| Completion Rate | 40% | Higher is better (target: 90%+) |
| Gender Parity | 15% | Closer to 50% is better |
| School Density | 15% | Optimal: 300-800 students/school |

**Performance Categories:**
- Excellent: 90-100
- Very Good: 80-89
- Good: 70-79
- Satisfactory: 60-69
- Needs Improvement: 50-59
- Critical: 0-49

**Granularity:** Year × State × District × Stage  
**Rows:** 441

**Sample Query:**
```sql
-- Top 10 performing districts
SELECT 
    district,
    state,
    stage,
    overall_score,
    overall_rank,
    performance_category,
    student_teacher_ratio,
    completion_rate
FROM public_gold.district_rankings
WHERE is_top_10 = TRUE
ORDER BY overall_rank;
```

---

## 🚀 Setup & Installation

### Prerequisites

**System Requirements:**
- Windows 10/11 with WSL2 OR Linux OR macOS
- Docker Desktop installed
- 8GB RAM minimum (16GB recommended)
- 10GB free disk space

**Accounts Needed:**
- AWS Account (for S3 backup)
- AWS IAM user with S3 access

### Installation Steps

#### Step 1: Clone/Download Project

```powershell
# Navigate to your projects directory
cd "D:\VS Code Projects"

# Create project directory
mkdir sekolah-mana-dashboard
cd sekolah-mana-dashboard
```

#### Step 2: Project Structure

Create the following directory structure:

```
sekolah-mana-dashboard/
├── airflow/
│   ├── dags/
│   │   ├── opendosm_education_pipeline.py
│   │   └── dbt_transformation_pipeline.py
│   ├── plugins/
│   │   └── opendosm_helper.py
│   └── logs/
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   │   └── sources.yml
│   │   ├── silver/
│   │   │   ├── teachers.sql
│   │   │   ├── enrollment.sql
│   │   │   ├── schools.sql
│   │   │   ├── completion.sql
│   │   │   └── schema.yml
│   │   └── gold/
│   │       ├── district_metrics.sql
│   │       ├── state_kpis.sql
│   │       ├── national_trends.sql
│   │       ├── district_rankings.sql
│   │       └── schema.yml
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── packages.yml
├── sql/
│   ├── init-db.sh
│   └── create_bronze_tables.sql
├── docker-compose.yml
├── .env
└── requirements.txt
```

#### Step 3: Configure Environment

Create `.env` file:

```env
# Airflow Configuration
AIRFLOW_UID=50000
AIRFLOW_GID=0
AIRFLOW__CORE__EXECUTOR=CeleryExecutor
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@postgres/airflow
AIRFLOW__CELERY__RESULT_BACKEND=db+postgresql://airflow:airflow@postgres/airflow
AIRFLOW__CELERY__BROKER_URL=redis://:@redis:6379/0
AIRFLOW__CORE__FERNET_KEY=
AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=true
AIRFLOW__CORE__LOAD_EXAMPLES=false

# PostgreSQL Configuration
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
POSTGRES_DB=airflow
POSTGRES_HOST=postgres
POSTGRES_PORT=5432

# dbt Configuration
DBT_PROFILES_DIR=/opt/airflow/dbt

# S3 Configuration
ENABLE_S3_STORAGE=true
AWS_ACCESS_KEY_ID=your-access-key-here
AWS_SECRET_ACCESS_KEY=your-secret-key-here
AWS_DEFAULT_REGION=ap-southeast-1
S3_BUCKET_NAME=sekolah-mana-opendosm-data
```

#### Step 4: Start Docker Containers

```powershell
# Initialize Airflow database
docker compose up airflow-init

# Start all services
docker compose up -d

# Check container status
docker ps
```

Wait for all containers to show `(healthy)` status (~2 minutes).

#### Step 5: Initialize Database

```powershell
# Create education_dw database and schemas
docker exec -it sekolah_mana_postgres psql -U airflow -f /docker-entrypoint-initdb.d/init-db.sh

# Create Bronze tables
docker exec -i sekolah_mana_postgres psql -U airflow -d education_dw < sql/create_bronze_tables.sql
```

#### Step 6: Configure Airflow Connection

1. Go to http://localhost:8081
2. Login: `airflow` / `airflow`
3. Admin → Connections
4. Edit `postgres_default`:
   - Host: `postgres`
   - Database: `education_dw`
   - Login: `airflow`
   - Password: `airflow`
   - Port: 5432

5. Add `aws_default` connection:
   - Connection Type: `Amazon Web Services`
   - AWS Access Key ID: Your AWS key
   - AWS Secret Access Key: Your AWS secret
   - Extra: `{"region_name": "ap-southeast-1"}`

#### Step 7: Copy dbt Project to Containers

```powershell
# Copy dbt project
docker cp dbt sekolah_mana_airflow_worker:/opt/airflow/
docker cp dbt sekolah_mana_airflow_scheduler:/opt/airflow/

# Fix permissions
docker exec -u root sekolah_mana_airflow_worker chown -R airflow:root /opt/airflow/dbt
docker exec -u root sekolah_mana_airflow_scheduler chown -R airflow:root /opt/airflow/dbt

# Install dbt packages
docker exec -it sekolah_mana_airflow_worker bash -c "cd /opt/airflow/dbt && dbt deps --profiles-dir . --project-dir ."

# Test dbt connection
docker exec -it sekolah_mana_airflow_worker bash -c "cd /opt/airflow/dbt && dbt debug --profiles-dir . --project-dir ."
```

You should see `All checks passed!`

#### Step 8: Verify Setup

Access Airflow UI:
- URL: http://localhost:8081
- Username: `airflow`
- Password: `airflow`

You should see 2 DAGs:
- `opendosm_education_pipeline`
- `dbt_transformation_pipeline`

---

## 📖 Usage Guide

### Running the Pipeline

#### First-Time Execution

**Step 1: Trigger Data Ingestion**

1. Go to http://localhost:8081
2. Click on `opendosm_education_pipeline`
3. Click the **Play button** (▶) to trigger
4. Monitor tasks in Graph view
5. Wait for completion (~2-3 minutes)

**Expected Result:**
- ✅ Data downloaded from OpenDOSM
- ✅ Files backed up to S3
- ✅ Bronze tables populated (~18,374 rows)

**Verification:**
```powershell
docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw -c "
SELECT 
    'teachers' AS dataset, 
    COUNT(*) AS rows 
FROM bronze.teachers_district_raw
UNION ALL SELECT 'enrollment', COUNT(*) FROM bronze.enrolment_school_district_raw
UNION ALL SELECT 'schools', COUNT(*) FROM bronze.schools_district_raw
UNION ALL SELECT 'completion', COUNT(*) FROM bronze.completion_school_state_raw;"
```

**Step 2: Trigger Transformations**

1. Click on `dbt_transformation_pipeline`
2. Click the **Play button** (▶) to trigger
3. Monitor tasks in Graph view
4. Wait for completion (~3-5 minutes)

**Expected Result:**
- ✅ Silver tables created (~18,374 rows)
- ✅ Gold tables created (~4,060 rows)
- ✅ All tests passed

**Verification:**
```powershell
# Check Silver layer
docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw -c "
SELECT 'Silver' AS layer, COUNT(*) AS tables FROM information_schema.tables 
WHERE table_schema = 'public_silver'
UNION ALL
SELECT 'Gold', COUNT(*) FROM information_schema.tables 
WHERE table_schema = 'public_gold';"

# Check row counts
docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw -c "
SELECT 'Silver: teachers' AS table_name, COUNT(*) AS rows FROM public_silver.teachers
UNION ALL SELECT 'Silver: enrollment', COUNT(*) FROM public_silver.enrollment
UNION ALL SELECT 'Silver: schools', COUNT(*) FROM public_silver.schools
UNION ALL SELECT 'Silver: completion', COUNT(*) FROM public_silver.completion
UNION ALL SELECT 'Gold: district_metrics', COUNT(*) FROM public_gold.district_metrics
UNION ALL SELECT 'Gold: state_kpis', COUNT(*) FROM public_gold.state_kpis
UNION ALL SELECT 'Gold: national_trends', COUNT(*) FROM public_gold.national_trends
UNION ALL SELECT 'Gold: district_rankings', COUNT(*) FROM public_gold.district_rankings;"
```

#### Subsequent Executions

**When to Re-run:**
- New annual data released on OpenDOSM (check https://data.gov.my)
- Typically once or twice per year

**Process:**
1. Clear metadata to force fresh download:
   ```powershell
   docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw -c "TRUNCATE TABLE metadata.dataset_updates;"
   ```

2. Trigger `opendosm_education_pipeline`

3. Trigger `dbt_transformation_pipeline`

---

### Querying the Data

#### Example Queries

**1. Top 10 Performing Districts**
```sql
SELECT 
    district,
    state,
    stage,
    overall_score,
    overall_rank,
    performance_category,
    student_teacher_ratio,
    completion_rate
FROM public_gold.district_rankings
WHERE is_top_10 = TRUE
ORDER BY overall_rank;
```

**2. State Comparison**
```sql
SELECT 
    state,
    year,
    total_students,
    total_teachers,
    student_teacher_ratio,
    avg_completion_rate,
    yoy_student_growth_pct
FROM public_gold.state_kpis
WHERE year = (SELECT MAX(year) FROM public_gold.state_kpis)
ORDER BY total_students DESC;
```

**3. Districts Needing Improvement**
```sql
SELECT 
    district,
    state,
    stage,
    overall_score,
    performance_category,
    student_teacher_ratio,
    completion_rate
FROM public_gold.district_rankings
WHERE performance_category IN ('Critical', 'Needs Improvement')
  AND total_students > 5000  -- Focus on large districts
ORDER BY overall_score ASC;
```

**4. National Trends Over Time**
```sql
SELECT 
    year,
    stage,
    total_students,
    student_teacher_ratio,
    ma3_student_teacher_ratio,
    yoy_student_growth_pct
FROM public_gold.national_trends
WHERE stage = 'primary'
ORDER BY year DESC;
```

**5. Gender Parity Analysis**
```sql
SELECT 
    district,
    state,
    pct_female_students,
    pct_female_teachers,
    total_students
FROM public_gold.district_metrics
WHERE year = (SELECT MAX(year) FROM public_gold.district_metrics)
  AND stage = 'secondary'
ORDER BY ABS(pct_female_students - 50.0) DESC  -- Most imbalanced
LIMIT 20;
```

---

## 🔧 Maintenance

### Daily Operations

**Monitor DAG Health:**
- Check Airflow UI at http://localhost:8081
- Review task logs for any warnings
- Verify container health: `docker ps`

**No daily maintenance required** - Pipeline runs manually when needed.

### Regular Maintenance Tasks

#### Weekly
- Check disk space: `docker system df`
- Review Airflow logs for errors
- Verify PostgreSQL connections

#### Monthly
- Clean up old Airflow logs:
  ```powershell
  docker exec sekolah_mana_airflow_worker find /opt/airflow/logs -mtime +30 -delete
  ```

- Vacuum PostgreSQL:
  ```powershell
  docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw -c "VACUUM ANALYZE;"
  ```

#### Annually (When New Data Arrives)
1. Run the complete pipeline
2. Verify row counts match expectations
3. Update documentation if schema changes
4. Review and adjust district ranking weights if needed

### Backup Strategy

**Automated Backups:**
- ✅ Raw Parquet files → AWS S3 (automatic via DAG)
- ✅ PostgreSQL data → Docker volumes

**Manual Backups:**

```powershell
# Backup PostgreSQL database
docker exec sekolah_mana_postgres pg_dump -U airflow education_dw > backup_$(date +%Y%m%d).sql

# Backup Airflow configuration
docker exec sekolah_mana_airflow_webserver airflow dags export-all > dags_backup.zip
```

**Restore from Backup:**

```powershell
# Restore PostgreSQL
docker exec -i sekolah_mana_postgres psql -U airflow education_dw < backup_20260131.sql

# Restore from S3 (if needed)
aws s3 sync s3://sekolah-mana-opendosm-data/raw/education/ ./restored_data/
```

### Updating dbt Models

**When to Update:**
- Add new metrics to Gold layer
- Change ranking algorithm
- Fix bugs in transformations

**Process:**

1. Edit dbt model files locally
2. Copy to containers:
   ```powershell
   docker cp dbt/models sekolah_mana_airflow_worker:/opt/airflow/dbt/
   ```

3. Test changes:
   ```powershell
   docker exec -it sekolah_mana_airflow_worker bash -c "cd /opt/airflow/dbt && dbt run --select your_model"
   ```

4. Run full pipeline:
   - Trigger `dbt_transformation_pipeline` DAG

---

## 🐛 Troubleshooting

### Common Issues

#### Issue 1: Containers Not Starting

**Symptoms:**
- `docker ps` shows containers restarting
- Services unhealthy

**Solutions:**
```powershell
# Check logs
docker logs sekolah_mana_airflow_worker

# Restart all services
docker compose down
docker compose up -d

# Check resources
docker stats
```

**Common Causes:**
- Insufficient memory (need 8GB+)
- Port conflicts (8081, 5432 already in use)
- Docker Desktop not running

#### Issue 2: DAG Not Appearing in Airflow UI

**Symptoms:**
- DAGs missing from UI
- Import errors in logs

**Solutions:**
```powershell
# Check DAG syntax
docker exec sekolah_mana_airflow_worker python /opt/airflow/dags/opendosm_education_pipeline.py

# Check scheduler logs
docker logs sekolah_mana_airflow_scheduler --tail 100

# Restart scheduler
docker restart sekolah_mana_airflow_scheduler
```

#### Issue 3: S3 Upload Failures

**Symptoms:**
```
❌ Upload failed: Unable to locate credentials
```

**Solutions:**
1. Verify AWS credentials in Airflow connection
2. Check `.env` file has correct keys
3. Test credentials:
   ```powershell
   docker exec sekolah_mana_airflow_worker aws s3 ls s3://sekolah-mana-opendosm-data/
   ```

#### Issue 4: dbt Models Failing

**Symptoms:**
- Red tasks in `dbt_transformation_pipeline`
- Schema errors in logs

**Solutions:**
```powershell
# Check connection
docker exec -it sekolah_mana_airflow_worker bash -c "cd /opt/airflow/dbt && dbt debug --profiles-dir . --project-dir ."

# Run specific model with verbose output
docker exec -it sekolah_mana_airflow_worker bash -c "cd /opt/airflow/dbt && dbt run --select your_model --profiles-dir . --project-dir . --debug"

# Check profiles.yml has correct host
# Should be: host: postgres (not localhost)
```

#### Issue 5: Bronze Tables Empty

**Symptoms:**
- DAG succeeds but tables have 0 rows
- "No datasets to update, skipping download"

**Solutions:**
```powershell
# Force fresh download by clearing metadata
docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw -c "TRUNCATE TABLE metadata.dataset_updates;"

# Re-trigger DAG
```

#### Issue 6: Schema Not Found Errors

**Symptoms:**
```
ERROR: relation "gold.district_rankings" does not exist
```

**Solutions:**
- Tables are in `public_silver` and `public_gold`, not `silver` and `gold`
- Update queries to use correct schema names:
  ```sql
  SELECT * FROM public_gold.district_rankings;  -- Correct
  SELECT * FROM gold.district_rankings;          -- Wrong
  ```

### Performance Optimization

**If pipeline runs slow:**

1. **Increase Docker resources:**
   - Docker Desktop → Settings → Resources
   - Allocate more CPU and RAM

2. **Optimize PostgreSQL:**
   ```sql
   -- Increase work_mem for complex queries
   ALTER SYSTEM SET work_mem = '256MB';
   
   -- Reload configuration
   SELECT pg_reload_conf();
   ```

3. **Clean up old data:**
   ```powershell
   # Remove old Airflow task logs
   docker exec sekolah_mana_airflow_worker airflow db clean --clean-before-timestamp "2026-01-01"
   ```

---

## 🚀 Future Enhancements

### Phase 4: Dashboard (Planned)

**Technology Options:**
- **Streamlit** - Python-based, easy to deploy
- **Apache Superset** - Enterprise BI tool
- **React + Chart.js** - Custom web dashboard

**Features:**
- Interactive district comparison
- Time series visualizations
- Performance trend analysis
- Export reports to PDF
- Filtering by state/district/stage

### Additional Data Sources

**Potential Integrations:**
- School facilities data
- Exam results (SPM, UPSR)
- Teacher qualifications
- Budget allocation data
- Infrastructure quality metrics

### Advanced Analytics

**Machine Learning:**
- Predict student enrollment trends
- Identify at-risk districts
- Recommend resource allocation
- Forecast teacher demand

**Additional Rankings:**
- School quality index
- Resource efficiency score
- Improvement trajectory ranking

### Infrastructure Improvements

**Monitoring:**
- Add Prometheus + Grafana for metrics
- Set up email alerts for DAG failures
- Implement data quality monitoring

**CI/CD:**
- GitHub Actions for automated testing
- Automated dbt model testing
- Staging environment for testing changes

---

## 📝 Appendix

### A. Environment Variables Reference

| Variable | Purpose | Example |
|----------|---------|---------|
| `ENABLE_S3_STORAGE` | Enable/disable S3 uploads | `true` / `false` |
| `AWS_ACCESS_KEY_ID` | AWS credentials | `AKIAXXXXXXXX` |
| `AWS_SECRET_ACCESS_KEY` | AWS credentials | `secret-key` |
| `AWS_DEFAULT_REGION` | AWS region | `ap-southeast-1` |
| `S3_BUCKET_NAME` | S3 bucket name | `sekolah-mana-opendosm-data` |
| `POSTGRES_HOST` | Database host | `postgres` |
| `POSTGRES_USER` | Database user | `airflow` |
| `POSTGRES_PASSWORD` | Database password | `airflow` |
| `POSTGRES_DB` | Database name | `education_dw` |

### B. Useful Commands

**Docker Management:**
```powershell
# Start services
docker compose up -d

# Stop services
docker compose down

# View logs
docker logs -f <container_name>

# Execute command in container
docker exec -it <container_name> <command>

# Check container stats
docker stats

# Clean up unused resources
docker system prune -a
```

**PostgreSQL:**
```powershell
# Connect to database
docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw

# Run SQL file
docker exec -i sekolah_mana_postgres psql -U airflow -d education_dw < file.sql

# Backup database
docker exec sekolah_mana_postgres pg_dump -U airflow education_dw > backup.sql

# List databases
docker exec -it sekolah_mana_postgres psql -U airflow -c "\l"

# List tables
docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw -c "\dt"
```

**dbt:**
```powershell
# Run all models
docker exec -it sekolah_mana_airflow_worker bash -c "cd /opt/airflow/dbt && dbt run --profiles-dir . --project-dir ."

# Run specific model
docker exec -it sekolah_mana_airflow_worker bash -c "cd /opt/airflow/dbt && dbt run --select model_name --profiles-dir . --project-dir ."

# Test models
docker exec -it sekolah_mana_airflow_worker bash -c "cd /opt/airflow/dbt && dbt test --profiles-dir . --project-dir ."

# Generate docs
docker exec -it sekolah_mana_airflow_worker bash -c "cd /opt/airflow/dbt && dbt docs generate --profiles-dir . --project-dir ."
```

### C. Data Dictionary

**Geographic Dimensions:**
- **State**: 16 Malaysian states + "Malaysia" for national-level
- **District**: Administrative districts within states + "All Districts" for state-level

**Education Stages:**
- **preschool**: Pre-primary education (age 4-6)
- **primary**: Primary school (age 7-12, Year 1-6)
- **secondary**: Secondary school (age 13-17, Form 1-5)
- **lower_secondary**: Form 1-3
- **upper_secondary**: Form 4-5

**School Types:**
- **kebangsaan**: National schools (Malay medium)
- **jenis_kebangsaan**: National-type schools (Chinese/Tamil medium)

**Sex Categories:**
- **male**: Male students/teachers
- **female**: Female students/teachers
- **both**: Combined total

### D. Project Timeline

| Phase | Duration | Status |
|-------|----------|--------|
| Phase 1: Environment Setup | 2 hours | ✅ Complete |
| Phase 2: Data Ingestion | 4 hours | ✅ Complete |
| Phase 3: Data Transformation | 6 hours | ✅ Complete |
| Phase 4: Dashboard (Future) | TBD | 📋 Planned |

**Total Development Time:** ~12 hours

### E. References

**Data Source:**
- OpenDOSM: https://data.gov.my
- API Documentation: https://developer.data.gov.my

**Technologies:**
- Apache Airflow: https://airflow.apache.org
- dbt: https://docs.getdbt.com
- PostgreSQL: https://www.postgresql.org/docs/

**Architecture:**
- Medallion Architecture: https://www.databricks.com/glossary/medallion-architecture

---

## 📞 Support & Contact

**Project Maintainer:** Data Engineering Team  
**Last Updated:** January 31, 2026  
**Documentation Version:** 1.0

**For Issues:**
- Check troubleshooting section
- Review Airflow logs
- Consult technology documentation

---

**🎉 Congratulations! You now have a complete, production-ready data engineering pipeline for Malaysian education data analysis.**
