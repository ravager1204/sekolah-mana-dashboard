# 🏫 Sekolah Mana? - Malaysian School Performance Dashboard

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.11](https://img.shields.io/badge/python-3.11-blue.svg)](https://www.python.org/downloads/)
[![Airflow 2.8.1](https://img.shields.io/badge/Airflow-2.8.1-green.svg)](https://airflow.apache.org/)
[![dbt 1.11.2](https://img.shields.io/badge/dbt-1.11.2-orange.svg)](https://www.getdbt.com/)

> **End-to-end data engineering pipeline** analyzing Malaysian education system performance at national, state, and district levels.

---

## 📋 Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Data Pipeline](#data-pipeline)
- [Getting Started](#getting-started)
- [Dashboard](#dashboard)
- [Results](#results)

---

## 🎯 Overview

**Sekolah Mana?** (Which School?) is a comprehensive data engineering project that:

- 📊 Analyzes **441 districts** across **16 Malaysian states**
- 📈 Processes **18,374 education records** annually
- 🏆 Ranks districts using **composite performance scoring**
- 📉 Tracks **student-teacher ratios, completion rates, and gender parity**
- 🔄 Automates data ingestion from **OpenDOSM API** with orchestration
- ☁️ Backs up raw data to **AWS S3**
- 📊 Visualizes insights with **Power BI dashboard**

### Business Value

- **For Parents:** Identify best-performing districts for school selection
- **For Educators:** Benchmark against state and national averages
- **For Policy Makers:** Identify districts needing resource allocation
- **For Researchers:** Access cleaned, analytics-ready education data

---

## ✨ Key Features

### Data Engineering
- ✅ **Automated ETL Pipeline** - Airflow orchestration with manual triggers
- ✅ **Medallion Architecture** - Bronze (raw) → Silver (cleaned) → Gold (analytics)
- ✅ **Data Quality** - Comprehensive testing with dbt
- ✅ **Incremental Loading** - Smart change detection and deduplication
- ✅ **Cloud Backup** - Raw data stored in AWS S3

### Analytics
- ✅ **District Rankings** - Composite scoring across 4 dimensions
- ✅ **State KPIs** - Year-over-year growth and performance metrics
- ✅ **National Trends** - Time series with 3-year moving averages
- ✅ **Gender Parity Analysis** - Track male/female representation
- ✅ **Resource Efficiency** - Student-teacher ratios and school density

### Visualization
- ✅ **Interactive Dashboard** - Power BI with drill-through capabilities
- ✅ **Geographic Visualization** - District performance heat maps
- ✅ **Trend Analysis** - Historical charts with forecasting
- ✅ **Filtering** - By state, stage, performance category

---

## 🏗️ Architecture

### System Diagram

```
OpenDOSM API → Airflow DAG 1 (Ingestion) → AWS S3 + PostgreSQL Bronze
                                                ↓
                           Airflow DAG 2 (dbt) → PostgreSQL Silver
                                                ↓
                                         PostgreSQL Gold → Power BI
```

### Medallion Architecture

| Layer | Purpose | Tables | Rows | Transformations |
|-------|---------|--------|------|-----------------|
| **Bronze** | Raw data from API | 4 | ~18,374 | Deduplication only |
| **Silver** | Cleaned & standardized | 4 | ~18,374 | Type casting, standardization |
| **Gold** | Analytics-ready | 4 | ~4,060 | Aggregations, rankings, KPIs |

---

## 🔧 Technology Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| **Orchestration** | Apache Airflow 2.8.1 | Workflow automation |
| **Database** | PostgreSQL 15 | Data warehouse |
| **Transformation** | dbt 1.11.2 | Data modeling |
| **Containerization** | Docker | Environment isolation |
| **Cloud Storage** | AWS S3 | Raw data backup |
| **Visualization** | Power BI | Interactive dashboards |
| **Language** | Python 3.11 | ETL scripting |

---

## 📊 Data Pipeline

### DAG 1: Data Ingestion
1. Check metadata for data changes
2. Download Parquet files from OpenDOSM API
3. Upload to AWS S3 for backup
4. Load into PostgreSQL Bronze tables
5. Update metadata

### DAG 2: Transformations
1. Validate Bronze data quality
2. Run Silver models (cleaning)
3. Run Gold models (analytics)
4. Test data quality
5. Generate documentation

### Data Sources

| Dataset | Records | Frequency |
|---------|---------|-----------|
| Teachers by District | 5,883 | Annual |
| Student Enrollment | 8,427 | Annual |
| Schools Count | 2,993 | Annual |
| Completion Rates | 1,071 | Annual |

**Source:** [OpenDOSM](https://data.gov.my) - Malaysia Department of Statistics

---

## 🚀 Getting Started

### Prerequisites

- Docker Desktop
- 8GB RAM minimum
- AWS Account (optional, for S3)
- Power BI Desktop

### Quick Start

```bash
# 1. Clone repository
git clone https://github.com/yourusername/sekolah-mana-dashboard.git
cd sekolah-mana-dashboard

# 2. Configure environment
cp .env.example .env
# Edit .env with your credentials

# 3. Start services
docker compose up -d

# 4. Initialize database
docker exec -i sekolah_mana_postgres psql -U airflow -d education_dw < sql/create_bronze_tables.sql

# 5. Access Airflow
# http://localhost:8081 (airflow/airflow)
```

### Run Pipeline

1. Trigger `opendosm_education_pipeline` DAG (~3 min)
2. Trigger `dbt_transformation_pipeline` DAG (~5 min)
3. Connect Power BI to `localhost:5432`

---

## 📊 Dashboard

### Power BI Dashboard Features

**6 Key Visualizations:**
1. Top 10 Districts (Bar chart)
2. Performance Distribution (Donut)
3. KPI Cards (4 metrics)
4. State Comparison (Column chart)
5. Enrollment Trend (Line chart)
6. Rankings Table (Interactive)

**Filters:** State, Education Stage, Performance Category

---

## 📈 Results

### Performance

- **Pipeline Time:** 5-8 minutes total
- **Data Volume:** 18,374 → 4,060 records (78% reduction)
- **Coverage:** 441 districts, 16 states

### Key Insights

- **National Avg STR:** 18.5 students per teacher
- **Completion Rate:** 92% average
- **Gender Parity:** 49.2% female (balanced)
- **Growth:** +2.3% YoY enrollment
- **Support Needed:** 53 districts below satisfactory

---

## 📁 Project Structure

```
sekolah-mana-dashboard/
├── airflow/
│   ├── dags/                    # Airflow DAGs
│   └── plugins/                 # Helper functions
├── dbt/
│   └── models/                  # dbt transformations
│       ├── silver/              # Cleaned data
│       └── gold/                # Analytics
├── sql/                         # Database scripts
├── docs/                        # Documentation
├── powerbi/                     # Dashboard templates
└── docker-compose.yml
```

---

## 📄 License

MIT License - see [LICENSE](LICENSE) file

---

## 🙏 Acknowledgments

- **Data Source:** [OpenDOSM](https://data.gov.my) - Department of Statistics Malaysia
- **Tools:** Apache Airflow, dbt, PostgreSQL, Power BI

---

## 📞 Contact

**Project Maintainer:** Wan Fahim  
**Email:** wanahmadfahim828@gmail.com 


---

**⭐ Star this repo if you find it useful!**

*Last Updated: January 31, 2026*