"""
dbt Transformation Pipeline - Airflow DAG
==========================================

This DAG orchestrates dbt transformations for the Sekolah Mana? project.
Runs dbt models to transform data from Bronze → Silver → Gold layers.

**Schedule: MANUAL TRIGGER ONLY**
**Reason:** Run after 'opendosm_education_pipeline' completes (manual trigger)

**When to Run:**
- Immediately after running 'opendosm_education_pipeline'
- After new annual data has been ingested into Bronze tables
- Can also be triggered if you modify dbt models and want to rebuild analytics

**What It Does:**
1. Validates Bronze layer has data
2. Creates Silver/Gold schemas if needed
3. Installs dbt packages
4. Runs Silver layer transformations (cleaned data)
5. Runs Gold layer transformations (analytics & rankings)
6. Tests data quality
7. Generates documentation

Author: Data Engineering Team
Created: 2026-01-29
Updated: 2026-01-30 - Changed to manual trigger, fixed schema names
"""

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import logging

logger = logging.getLogger(__name__)

# ============================================================================
# DAG Configuration
# ============================================================================

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email': ['admin@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=1),
}

# DAG configuration: Manual trigger only
# Run this AFTER 'opendosm_education_pipeline' completes
dag = DAG(
    'dbt_transformation_pipeline',
    default_args=default_args,
    description='Transform education data: Bronze → Silver → Gold (Manual trigger after data ingestion)',
    schedule_interval=None,  # Manual trigger only - run after opendosm pipeline
    start_date=datetime(2026, 1, 29),
    catchup=False,
    tags=['dbt', 'transformation', 'education'],
    max_active_runs=1,
)

# ============================================================================
# Configuration
# ============================================================================

DBT_PROJECT_DIR = '/opt/airflow/dbt'
POSTGRES_CONN_ID = 'postgres_default'

# ============================================================================
# Helper Functions
# ============================================================================

def check_bronze_data(**context):
    """
    Check if Bronze layer has data before running transformations.
    """
    logger.info("🔍 Checking Bronze layer data...")
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    # Check row counts in Bronze tables
    tables = [
        'bronze.teachers_district_raw',
        'bronze.enrolment_school_district_raw',
        'bronze.schools_district_raw',
        'bronze.completion_school_state_raw'
    ]
    
    total_rows = 0
    for table in tables:
        result = pg_hook.get_first(f"SELECT COUNT(*) FROM {table}")
        row_count = result[0] if result else 0
        total_rows += row_count
        logger.info(f"   {table}: {row_count:,} rows")
    
    if total_rows == 0:
        raise ValueError("❌ Bronze layer has no data! Cannot run transformations.")
    
    logger.info(f"✅ Bronze layer has {total_rows:,} total rows")
    return total_rows


def log_model_results(**context):
    """
    Log the results of dbt transformation.
    """
    logger.info("📊 Checking transformation results...")
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    # Check Silver layer (tables are created in public_silver schema)
    silver_tables = [
        'public_silver.teachers',
        'public_silver.enrollment',
        'public_silver.schools',
        'public_silver.completion'
    ]
    
    logger.info("📊 Silver Layer:")
    silver_total = 0
    for table in silver_tables:
        result = pg_hook.get_first(f"SELECT COUNT(*) FROM {table}")
        row_count = result[0] if result else 0
        silver_total += row_count
        logger.info(f"   {table}: {row_count:,} rows")
    
    # Check Gold layer (tables are created in public_gold schema)
    gold_tables = [
        'public_gold.district_metrics',
        'public_gold.state_kpis',
        'public_gold.national_trends',
        'public_gold.district_rankings'
    ]
    
    logger.info("📊 Gold Layer:")
    gold_total = 0
    for table in gold_tables:
        result = pg_hook.get_first(f"SELECT COUNT(*) FROM {table}")
        row_count = result[0] if result else 0
        gold_total += row_count
        logger.info(f"   {table}: {row_count:,} rows")
    
    logger.info(f"✅ Silver: {silver_total:,} rows, Gold: {gold_total:,} rows")

# ============================================================================
# Tasks
# ============================================================================

# Task 1: Check Bronze layer has data
check_bronze = PythonOperator(
    task_id='check_bronze_data',
    python_callable=check_bronze_data,
    dag=dag,
)

# Task 2: Create Silver and Gold schemas if they don't exist
create_schemas = PostgresOperator(
    task_id='create_schemas',
    postgres_conn_id=POSTGRES_CONN_ID,
    sql="""
        CREATE SCHEMA IF NOT EXISTS silver;
        CREATE SCHEMA IF NOT EXISTS gold;
        GRANT ALL PRIVILEGES ON SCHEMA silver TO airflow;
        GRANT ALL PRIVILEGES ON SCHEMA gold TO airflow;
    """,
    dag=dag,
)

# Task 4: Install dbt packages
install_dbt_packages = BashOperator(
    task_id='install_dbt_packages',
    bash_command=f'cd {DBT_PROJECT_DIR} && dbt deps --profiles-dir . --project-dir .',
    dag=dag,
)

# Task 5: Run dbt debug to verify connection
dbt_debug = BashOperator(
    task_id='dbt_debug',
    bash_command=f'cd {DBT_PROJECT_DIR} && dbt debug --profiles-dir . --project-dir .',
    dag=dag,
)

# Task 6: Run dbt source freshness check
dbt_source_freshness = BashOperator(
    task_id='dbt_source_freshness',
    bash_command=f'cd {DBT_PROJECT_DIR} && dbt source freshness --profiles-dir . --project-dir .',
    dag=dag,
)

# Task 7: Run Silver layer models
run_silver_models = BashOperator(
    task_id='run_silver_models',
    bash_command=f'cd {DBT_PROJECT_DIR} && dbt run --profiles-dir . --project-dir . --select tag:silver',
    dag=dag,
)

# Task 8: Test Silver layer models
test_silver_models = BashOperator(
    task_id='test_silver_models',
    bash_command=f'cd {DBT_PROJECT_DIR} && dbt test --profiles-dir . --project-dir . --select tag:silver',
    dag=dag,
)

# Task 9: Run Gold layer models
run_gold_models = BashOperator(
    task_id='run_gold_models',
    bash_command=f'cd {DBT_PROJECT_DIR} && dbt run --profiles-dir . --project-dir . --select tag:gold',
    dag=dag,
)

# Task 10: Test Gold layer models
test_gold_models = BashOperator(
    task_id='test_gold_models',
    bash_command=f'cd {DBT_PROJECT_DIR} && dbt test --profiles-dir . --project-dir . --select tag:gold',
    dag=dag,
)

# Task 11: Generate dbt documentation
generate_docs = BashOperator(
    task_id='generate_dbt_docs',
    bash_command=f'cd {DBT_PROJECT_DIR} && dbt docs generate --profiles-dir . --project-dir .',
    dag=dag,
)

# Task 12: Log transformation results
log_results = PythonOperator(
    task_id='log_transformation_results',
    python_callable=log_model_results,
    dag=dag,
)

# ============================================================================
# Task Dependencies
# ============================================================================

# Pipeline flow (Manual trigger - no wait for ingestion):
# 1. Check Bronze → Create schemas → Install packages
# 2. Debug connection → Check source freshness
# 3. Run Silver models → Test Silver models
# 4. Run Gold models → Test Gold models
# 5. Generate docs → Log results

check_bronze >> create_schemas >> install_dbt_packages
install_dbt_packages >> dbt_debug >> dbt_source_freshness
dbt_source_freshness >> run_silver_models >> test_silver_models
test_silver_models >> run_gold_models >> test_gold_models
test_gold_models >> generate_docs >> log_results