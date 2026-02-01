"""
OpenDOSM Education Data Pipeline - Airflow DAG
===============================================

This DAG orchestrates the extraction, loading, and transformation of Malaysian
education data from OpenDOSM (Department of Statistics Malaysia Open Data Portal).

**Schedule: MANUAL TRIGGER ONLY**
**Reason:** OpenDOSM education data updates annually, not daily

**When to Run:**
- Check OpenDOSM website (https://data.gov.my) for new data releases
- Typically run once or twice per year when new annual data is published
- After running this DAG, trigger 'dbt_transformation_pipeline' to update analytics

Data Sources: OpenDOSM API (data.gov.my)
Datasets: Teachers, Enrollment, Schools, Completion Rates

Author: Data Engineering Team
Created: 2026-01-29
Updated: 2026-01-30 - Changed to manual trigger
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import pandas as pd
import os
import logging

# Import our custom helper functions
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'plugins'))
from opendosm_helper import OpenDOSMClient, download_all_datasets, load_dataset_to_dataframe

# Configure logging
logger = logging.getLogger(__name__)

# ============================================================================
# DAG Configuration
# ============================================================================

# Default arguments for all tasks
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

# DAG definition
dag = DAG(
    dag_id='opendosm_education_pipeline',
    default_args=default_args,
    description='Extract and load Malaysian education data from OpenDOSM (Manual trigger - data updates annually)',
    schedule_interval=None,  # Manual trigger only - data updates annually
    start_date=datetime(2026, 1, 29),
    catchup=False,  # Don't backfill historical runs
    max_active_runs=1,
    tags=['opendosm', 'education', 'etl', 'malaysia'],
)


# ============================================================================
# Configuration Variables
# ============================================================================

# File paths
TEMP_DIR = '/tmp/opendosm'
S3_BUCKET = os.getenv('S3_BUCKET_NAME', 'sekolah-mana-opendosm-data')
S3_PREFIX = 'raw/education'

# Database connection
POSTGRES_CONN_ID = 'postgres_default'

# Datasets to process
DATASETS = [
    'teachers_district',
    'enrolment_school_district',
    'schools_district',
    'completion_school_state',
]


# ============================================================================
# Task Functions
# ============================================================================

def check_for_updates(**context):
    """
    Check if any dataset has new data by comparing file hashes.
    
    This task queries the metadata.dataset_updates table to get the last known
    hash for each dataset, then downloads current data to compare.
    """
    logger.info("🔍 Checking for dataset updates...")
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    client = OpenDOSMClient()
    
    updates_found = []
    
    for dataset_id in DATASETS:
        # Download current file to temp location
        temp_file = f"/tmp/{dataset_id}_check.parquet"
        success, current_hash = client.download_parquet(dataset_id, temp_file)
        
        if not success:
            logger.warning(f"⚠️  Failed to download {dataset_id} for update check")
            continue
        
        # Get last known hash from metadata table
        query = f"""
            SELECT data_hash 
            FROM metadata.dataset_updates 
            WHERE dataset_id = '{dataset_id}'
        """
        
        result = pg_hook.get_first(query)
        last_hash = result[0] if result else None
        
        # Compare hashes
        if last_hash is None:
            logger.info(f"🆕 {dataset_id}: First time ingestion")
            updates_found.append(dataset_id)
        elif current_hash != last_hash:
            logger.info(f"✅ {dataset_id}: New data detected")
            logger.info(f"   Old hash: {last_hash[:8]}...")
            logger.info(f"   New hash: {current_hash[:8]}...")
            updates_found.append(dataset_id)
        else:
            logger.info(f"⏭️  {dataset_id}: No changes detected")
        
        # Clean up temp file
        if os.path.exists(temp_file):
            os.remove(temp_file)
    
    # Push list of datasets to update to XCom
    context['task_instance'].xcom_push(key='datasets_to_update', value=updates_found)
    
    logger.info(f"📊 Summary: {len(updates_found)}/{len(DATASETS)} datasets have updates")
    
    return len(updates_found) > 0


def download_datasets(**context):
    """
    Download all datasets from OpenDOSM API.
    
    Downloads Parquet files from OpenDOSM storage to local temp directory.
    Only processes datasets that have updates (from previous task).
    """
    logger.info("📥 Starting dataset downloads...")
    
    # Get list of datasets to update from previous task
    datasets_to_update = context['task_instance'].xcom_pull(
        task_ids='check_updates',
        key='datasets_to_update'
    )
    
    if not datasets_to_update:
        logger.info("⏭️  No datasets to update, skipping download")
        return
    
    client = OpenDOSMClient()
    download_results = {}
    
    # Create temp directory
    os.makedirs(TEMP_DIR, exist_ok=True)
    
    for dataset_id in datasets_to_update:
        output_path = os.path.join(TEMP_DIR, f"{dataset_id}.parquet")
        
        logger.info(f"📥 Downloading {dataset_id}...")
        success, file_hash = client.download_parquet(dataset_id, output_path)
        
        if success:
            file_size = os.path.getsize(output_path)
            download_results[dataset_id] = {
                'success': True,
                'file_path': output_path,
                'file_hash': file_hash,
                'file_size': file_size,
                'timestamp': datetime.now().isoformat()
            }
            logger.info(f"   ✅ Success: {file_size:,} bytes")
        else:
            download_results[dataset_id] = {
                'success': False,
                'error': 'Download failed'
            }
            logger.error(f"   ❌ Failed to download {dataset_id}")
    
    # Push download results to XCom
    context['task_instance'].xcom_push(key='download_results', value=download_results)
    
    successful_downloads = sum(1 for r in download_results.values() if r['success'])
    logger.info(f"📊 Downloaded {successful_downloads}/{len(datasets_to_update)} datasets successfully")


def upload_to_s3(**context):
    """
    Upload downloaded Parquet files to AWS S3 data lake.
    
    Files are organized by date: s3://bucket/raw/education/YYYY-MM-DD/dataset_name.parquet
    """
    logger.info("☁️  Uploading files to S3...")
    
    # Check if S3 storage is enabled
    if os.getenv('ENABLE_S3_STORAGE', 'true').lower() != 'true':
        logger.info("⏭️  S3 storage is disabled, skipping upload")
        return
    
    # Get download results from previous task
    download_results = context['task_instance'].xcom_pull(
        task_ids='download_datasets',
        key='download_results'
    )
    
    if not download_results:
        logger.info("⏭️  No files to upload")
        return
    
    s3_hook = S3Hook(aws_conn_id='aws_default')
    execution_date = context['ds']  # YYYY-MM-DD format
    
    upload_results = {}
    
    for dataset_id, result in download_results.items():
        if not result['success']:
            continue
        
        file_path = result['file_path']
        s3_key = f"{S3_PREFIX}/{execution_date}/{dataset_id}.parquet"
        
        logger.info(f"☁️  Uploading {dataset_id} to s3://{S3_BUCKET}/{s3_key}")
        
        try:
            s3_hook.load_file(
                filename=file_path,
                key=s3_key,
                bucket_name=S3_BUCKET,
                replace=True
            )
            
            upload_results[dataset_id] = {
                'success': True,
                's3_path': f"s3://{S3_BUCKET}/{s3_key}"
            }
            logger.info(f"   ✅ Uploaded successfully")
            
        except Exception as e:
            upload_results[dataset_id] = {
                'success': False,
                'error': str(e)
            }
            logger.error(f"   ❌ Upload failed: {str(e)}")
    
    # Push upload results to XCom
    context['task_instance'].xcom_push(key='upload_results', value=upload_results)
    
    successful_uploads = sum(1 for r in upload_results.values() if r['success'])
    logger.info(f"📊 Uploaded {successful_uploads}/{len(download_results)} files to S3")


def load_to_bronze(**context):
    """
    Load downloaded Parquet files into PostgreSQL Bronze tables.
    
    This performs a TRUNCATE and INSERT (full refresh) for each dataset.
    """
    logger.info("💾 Loading data to Bronze tables...")
    
    # Get download results
    download_results = context['task_instance'].xcom_pull(
        task_ids='download_datasets',
        key='download_results'
    )
    
    if not download_results:
        logger.info("⏭️  No data to load")
        return
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    engine = pg_hook.get_sqlalchemy_engine()
    
    # Mapping of dataset_id to table name
    table_mapping = {
        'teachers_district': 'bronze.teachers_district_raw',
        'enrolment_school_district': 'bronze.enrolment_school_district_raw',
        'schools_district': 'bronze.schools_district_raw',
        'completion_school_state': 'bronze.completion_school_state_raw',
    }
    
    load_results = {}
    
    for dataset_id, result in download_results.items():
        if not result['success']:
            continue
        
        file_path = result['file_path']
        table_name = table_mapping.get(dataset_id)
        
        if not table_name:
            logger.warning(f"⚠️  No table mapping for {dataset_id}")
            continue
        
        logger.info(f"💾 Loading {dataset_id} to {table_name}...")
        
        try:
            # Read Parquet file
            df = load_dataset_to_dataframe(dataset_id, file_path)
            
            if df is None:
                raise Exception("Failed to load DataFrame")
            
            # Define primary key columns for each dataset
            pk_columns = {
                'teachers_district': ['date', 'state', 'district', 'stage', 'sex'],
                'enrolment_school_district': ['date', 'state', 'district', 'stage', 'sex'],
                'schools_district': ['date', 'state', 'district', 'stage', 'type'],
                'completion_school_state': ['date', 'state', 'stage', 'sex'],
            }
            
            # Remove duplicates based on primary key
            if dataset_id in pk_columns:
                original_count = len(df)
                df = df.drop_duplicates(subset=pk_columns[dataset_id], keep='first')
                deduplicated_count = len(df)
                if original_count != deduplicated_count:
                    logger.warning(f"   ⚠️  Removed {original_count - deduplicated_count} duplicate rows")
            
            # TRUNCATE existing data (full refresh)
            schema, table = table_name.split('.')
            pg_hook.run(f"TRUNCATE TABLE {table_name}")
            logger.info(f"   🗑️  Truncated existing data")
            
            # Insert new data
            df.to_sql(
                name=table,
                con=engine,
                schema=schema,
                if_exists='append',
                index=False,
                method='multi',
                chunksize=1000
            )
            
            row_count = len(df)
            load_results[dataset_id] = {
                'success': True,
                'rows_loaded': row_count,
                'table_name': table_name
            }
            
            logger.info(f"   ✅ Loaded {row_count:,} rows")
            
        except Exception as e:
            load_results[dataset_id] = {
                'success': False,
                'error': str(e)
            }
            logger.error(f"   ❌ Failed to load: {str(e)}")
    
    # Push load results to XCom
    context['task_instance'].xcom_push(key='load_results', value=load_results)
    
    successful_loads = sum(1 for r in load_results.values() if r['success'])
    total_rows = sum(r.get('rows_loaded', 0) for r in load_results.values() if r['success'])
    
    logger.info(f"📊 Loaded {successful_loads}/{len(download_results)} datasets")
    logger.info(f"📊 Total rows inserted: {total_rows:,}")


def update_metadata(**context):
    """
    Update metadata.dataset_updates table with latest ingestion information.
    
    Records the timestamp, hash, row count, and S3 path for each dataset.
    """
    logger.info("📝 Updating metadata...")
    
    # Get results from previous tasks
    download_results = context['task_instance'].xcom_pull(
        task_ids='download_datasets',
        key='download_results'
    )
    upload_results = context['task_instance'].xcom_pull(
        task_ids='upload_to_s3',
        key='upload_results'
    ) or {}
    load_results = context['task_instance'].xcom_pull(
        task_ids='load_to_bronze',
        key='load_results'
    )
    
    if not load_results:
        logger.info("⏭️  No metadata to update")
        return
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    for dataset_id, load_result in load_results.items():
        if not load_result['success']:
            continue
        
        download_info = download_results.get(dataset_id, {})
        upload_info = upload_results.get(dataset_id, {})
        
        file_hash = download_info.get('file_hash')
        row_count = load_result.get('rows_loaded', 0)
        file_size = download_info.get('file_size', 0)
        s3_path = upload_info.get('s3_path')
        
        # Upsert into metadata table
        sql = f"""
            INSERT INTO metadata.dataset_updates 
                (dataset_id, last_updated, data_hash, row_count, file_size_bytes, s3_path, ingestion_status)
            VALUES 
                ('{dataset_id}', NOW(), '{file_hash}', {row_count}, {file_size}, 
                 {f"'{s3_path}'" if s3_path else 'NULL'}, 'success')
            ON CONFLICT (dataset_id) 
            DO UPDATE SET
                last_updated = NOW(),
                data_hash = '{file_hash}',
                row_count = {row_count},
                file_size_bytes = {file_size},
                s3_path = {f"'{s3_path}'" if s3_path else 'NULL'},
                ingestion_status = 'success',
                updated_at = NOW()
        """
        
        pg_hook.run(sql)
        logger.info(f"   ✅ Updated metadata for {dataset_id}")
    
    logger.info("📝 Metadata update complete")


def cleanup_temp_files(**context):
    """
    Clean up temporary files from /tmp directory.
    """
    logger.info("🧹 Cleaning up temporary files...")
    
    try:
        if os.path.exists(TEMP_DIR):
            import shutil
            shutil.rmtree(TEMP_DIR)
            logger.info(f"   ✅ Removed {TEMP_DIR}")
    except Exception as e:
        logger.warning(f"   ⚠️  Failed to clean up: {str(e)}")


# ============================================================================
# Task Definitions
# ============================================================================

# Task 1: Check for dataset updates
check_updates_task = PythonOperator(
    task_id='check_updates',
    python_callable=check_for_updates,
    dag=dag,
)

# Task 2: Download datasets from OpenDOSM
download_task = PythonOperator(
    task_id='download_datasets',
    python_callable=download_datasets,
    dag=dag,
)

# Task 3: Upload to S3 (optional, based on env var)
upload_s3_task = PythonOperator(
    task_id='upload_to_s3',
    python_callable=upload_to_s3,
    dag=dag,
)

# Task 4: Load data to Bronze tables
load_bronze_task = PythonOperator(
    task_id='load_to_bronze',
    python_callable=load_to_bronze,
    dag=dag,
)

# Task 5: Update metadata table
update_metadata_task = PythonOperator(
    task_id='update_metadata',
    python_callable=update_metadata,
    dag=dag,
)

# Task 6: Cleanup temporary files
cleanup_task = PythonOperator(
    task_id='cleanup',
    python_callable=cleanup_temp_files,
    trigger_rule='all_done',  # Run even if previous tasks fail
    dag=dag,
)

# ============================================================================
# Task Dependencies
# ============================================================================

# Define the pipeline flow
check_updates_task >> download_task >> upload_s3_task >> load_bronze_task >> update_metadata_task >> cleanup_task

# ============================================================================
# Documentation
# ============================================================================

dag.doc_md = """
# OpenDOSM Education Data Pipeline

## Purpose
This DAG extracts Malaysian education data from OpenDOSM (Department of Statistics Malaysia) 
and loads it into our Bronze layer for further processing.

## Data Sources
- **Teachers**: Number of teachers in government schools by district
- **Enrollment**: Student enrollment by district
- **Schools**: Number of schools by district  
- **Completion**: School completion rates by state

## Pipeline Steps
1. **Check Updates**: Compare file hashes to detect new data
2. **Download**: Fetch Parquet files from OpenDOSM storage
3. **Upload S3**: Store in data lake (optional)
4. **Load Bronze**: Insert into PostgreSQL Bronze tables
5. **Update Metadata**: Track ingestion history
6. **Cleanup**: Remove temporary files

## Schedule
Runs daily at 2:00 AM MYT

## Monitoring
Check `metadata.dataset_updates` table for ingestion status.

## Error Handling
- Retries: 2 attempts with 5-minute delay
- Email notifications on failure
- Cleanup runs even if pipeline fails
"""