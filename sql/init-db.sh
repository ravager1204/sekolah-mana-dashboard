#!/bin/bash
set -e

# This script creates the education data warehouse database
# and sets up the necessary schemas for the medallion architecture

echo "Creating education_dw database..."

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    -- Create the education data warehouse database
    CREATE DATABASE education_dw;
    
    -- Grant privileges
    GRANT ALL PRIVILEGES ON DATABASE education_dw TO $POSTGRES_USER;
EOSQL

echo "Setting up schemas in education_dw..."

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "education_dw" <<-EOSQL
    -- Create schemas for medallion architecture
    CREATE SCHEMA IF NOT EXISTS bronze;
    CREATE SCHEMA IF NOT EXISTS silver;
    CREATE SCHEMA IF NOT EXISTS gold;
    CREATE SCHEMA IF NOT EXISTS metadata;
    
    -- Grant permissions
    GRANT ALL ON SCHEMA bronze TO $POSTGRES_USER;
    GRANT ALL ON SCHEMA silver TO $POSTGRES_USER;
    GRANT ALL ON SCHEMA gold TO $POSTGRES_USER;
    GRANT ALL ON SCHEMA metadata TO $POSTGRES_USER;
    
    -- Create metadata table to track dataset updates
    CREATE TABLE metadata.dataset_updates (
        dataset_id VARCHAR(100) PRIMARY KEY,
        last_updated TIMESTAMP NOT NULL,
        data_hash VARCHAR(64),
        row_count INTEGER,
        file_size_bytes BIGINT,
        s3_path VARCHAR(500),
        ingestion_status VARCHAR(20) DEFAULT 'success',
        error_message TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    
    -- Create index on last_updated for quick lookups
    CREATE INDEX idx_dataset_updates_last_updated ON metadata.dataset_updates(last_updated);
    
    -- Create audit log table
    CREATE TABLE metadata.pipeline_logs (
        log_id SERIAL PRIMARY KEY,
        dag_id VARCHAR(100),
        task_id VARCHAR(100),
        execution_date TIMESTAMP,
        log_level VARCHAR(20),
        message TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    
    COMMENT ON DATABASE education_dw IS 'Malaysian Education Data Warehouse - OpenDOSM Data';
    COMMENT ON SCHEMA bronze IS 'Raw data from OpenDOSM API - no transformations';
    COMMENT ON SCHEMA silver IS 'Cleaned and validated data - dbt models';
    COMMENT ON SCHEMA gold IS 'Analytics-ready aggregations - dbt models';
    COMMENT ON SCHEMA metadata IS 'Pipeline metadata and audit logs';
EOSQL

echo "education_dw database and schemas created successfully!"