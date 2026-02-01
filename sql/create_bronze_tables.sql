-- ============================================================================
-- Bronze Layer Table Schemas
-- ============================================================================
-- Purpose: Create tables to store raw data from OpenDOSM API
-- Layer: Bronze (Raw data with minimal transformation)
-- Database: education_dw
-- Schema: bronze
-- ============================================================================

-- Connect to education_dw database
\c education_dw;

-- ============================================================================
-- Table 1: Teachers by District (Raw)
-- ============================================================================
-- Source: https://storage.data.gov.my/education/teachers_district.parquet
-- Update Frequency: Annual
-- Description: Number of teachers in primary and secondary government schools

DROP TABLE IF EXISTS bronze.teachers_district_raw CASCADE;

CREATE TABLE bronze.teachers_district_raw (
    -- Original columns from OpenDOSM (unchanged)
    date DATE NOT NULL,
    state VARCHAR(100) NOT NULL,
    district VARCHAR(100) NOT NULL,
    stage VARCHAR(20) NOT NULL,              -- 'primary' or 'secondary'
    sex VARCHAR(10) NOT NULL,                 -- 'male', 'female', or 'both'
    teachers INTEGER NOT NULL,
    
    -- Metadata columns (added by pipeline)
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(500),
    data_hash VARCHAR(64),
    
    -- Constraints
    CONSTRAINT pk_teachers_raw PRIMARY KEY (date, state, district, stage, sex),
    CONSTRAINT chk_teachers_sex CHECK (sex IN ('male', 'female', 'both')),
    CONSTRAINT chk_teachers_positive CHECK (teachers >= 0)
);

-- Indexes for query performance
CREATE INDEX idx_teachers_date ON bronze.teachers_district_raw(date);
CREATE INDEX idx_teachers_state ON bronze.teachers_district_raw(state);
CREATE INDEX idx_teachers_district ON bronze.teachers_district_raw(district);

-- Table comments
COMMENT ON TABLE bronze.teachers_district_raw IS 'Raw data: Teachers in government schools by district from OpenDOSM';
COMMENT ON COLUMN bronze.teachers_district_raw.date IS 'Date in YYYY-MM-DD format (annual frequency, MM-DD set to 01-01)';
COMMENT ON COLUMN bronze.teachers_district_raw.state IS 'One of 16 Malaysian states, or "Malaysia" for national-level data';
COMMENT ON COLUMN bronze.teachers_district_raw.district IS 'Administrative district, or "All Districts" for state-level data';
COMMENT ON COLUMN bronze.teachers_district_raw.ingestion_timestamp IS 'When this record was ingested into the database';


-- ============================================================================
-- Table 2: School Enrollment by District (Raw)
-- ============================================================================
-- Source: https://storage.data.gov.my/education/enrolment_school_district.parquet
-- Update Frequency: Annual
-- Description: Number of students enrolled in government schools by district

DROP TABLE IF EXISTS bronze.enrolment_school_district_raw CASCADE;

CREATE TABLE bronze.enrolment_school_district_raw (
    -- Original columns from OpenDOSM
    date DATE NOT NULL,
    state VARCHAR(100) NOT NULL,
    district VARCHAR(100) NOT NULL,
    stage VARCHAR(20) NOT NULL,              -- 'primary' or 'secondary'
    sex VARCHAR(10) NOT NULL,                 -- 'male', 'female', or 'both'
    students INTEGER NOT NULL,
    
    -- Metadata columns
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(500),
    data_hash VARCHAR(64),
    
    -- Constraints
    CONSTRAINT pk_enrolment_raw PRIMARY KEY (date, state, district, stage, sex),
    CONSTRAINT chk_enrolment_sex CHECK (sex IN ('male', 'female', 'both')),
    CONSTRAINT chk_students_positive CHECK (students >= 0)
);

-- Indexes
CREATE INDEX idx_enrolment_date ON bronze.enrolment_school_district_raw(date);
CREATE INDEX idx_enrolment_state ON bronze.enrolment_school_district_raw(state);
CREATE INDEX idx_enrolment_district ON bronze.enrolment_school_district_raw(district);

-- Comments
COMMENT ON TABLE bronze.enrolment_school_district_raw IS 'Raw data: Student enrollment in government schools by district from OpenDOSM';
COMMENT ON COLUMN bronze.enrolment_school_district_raw.students IS 'Total number of students enrolled';


-- ============================================================================
-- Table 3: Schools by District (Raw)
-- ============================================================================
-- Source: https://storage.data.gov.my/education/schools_district.parquet
-- Update Frequency: Annual
-- Description: Number of government schools by district

DROP TABLE IF EXISTS bronze.schools_district_raw CASCADE;

CREATE TABLE bronze.schools_district_raw (
    -- Original columns from OpenDOSM
    date DATE NOT NULL,
    state VARCHAR(100) NOT NULL,
    district VARCHAR(100) NOT NULL,
    stage VARCHAR(20) NOT NULL,              -- 'primary', 'secondary', 'preschool'
    type VARCHAR(50) NOT NULL,                -- school type (e.g., 'kebangsaan', 'jenis_kebangsaan', etc.)
    schools INTEGER NOT NULL,
    
    -- Metadata columns
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(500),
    data_hash VARCHAR(64),
    
    -- Constraints
    CONSTRAINT pk_schools_raw PRIMARY KEY (date, state, district, stage, type),
    CONSTRAINT chk_schools_positive CHECK (schools >= 0)
);

-- Indexes
CREATE INDEX idx_schools_date ON bronze.schools_district_raw(date);
CREATE INDEX idx_schools_state ON bronze.schools_district_raw(state);
CREATE INDEX idx_schools_district ON bronze.schools_district_raw(district);

-- Comments
COMMENT ON TABLE bronze.schools_district_raw IS 'Raw data: Number of government schools by district from OpenDOSM';
COMMENT ON COLUMN bronze.schools_district_raw.schools IS 'Total number of schools';


-- ============================================================================
-- Table 4: School Completion Rates by State (Raw)
-- ============================================================================
-- Source: https://storage.data.gov.my/education/completion_school_state.parquet
-- Update Frequency: Annual
-- Description: School completion rates by state and education level

DROP TABLE IF EXISTS bronze.completion_school_state_raw CASCADE;

CREATE TABLE bronze.completion_school_state_raw (
    -- Original columns from OpenDOSM
    date DATE NOT NULL,
    state VARCHAR(100) NOT NULL,
    stage VARCHAR(50) NOT NULL,              -- 'primary', 'lower_secondary', 'upper_secondary'
    sex VARCHAR(10) NOT NULL,                 -- 'male', 'female', or 'both'
    completion NUMERIC(5, 2),                 -- Completion rate as percentage (0-100)
    
    -- Metadata columns
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(500),
    data_hash VARCHAR(64),
    
    -- Constraints
    CONSTRAINT pk_completion_raw PRIMARY KEY (date, state, stage, sex),
    CONSTRAINT chk_completion_sex CHECK (sex IN ('male', 'female', 'both'))
);

-- Indexes
CREATE INDEX idx_completion_date ON bronze.completion_school_state_raw(date);
CREATE INDEX idx_completion_state ON bronze.completion_school_state_raw(state);

-- Comments
COMMENT ON TABLE bronze.completion_school_state_raw IS 'Raw data: School completion rates by state from OpenDOSM';
COMMENT ON COLUMN bronze.completion_school_state_raw.completion IS 'Completion rate as percentage (0-100)';


-- ============================================================================
-- Helper Views for Data Quality Monitoring
-- ============================================================================

-- View: Latest ingestion timestamp for each dataset
CREATE OR REPLACE VIEW bronze.v_latest_ingestion AS
SELECT 
    'teachers_district' AS dataset,
    MAX(ingestion_timestamp) AS last_ingested,
    COUNT(*) AS row_count
FROM bronze.teachers_district_raw
UNION ALL
SELECT 
    'enrolment_school_district' AS dataset,
    MAX(ingestion_timestamp) AS last_ingested,
    COUNT(*) AS row_count
FROM bronze.enrolment_school_district_raw
UNION ALL
SELECT 
    'schools_district' AS dataset,
    MAX(ingestion_timestamp) AS last_ingested,
    COUNT(*) AS row_count
FROM bronze.schools_district_raw
UNION ALL
SELECT 
    'completion_school_state' AS dataset,
    MAX(ingestion_timestamp) AS last_ingested,
    COUNT(*) AS row_count
FROM bronze.completion_school_state_raw;

COMMENT ON VIEW bronze.v_latest_ingestion IS 'Monitor when each dataset was last updated';


-- View: Data coverage by year
CREATE OR REPLACE VIEW bronze.v_data_coverage AS
SELECT 
    EXTRACT(YEAR FROM date) AS year,
    COUNT(DISTINCT state) AS states_count,
    COUNT(DISTINCT district) AS districts_count,
    'teachers' AS dataset
FROM bronze.teachers_district_raw
GROUP BY EXTRACT(YEAR FROM date)
UNION ALL
SELECT 
    EXTRACT(YEAR FROM date) AS year,
    COUNT(DISTINCT state) AS states_count,
    COUNT(DISTINCT district) AS districts_count,
    'enrollment' AS dataset
FROM bronze.enrolment_school_district_raw
GROUP BY EXTRACT(YEAR FROM date)
UNION ALL
SELECT 
    EXTRACT(YEAR FROM date) AS year,
    COUNT(DISTINCT state) AS states_count,
    COUNT(DISTINCT district) AS districts_count,
    'schools' AS dataset
FROM bronze.schools_district_raw
GROUP BY EXTRACT(YEAR FROM date)
ORDER BY dataset, year;

COMMENT ON VIEW bronze.v_data_coverage IS 'Check data coverage by year and dataset';


-- ============================================================================
-- Grant Permissions
-- ============================================================================

-- Grant read/write access to airflow user
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA bronze TO airflow;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA bronze TO airflow;
GRANT ALL PRIVILEGES ON ALL FUNCTIONS IN SCHEMA bronze TO airflow;

-- ============================================================================
-- Validation Queries (for testing)
-- ============================================================================

-- Uncomment these to test after data is loaded:

-- -- Check row counts
-- SELECT 'teachers' AS table_name, COUNT(*) AS row_count FROM bronze.teachers_district_raw
-- UNION ALL
-- SELECT 'enrollment', COUNT(*) FROM bronze.enrolment_school_district_raw
-- UNION ALL
-- SELECT 'schools', COUNT(*) FROM bronze.schools_district_raw
-- UNION ALL
-- SELECT 'completion', COUNT(*) FROM bronze.completion_school_state_raw;

-- -- Check latest ingestion
-- SELECT * FROM bronze.v_latest_ingestion;

-- -- Check data coverage
-- SELECT * FROM bronze.v_data_coverage ORDER BY dataset, year;

-- ============================================================================
-- End of Bronze Layer Schema Creation
-- ============================================================================

\echo 'Bronze layer tables created successfully!'
\echo 'Tables created:'
\echo '  - bronze.teachers_district_raw'
\echo '  - bronze.enrolment_school_district_raw'
\echo '  - bronze.schools_district_raw'
\echo '  - bronze.completion_school_state_raw'
\echo ''
\echo 'Views created:'
\echo '  - bronze.v_latest_ingestion'
\echo '  - bronze.v_data_coverage'