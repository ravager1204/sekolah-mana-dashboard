{{
    config(
        materialized='table',
        schema='silver',
        tags=['silver', 'enrollment']
    )
}}

/*
Silver Layer: Enrollment
========================
Cleaned and standardized student enrollment data

Transformations:
- Standardize state names
- Add year column
- Filter out null/invalid data
- Standardize stage names
*/

WITH source_data AS (
    SELECT
        date,
        state,
        district,
        stage,
        sex,
        students,
        ingestion_timestamp
    FROM {{ source('bronze', 'enrolment_school_district_raw') }}
),

cleaned_data AS (
    SELECT
        -- Date dimensions
        date,
        EXTRACT(YEAR FROM date) AS year,
        
        -- Geographic dimensions
        TRIM(state) AS state,
        TRIM(district) AS district,
        
        -- Categorical dimensions
        LOWER(TRIM(stage)) AS stage,
        LOWER(TRIM(sex)) AS sex,
        
        -- Metrics
        students,
        
        -- Metadata
        ingestion_timestamp,
        CURRENT_TIMESTAMP AS transformed_at
        
    FROM source_data
    WHERE 
        -- Data quality filters
        students >= 0
        AND date IS NOT NULL
        AND state IS NOT NULL
        AND district IS NOT NULL
        AND stage IS NOT NULL
        AND sex IS NOT NULL
),

final AS (
    SELECT
        -- Generate surrogate key
        {{ dbt_utils.generate_surrogate_key(['date', 'state', 'district', 'stage', 'sex']) }} AS enrollment_key,
        
        -- All columns
        *,
        
        -- Add flags for filtering
        CASE WHEN district = 'All Districts' THEN TRUE ELSE FALSE END AS is_state_level,
        CASE WHEN state = 'Malaysia' THEN TRUE ELSE FALSE END AS is_national_level
        
    FROM cleaned_data
)

SELECT * FROM final
