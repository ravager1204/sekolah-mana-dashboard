{{
    config(
        materialized='table',
        schema='silver',
        tags=['silver', 'completion']
    )
}}

/*
Silver Layer: Completion Rates
===============================
Cleaned and standardized school completion rate data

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
        stage,
        sex,
        completion,
        ingestion_timestamp
    FROM {{ source('bronze', 'completion_school_state_raw') }}
),

cleaned_data AS (
    SELECT
        -- Date dimensions
        date,
        EXTRACT(YEAR FROM date) AS year,
        
        -- Geographic dimensions
        TRIM(state) AS state,
        
        -- Categorical dimensions
        LOWER(TRIM(stage)) AS stage,
        LOWER(TRIM(sex)) AS sex,
        
        -- Metrics
        completion AS completion_rate,
        
        -- Metadata
        ingestion_timestamp,
        CURRENT_TIMESTAMP AS transformed_at
        
    FROM source_data
    WHERE 
        -- Data quality filters
        date IS NOT NULL
        AND state IS NOT NULL
        AND stage IS NOT NULL
        AND sex IS NOT NULL
),

final AS (
    SELECT
        -- Generate surrogate key
        {{ dbt_utils.generate_surrogate_key(['date', 'state', 'stage', 'sex']) }} AS completion_key,
        
        -- All columns
        *,
        
        -- Add flags for filtering
        CASE WHEN state = 'Malaysia' THEN TRUE ELSE FALSE END AS is_national_level,
        
        -- Add performance categories
        CASE
            WHEN completion_rate >= 95 THEN 'Excellent'
            WHEN completion_rate >= 90 THEN 'Good'
            WHEN completion_rate >= 85 THEN 'Satisfactory'
            WHEN completion_rate >= 80 THEN 'Needs Improvement'
            ELSE 'Critical'
        END AS performance_category
        
    FROM cleaned_data
)

SELECT * FROM final
