{{
    config(
        materialized='table',
        schema='gold',
        tags=['gold', 'district_metrics']
    )
}}

/*
Gold Layer: District Education Metrics
=======================================
Comprehensive district-level metrics combining teachers, students, and schools data

Use case: District comparison dashboard, performance monitoring
*/

WITH teacher_data AS (
    SELECT
        year,
        state,
        district,
        stage,
        SUM(CASE WHEN sex = 'both' THEN teachers ELSE 0 END) AS total_teachers,
        SUM(CASE WHEN sex = 'male' THEN teachers ELSE 0 END) AS male_teachers,
        SUM(CASE WHEN sex = 'female' THEN teachers ELSE 0 END) AS female_teachers
    FROM {{ ref('teachers') }}
    WHERE is_state_level = FALSE AND is_national_level = FALSE
    GROUP BY year, state, district, stage
),

enrollment_data AS (
    SELECT
        year,
        state,
        district,
        stage,
        SUM(CASE WHEN sex = 'both' THEN students ELSE 0 END) AS total_students,
        SUM(CASE WHEN sex = 'male' THEN students ELSE 0 END) AS male_students,
        SUM(CASE WHEN sex = 'female' THEN students ELSE 0 END) AS female_students
    FROM {{ ref('enrollment') }}
    WHERE is_state_level = FALSE AND is_national_level = FALSE
    GROUP BY year, state, district, stage
),

schools_data AS (
    SELECT
        year,
        state,
        district,
        stage,
        SUM(schools) AS total_schools
    FROM {{ ref('schools') }}
    WHERE is_state_level = FALSE AND is_national_level = FALSE
    GROUP BY year, state, district, stage
),

combined AS (
    SELECT
        COALESCE(t.year, e.year, s.year) AS year,
        COALESCE(t.state, e.state, s.state) AS state,
        COALESCE(t.district, e.district, s.district) AS district,
        COALESCE(t.stage, e.stage, s.stage) AS stage,
        
        -- Teacher metrics
        COALESCE(t.total_teachers, 0) AS total_teachers,
        COALESCE(t.male_teachers, 0) AS male_teachers,
        COALESCE(t.female_teachers, 0) AS female_teachers,
        
        -- Student metrics
        COALESCE(e.total_students, 0) AS total_students,
        COALESCE(e.male_students, 0) AS male_students,
        COALESCE(e.female_students, 0) AS female_students,
        
        -- School metrics
        COALESCE(s.total_schools, 0) AS total_schools
        
    FROM teacher_data t
    FULL OUTER JOIN enrollment_data e
        ON t.year = e.year 
        AND t.state = e.state 
        AND t.district = e.district 
        AND t.stage = e.stage
    FULL OUTER JOIN schools_data s
        ON COALESCE(t.year, e.year) = s.year 
        AND COALESCE(t.state, e.state) = s.state 
        AND COALESCE(t.district, e.district) = s.district 
        AND COALESCE(t.stage, e.stage) = s.stage
),

final AS (
    SELECT
        -- Generate surrogate key
        {{ dbt_utils.generate_surrogate_key(['year', 'state', 'district', 'stage']) }} AS district_metric_key,
        
        -- Dimensions
        year,
        state,
        district,
        stage,
        
        -- Teacher metrics
        total_teachers,
        male_teachers,
        female_teachers,
        CASE 
            WHEN total_teachers > 0 
            THEN ROUND((female_teachers::NUMERIC / total_teachers * 100), 2)
            ELSE NULL 
        END AS pct_female_teachers,
        
        -- Student metrics
        total_students,
        male_students,
        female_students,
        CASE 
            WHEN total_students > 0 
            THEN ROUND((female_students::NUMERIC / total_students * 100), 2)
            ELSE NULL 
        END AS pct_female_students,
        
        -- School metrics
        total_schools,
        
        -- Calculated ratios
        CASE 
            WHEN total_teachers > 0 
            THEN ROUND(total_students::NUMERIC / total_teachers, 2)
            ELSE NULL 
        END AS student_teacher_ratio,
        
        CASE 
            WHEN total_schools > 0 
            THEN ROUND(total_students::NUMERIC / total_schools, 2)
            ELSE NULL 
        END AS students_per_school,
        
        CASE 
            WHEN total_schools > 0 
            THEN ROUND(total_teachers::NUMERIC / total_schools, 2)
            ELSE NULL 
        END AS teachers_per_school,
        
        -- Metadata
        CURRENT_TIMESTAMP AS created_at
        
    FROM combined
    WHERE year IS NOT NULL 
      AND state IS NOT NULL 
      AND district IS NOT NULL 
      AND stage IS NOT NULL
)

SELECT * FROM final
ORDER BY year DESC, state, district, stage
