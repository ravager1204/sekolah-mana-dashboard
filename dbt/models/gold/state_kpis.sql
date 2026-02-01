{{
    config(
        materialized='table',
        schema='gold',
        tags=['gold', 'state_kpis']
    )
}}

/*
Gold Layer: State KPIs
=======================
State-level key performance indicators and trends

Use case: State comparison, leadership dashboard, policy monitoring
*/

WITH state_teachers AS (
    SELECT
        year,
        state,
        SUM(CASE WHEN sex = 'both' THEN teachers ELSE 0 END) AS total_teachers,
        SUM(CASE WHEN sex = 'female' THEN teachers ELSE 0 END) AS female_teachers
    FROM {{ ref('teachers') }}
    WHERE is_state_level = TRUE AND is_national_level = FALSE
    GROUP BY year, state
),

state_students AS (
    SELECT
        year,
        state,
        SUM(CASE WHEN sex = 'both' THEN students ELSE 0 END) AS total_students,
        SUM(CASE WHEN sex = 'female' THEN students ELSE 0 END) AS female_students
    FROM {{ ref('enrollment') }}
    WHERE is_state_level = TRUE AND is_national_level = FALSE
    GROUP BY year, state
),

state_schools AS (
    SELECT
        year,
        state,
        SUM(schools) AS total_schools
    FROM {{ ref('schools') }}
    WHERE is_state_level = TRUE AND is_national_level = FALSE
    GROUP BY year, state
),

state_completion AS (
    SELECT
        year,
        state,
        AVG(CASE WHEN sex = 'both' THEN completion_rate ELSE NULL END) AS avg_completion_rate
    FROM {{ ref('completion') }}
    WHERE is_national_level = FALSE
    GROUP BY year, state
),

combined AS (
    SELECT
        COALESCE(t.year, s.year, sc.year, c.year) AS year,
        COALESCE(t.state, s.state, sc.state, c.state) AS state,
        
        -- Raw metrics
        COALESCE(t.total_teachers, 0) AS total_teachers,
        COALESCE(t.female_teachers, 0) AS female_teachers,
        COALESCE(s.total_students, 0) AS total_students,
        COALESCE(s.female_students, 0) AS female_students,
        COALESCE(sc.total_schools, 0) AS total_schools,
        COALESCE(c.avg_completion_rate, 0) AS avg_completion_rate
        
    FROM state_teachers t
    FULL OUTER JOIN state_students s
        ON t.year = s.year AND t.state = s.state
    FULL OUTER JOIN state_schools sc
        ON COALESCE(t.year, s.year) = sc.year 
        AND COALESCE(t.state, s.state) = sc.state
    FULL OUTER JOIN state_completion c
        ON COALESCE(t.year, s.year, sc.year) = c.year 
        AND COALESCE(t.state, s.state, sc.state) = c.state
),

with_calculations AS (
    SELECT
        year,
        state,
        
        -- Core metrics
        total_teachers,
        total_students,
        total_schools,
        avg_completion_rate,
        
        -- Gender metrics
        female_teachers,
        female_students,
        CASE 
            WHEN total_teachers > 0 
            THEN ROUND((female_teachers::NUMERIC / total_teachers * 100), 2)
            ELSE NULL 
        END AS pct_female_teachers,
        CASE 
            WHEN total_students > 0 
            THEN ROUND((female_students::NUMERIC / total_students * 100), 2)
            ELSE NULL 
        END AS pct_female_students,
        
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
        END AS teachers_per_school
        
    FROM combined
),

with_yoy_changes AS (
    SELECT
        *,
        
        -- Year-over-year changes
        LAG(total_students) OVER (PARTITION BY state ORDER BY year) AS prev_year_students,
        LAG(total_teachers) OVER (PARTITION BY state ORDER BY year) AS prev_year_teachers,
        LAG(total_schools) OVER (PARTITION BY state ORDER BY year) AS prev_year_schools,
        LAG(avg_completion_rate) OVER (PARTITION BY state ORDER BY year) AS prev_year_completion
        
    FROM with_calculations
),

final AS (
    SELECT
        -- Generate surrogate key
        {{ dbt_utils.generate_surrogate_key(['year', 'state']) }} AS state_kpi_key,
        
        -- Dimensions
        year,
        state,
        
        -- Core metrics
        total_teachers,
        total_students,
        total_schools,
        avg_completion_rate,
        
        -- Gender diversity
        pct_female_teachers,
        pct_female_students,
        
        -- Ratios
        student_teacher_ratio,
        students_per_school,
        teachers_per_school,
        
        -- Year-over-year growth
        CASE 
            WHEN prev_year_students > 0 
            THEN ROUND(((total_students - prev_year_students)::NUMERIC / prev_year_students * 100), 2)
            ELSE NULL 
        END AS yoy_student_growth_pct,
        
        CASE 
            WHEN prev_year_teachers > 0 
            THEN ROUND(((total_teachers - prev_year_teachers)::NUMERIC / prev_year_teachers * 100), 2)
            ELSE NULL 
        END AS yoy_teacher_growth_pct,
        
        CASE 
            WHEN prev_year_schools > 0 
            THEN ROUND(((total_schools - prev_year_schools)::NUMERIC / prev_year_schools * 100), 2)
            ELSE NULL 
        END AS yoy_school_growth_pct,
        
        CASE 
            WHEN prev_year_completion IS NOT NULL 
            THEN ROUND((avg_completion_rate - prev_year_completion), 2)
            ELSE NULL 
        END AS yoy_completion_change,
        
        -- Metadata
        CURRENT_TIMESTAMP AS created_at
        
    FROM with_yoy_changes
    WHERE year IS NOT NULL AND state IS NOT NULL
)

SELECT * FROM final
ORDER BY year DESC, state
