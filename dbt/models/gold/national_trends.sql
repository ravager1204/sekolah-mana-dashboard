{{
    config(
        materialized='table',
        schema='gold',
        tags=['gold', 'national_trends']
    )
}}

/*
Gold Layer: National Trends
============================
National-level time series and trends

Use case: National dashboard, historical analysis, forecasting
*/

WITH national_teachers AS (
    SELECT
        year,
        stage,
        SUM(CASE WHEN sex = 'both' THEN teachers ELSE 0 END) AS total_teachers,
        SUM(CASE WHEN sex = 'male' THEN teachers ELSE 0 END) AS male_teachers,
        SUM(CASE WHEN sex = 'female' THEN teachers ELSE 0 END) AS female_teachers
    FROM {{ ref('teachers') }}
    WHERE is_national_level = TRUE
    GROUP BY year, stage
),

national_students AS (
    SELECT
        year,
        stage,
        SUM(CASE WHEN sex = 'both' THEN students ELSE 0 END) AS total_students,
        SUM(CASE WHEN sex = 'male' THEN students ELSE 0 END) AS male_students,
        SUM(CASE WHEN sex = 'female' THEN students ELSE 0 END) AS female_students
    FROM {{ ref('enrollment') }}
    WHERE is_national_level = TRUE
    GROUP BY year, stage
),

national_schools AS (
    SELECT
        year,
        stage,
        SUM(schools) AS total_schools
    FROM {{ ref('schools') }}
    WHERE is_national_level = TRUE
    GROUP BY year, stage
),

national_completion AS (
    SELECT
        year,
        stage,
        AVG(CASE WHEN sex = 'both' THEN completion_rate ELSE NULL END) AS avg_completion_rate
    FROM {{ ref('completion') }}
    WHERE is_national_level = TRUE
    GROUP BY year, stage
),

combined AS (
    SELECT
        COALESCE(t.year, s.year, sc.year, c.year) AS year,
        COALESCE(t.stage, s.stage, sc.stage, c.stage) AS stage,
        
        -- Raw metrics
        COALESCE(t.total_teachers, 0) AS total_teachers,
        COALESCE(t.male_teachers, 0) AS male_teachers,
        COALESCE(t.female_teachers, 0) AS female_teachers,
        COALESCE(s.total_students, 0) AS total_students,
        COALESCE(s.male_students, 0) AS male_students,
        COALESCE(s.female_students, 0) AS female_students,
        COALESCE(sc.total_schools, 0) AS total_schools,
        COALESCE(c.avg_completion_rate, 0) AS avg_completion_rate
        
    FROM national_teachers t
    FULL OUTER JOIN national_students s
        ON t.year = s.year AND t.stage = s.stage
    FULL OUTER JOIN national_schools sc
        ON COALESCE(t.year, s.year) = sc.year 
        AND COALESCE(t.stage, s.stage) = sc.stage
    FULL OUTER JOIN national_completion c
        ON COALESCE(t.year, s.year, sc.year) = c.year 
        AND COALESCE(t.stage, s.stage, sc.stage) = c.stage
),

with_calculations AS (
    SELECT
        year,
        stage,
        
        -- Core metrics
        total_teachers,
        male_teachers,
        female_teachers,
        total_students,
        male_students,
        female_students,
        total_schools,
        avg_completion_rate,
        
        -- Gender ratios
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
        
        -- Education metrics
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

with_trends AS (
    SELECT
        *,
        
        -- Moving averages (3-year)
        AVG(total_students) OVER (
            PARTITION BY stage 
            ORDER BY year 
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS ma3_students,
        
        AVG(student_teacher_ratio) OVER (
            PARTITION BY stage 
            ORDER BY year 
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS ma3_str,
        
        -- Year-over-year comparisons
        LAG(total_students) OVER (PARTITION BY stage ORDER BY year) AS prev_year_students,
        LAG(total_teachers) OVER (PARTITION BY stage ORDER BY year) AS prev_year_teachers,
        LAG(avg_completion_rate) OVER (PARTITION BY stage ORDER BY year) AS prev_year_completion
        
    FROM with_calculations
),

final AS (
    SELECT
        -- Generate surrogate key
        {{ dbt_utils.generate_surrogate_key(['year', 'stage']) }} AS national_trend_key,
        
        -- Dimensions
        year,
        stage,
        
        -- Core metrics
        total_teachers,
        male_teachers,
        female_teachers,
        total_students,
        male_students,
        female_students,
        total_schools,
        avg_completion_rate,
        
        -- Gender diversity
        pct_female_teachers,
        pct_female_students,
        
        -- Education metrics
        student_teacher_ratio,
        students_per_school,
        teachers_per_school,
        
        -- Trends
        ROUND(ma3_students, 2) AS ma3_students,
        ROUND(ma3_str, 2) AS ma3_student_teacher_ratio,
        
        -- Growth rates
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
            WHEN prev_year_completion IS NOT NULL 
            THEN ROUND((avg_completion_rate - prev_year_completion), 2)
            ELSE NULL 
        END AS yoy_completion_change,
        
        -- Metadata
        CURRENT_TIMESTAMP AS created_at
        
    FROM with_trends
    WHERE year IS NOT NULL AND stage IS NOT NULL
)

SELECT * FROM final
ORDER BY year DESC, stage
