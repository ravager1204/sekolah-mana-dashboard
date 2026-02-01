{{
    config(
        materialized='table',
        schema='gold',
        tags=['gold', 'rankings']
    )
}}

/*
Gold Layer: District Performance Rankings
==========================================
Comprehensive district performance scores and rankings

Scoring criteria:
- Student-teacher ratio (lower is better)
- Completion rate (higher is better)
- Gender parity (closer to 50% is better)
- Resource efficiency (students per school)

Use case: Identify top and bottom performing districts
*/

WITH latest_year AS (
    SELECT MAX(year) AS max_year
    FROM {{ ref('district_metrics') }}
),

district_data AS (
    SELECT
        dm.*,
        c.completion_rate
    FROM {{ ref('district_metrics') }} dm
    LEFT JOIN {{ ref('completion') }} c
        ON dm.year = c.year
        AND dm.state = c.state
        AND dm.stage = c.stage
        AND c.sex = 'both'
    CROSS JOIN latest_year ly
    WHERE dm.year = ly.max_year
        AND dm.total_students > 0  -- Only districts with students
),

performance_metrics AS (
    SELECT
        *,
        
        -- Normalize metrics (0-100 scale, higher is better)
        
        -- 1. Student-Teacher Ratio Score (inverse - lower ratio is better)
        -- Ideal: 15-20, Acceptable: up to 30
        CASE
            WHEN student_teacher_ratio IS NULL THEN NULL
            WHEN student_teacher_ratio <= 15 THEN 100
            WHEN student_teacher_ratio <= 20 THEN 90
            WHEN student_teacher_ratio <= 25 THEN 75
            WHEN student_teacher_ratio <= 30 THEN 60
            WHEN student_teacher_ratio <= 35 THEN 40
            ELSE 20
        END AS str_score,
        
        -- 2. Completion Rate Score (higher is better)
        CASE
            WHEN completion_rate IS NULL THEN NULL
            WHEN completion_rate >= 95 THEN 100
            WHEN completion_rate >= 90 THEN 90
            WHEN completion_rate >= 85 THEN 80
            WHEN completion_rate >= 80 THEN 70
            WHEN completion_rate >= 75 THEN 60
            ELSE 40
        END AS completion_score,
        
        -- 3. Gender Parity Score (closer to 50% is better)
        CASE
            WHEN pct_female_students IS NULL THEN NULL
            WHEN ABS(pct_female_students - 50) <= 2 THEN 100  -- Within 48-52%
            WHEN ABS(pct_female_students - 50) <= 5 THEN 90   -- Within 45-55%
            WHEN ABS(pct_female_students - 50) <= 10 THEN 75  -- Within 40-60%
            ELSE 50
        END AS gender_parity_score,
        
        -- 4. School Density Score (not too crowded, not too sparse)
        -- Ideal: 300-800 students per school
        CASE
            WHEN students_per_school IS NULL THEN NULL
            WHEN students_per_school BETWEEN 300 AND 800 THEN 100
            WHEN students_per_school BETWEEN 200 AND 1000 THEN 80
            WHEN students_per_school BETWEEN 100 AND 1200 THEN 60
            ELSE 40
        END AS school_density_score
        
    FROM district_data
),

weighted_scores AS (
    SELECT
        *,
        
        -- Calculate composite score (weighted average)
        -- Weights: STR=30%, Completion=40%, Gender=15%, Density=15%
        ROUND(
            (COALESCE(str_score, 0) * 0.30 +
             COALESCE(completion_score, 0) * 0.40 +
             COALESCE(gender_parity_score, 0) * 0.15 +
             COALESCE(school_density_score, 0) * 0.15)
        , 2) AS overall_score,
        
        -- Count how many metrics we have (for transparency)
        (CASE WHEN str_score IS NOT NULL THEN 1 ELSE 0 END +
         CASE WHEN completion_score IS NOT NULL THEN 1 ELSE 0 END +
         CASE WHEN gender_parity_score IS NOT NULL THEN 1 ELSE 0 END +
         CASE WHEN school_density_score IS NOT NULL THEN 1 ELSE 0 END
        ) AS metrics_available
        
    FROM performance_metrics
),

with_rankings AS (
    SELECT
        *,
        
        -- Overall ranking (within same stage)
        ROW_NUMBER() OVER (
            PARTITION BY stage 
            ORDER BY overall_score DESC
        ) AS overall_rank,
        
        -- State-level ranking (within same state and stage)
        ROW_NUMBER() OVER (
            PARTITION BY state, stage 
            ORDER BY overall_score DESC
        ) AS state_rank,
        
        -- National percentile
        PERCENT_RANK() OVER (
            PARTITION BY stage 
            ORDER BY overall_score
        ) * 100 AS national_percentile,
        
        -- Performance category
        CASE
            WHEN overall_score >= 90 THEN 'Excellent'
            WHEN overall_score >= 80 THEN 'Very Good'
            WHEN overall_score >= 70 THEN 'Good'
            WHEN overall_score >= 60 THEN 'Satisfactory'
            WHEN overall_score >= 50 THEN 'Needs Improvement'
            ELSE 'Critical'
        END AS performance_category
        
    FROM weighted_scores
),

final AS (
    SELECT
        -- Generate surrogate key
        {{ dbt_utils.generate_surrogate_key(['year', 'state', 'district', 'stage']) }} AS ranking_key,
        
        -- Identifiers
        year,
        state,
        district,
        stage,
        
        -- Core metrics
        total_students,
        total_teachers,
        total_schools,
        student_teacher_ratio,
        completion_rate,
        pct_female_students,
        students_per_school,
        
        -- Individual scores
        str_score,
        completion_score,
        gender_parity_score,
        school_density_score,
        
        -- Composite metrics
        overall_score,
        metrics_available,
        
        -- Rankings
        overall_rank,
        state_rank,
        ROUND(national_percentile::NUMERIC, 2) AS national_percentile,
        performance_category,
        
        -- Flags for filtering
        CASE WHEN overall_rank <= 10 THEN TRUE ELSE FALSE END AS is_top_10,
        CASE WHEN overall_rank <= 50 THEN TRUE ELSE FALSE END AS is_top_50,
        CASE WHEN performance_category IN ('Excellent', 'Very Good') THEN TRUE ELSE FALSE END AS is_high_performer,
        
        -- Metadata
        CURRENT_TIMESTAMP AS created_at
        
    FROM with_rankings
)

SELECT * FROM final
ORDER BY stage, overall_rank
