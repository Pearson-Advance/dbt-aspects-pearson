{{ config(tags=["pss_reporting"]) }}

with
    sittings as (
        select
            institution_id,
            ccx_id,
            attempt_number,
            actor_id,
            if(
                score_status = 'observed' and score_pct between 0 and 100,
                score_pct,
                null
            ) as score,
            is_passed as passed
        from {{ ref("rpt_pss_activity_attempts") }}
        where
            provider = 'native'
            and activity_type = 'Final Exam'
            and is_qualifying_final = 1
            and attempt_number is not null
    ),
    learners as (
        select
            institution_id,
            ccx_id,
            attempt_number,
            actor_id,
            count() as submitted,
            count(score) as scored,
            sum(ifNull(score, 0)) as score_total,
            countIf(passed = 1) > 0 as has_pass,
            countIf(passed is null) > 0 as has_unknown
        from sittings
        group by institution_id, ccx_id, attempt_number, actor_id
    )
select
    institution_id,
    ccx_id,
    attempt_number,
    sum(submitted) as submitted_attempts,
    sum(scored) as scored_attempts,
    sum(score_total) / nullIf(sum(scored), 0) / 100 as avg_final_exam_score,
    countIf(has_unknown and not has_pass) as learners_pending_outcome,
    if(learners_pending_outcome = 0, countIf(has_pass), null) as passed_learners
from learners
group by institution_id, ccx_id, attempt_number
