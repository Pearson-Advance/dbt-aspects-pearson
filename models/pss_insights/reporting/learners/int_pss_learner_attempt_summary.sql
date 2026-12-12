{{ config(tags=["pss_reporting"]) }}

with
    finals_policy as (
        select master_course, final_exam_pass_rule
        from {{ ref("int_pss_grading_policy") }}
        where activity_type = 'Final Exam'
    ),
    eligible as (
        select
            a.ccx_id as ccx_id,
            a.actor_id as actor_id,
            if(
                p.final_exam_pass_rule = 'measureup_cut_score', 'measureup', 'native'
            ) as final_provider,
            a.provider = final_provider
            and a.activity_type = 'Final Exam'
            and a.is_qualifying_final = 1 as is_final,
            a.activity_type = 'Practice Exam'
            and a.is_eligible_practice = 1 as is_practice,
            a.provider = final_provider
            and (a.activity_type is null or a.activity_type = 'Final Exam')
            and a.is_qualifying_final is null as final_eligibility_unknown,
            if(a.score_pct between 0 and 100, a.score_pct, null) as score_pct,
            a.is_passed as attempt_passed,
            a.cut_score as pass_mark
        from {{ ref("rpt_pss_activity_attempts") }} as a
        inner join {{ ref("int_pss_class_scope") }} as c on a.ccx_id = c.ccx_id
        left join finals_policy as p on c.master_course = p.master_course
        where is_final or final_eligibility_unknown or is_practice
    ),
    adjudicated as (
        select
            *,
            if(
                pass_mark between 0 and 100, score_pct >= pass_mark, null
            ) as policy_passed,
            multiIf(
                final_provider = 'native',
                attempt_passed,
                attempt_passed is not null and attempt_passed != policy_passed,
                null,
                policy_passed
            ) as passed
        from eligible
    )
select
    ccx_id,
    actor_id,
    countIf(is_final) as qualifying_final_attempts,
    countIf(is_final and passed = 1) as passed_final_attempts,
    countIf(is_final and passed is null) as final_unresolved_attempts,
    countIf(final_eligibility_unknown) as final_eligibility_unknown_attempts,
    sumIf(
        toDecimal256OrZero(toString(ifNull(score_pct, 0)), 20) / 100, is_final
    ) as final_score_sum,
    countIf(is_final and score_pct is not null) as final_score_count,
    sumIf(
        toDecimal256OrZero(toString(ifNull(score_pct, 0)), 20) / 100, is_practice
    ) as practice_score_sum,
    countIf(is_practice and score_pct is not null) as practice_score_count
from adjudicated
group by ccx_id, actor_id
