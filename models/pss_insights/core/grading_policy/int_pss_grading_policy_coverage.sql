{{ config(tags=["pss_insights", "pss_insights_grading_policy"]) }}

with
    checks as (
        select
            master_course,
            count() as policy_row_count,
            countIf(weight_source = 'studio') > 0 as published_weights,
            countIf(activity_type is null and weight is not null)
            > 0 as unmapped_weight,
            count() = 4
            and arraySort(groupUniqArray(activity_type))
            = ['Final Exam', 'Lab', 'Practice Exam', 'Quiz'] as has_four_activity_types,
            countIf(isFinite(weight) and weight between 0 and 100) = count()
            and abs(sum(weight) - 100) <= 0.000000001 as weights_valid,
            countIf(activity_type = 'Final Exam') = 1
            and countIf(
                if(
                    activity_type = 'Final Exam',
                    (
                        final_exam_pass_rule = 'native_pass_mark'
                        and isFinite(final_exam_pass_mark)
                        and final_exam_pass_mark between 0 and 100
                    )
                    or (
                        final_exam_pass_rule
                        in ('measureup_cut_score', 'openedx_course_passing_grade')
                        and final_exam_pass_mark is null
                    ),
                    final_exam_pass_rule is null and final_exam_pass_mark is null
                )
            )
            = count() as final_rule_valid
        from {{ ref("int_pss_grading_policy_entries") }}
        group by master_course
    )
select
    master_course,
    coalesce(c.policy_row_count, 0) as policy_row_count,
    coalesce(c.has_four_activity_types, false) as has_four_activity_types,
    coalesce(c.weights_valid, false) as weights_valid,
    coalesce(c.final_rule_valid, false) as final_rule_valid,
    multiIf(
        policy_row_count = 0
        and m.publication_status not in ('', 'observed', 'missing_publication'),
        'unconfirmed_publication',
        policy_row_count = 0,
        'missing',
        c.unmapped_weight,
        'unmapped_assignment_type',
        c.published_weights and weights_valid and not has_four_activity_types,
        'incomplete_activity_types',
        notEmpty(ifNull(master_course, ''))
        and has_four_activity_types
        and weights_valid
        and final_rule_valid,
        'configured',
        'invalid'
    ) as policy_status
from {{ ref("int_pss_master_publication") }} as m
full outer join checks as c using (master_course)
