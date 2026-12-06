{{ config(schema="pss_restricted", tags=["pss_scores"]) }}

select
    exam_attempt_id,
    lti_launch_event_id,
    nullIf(ccx_id, '') as ccx_id,
    subsection_block_id,
    multiIf(
        resolved_link_status != 'linked',
        resolved_link_status,
        type_at_start is null,
        classification_status,
        'outside_measureup_practice_scope'
    ) as issue
from {{ ref("int_pss_measureup_attempt_attribution") }}
where
    resolved_link_status != 'linked'
    or type_at_start is null
    or (
        ifNull(type_at_start, '') != 'Practice Exam'
        and (
            master_course,
            ifNull(type_at_start, ''),
            lowerUTF8(trim(ifNull(raw_state, ''))),
            lowerUTF8(trim(ifNull(raw_mode, '')))
        ) not in (
            select master_course, activity_type, required_state, required_mode
            from {{ ref("int_pss_measureup_attempt_rules") }}
            where valid_rule
        )
    )
union all
select
    null as exam_attempt_id,
    l.source_id as lti_launch_event_id,
    c.ccx_id as ccx_id,
    null as subsection_block_id,
    'launch_without_attempt' as issue
from {{ ref("int_measureup_lti_launch_context_current") }} as l
inner join {{ ref("int_pss_class_scope") }} as c on c.ccx_id = l.course_id
left anti join
    {{ ref("int_measureup_exam_test_attempt_current") }} as a
    on a.lti_launch_event_id = l.source_id
