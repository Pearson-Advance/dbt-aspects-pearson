{{
    config(
        schema="pss_restricted",
        materialized="materialized_view",
        engine=aspects.get_engine("MergeTree()"),
        order_by="(ifNull(institution_id, ''), ifNull(ccx_id, ''), ifNull(actor_id, ''), exam_attempt_id)",
        refreshable={
            "interval": var("pss_snapshot_refresh"),
            "depends_on": [target.schema ~ ".dim_course_blocks_mv"],
            "depends_on_validation": true,
        },
    )
}}

-- An unclassified MeasureUp sitting can affect Practice by default. An explicit
-- participation rule can make a different activity type possible for a legacy master.
with
    configured_types as (
        select master_course, groupUniqArray(activity_type) as activity_types
        from {{ ref("int_pss_measureup_attempt_rules") }}
        where valid_rule and participation = 1
        group by master_course
    ),
    candidates as (
        select
            a.exam_attempt_id as exam_attempt_id,
            a.institution_id as institution_id,
            a.ccx_id as ccx_id,
            a.actor_id as actor_id,
            nullIf(a.subsection_block_id, '') as subsection_block_id,
            a.type_at_start as type_at_start,
            a.attempted_at as attempted_at,
            lowerUTF8(trim(ifNull(a.raw_state, ''))) as flow_state,
            lowerUTF8(trim(ifNull(a.raw_mode, ''))) as mode,
            if(
                notEmpty(ifNull(r.master_course, '')),
                not r.valid_rule or r.practice = 1,
                flow_state != 'started' and mode != 'certification'
            ) as possible_practice_score,
            arrayDistinct(
                arrayPushBack(t.activity_types, 'Practice Exam')
            ) as possible_types
        from {{ ref("int_pss_measureup_attempt_attribution") }} as a
        left join configured_types as t on a.master_course = t.master_course
        left join
            {{ ref("int_pss_measureup_attempt_rules") }} as r
            on r.master_course = a.master_course
            and r.activity_type = 'Practice Exam'
            and r.required_state = flow_state
            and r.required_mode = mode
        where
            (a.resolved_link_status != 'linked' or a.type_at_start is null)
            and (a.ccx_id, a.actor_id)
            in (select ccx_id, actor_id from {{ ref("int_pss_reporting_roster") }})
    )
select
    exam_attempt_id,
    institution_id,
    ccx_id,
    actor_id,
    subsection_block_id,
    possible_type as activity_type,
    possible_type = 'Practice Exam'
    and possible_practice_score as may_affect_practice_score,
    attempted_at
from candidates array
join possible_types as possible_type
where type_at_start is null or type_at_start = possible_type
