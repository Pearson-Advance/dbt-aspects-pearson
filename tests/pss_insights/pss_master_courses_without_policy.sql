{{ config(tags=["pss_insights"], severity="warn") }}

select distinct a.master_course
from {{ ref("int_pss_activity_type_coverage") }} as a
left join
    {{ ref("int_pss_grading_policy_coverage") }} as p
    on p.master_course = a.master_course
where a.graded and a.in_latest_publish and ifNull(p.policy_status, '') != 'configured'
