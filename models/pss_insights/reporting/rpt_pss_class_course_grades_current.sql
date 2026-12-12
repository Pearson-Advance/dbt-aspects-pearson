{{
    config(
        materialized="materialized_view",
        engine=aspects.get_engine("MergeTree()"),
        order_by="(coalesce(institution_id, ''), ccx_id)",
        refreshable={"interval": "EVERY 1 MINUTE"},
    )
}}

-- An LMS grade can change independently of readiness, inventory and exam history.
-- The roster and latest-grade inputs have one row per learner and class.
select
    c.institution_id as institution_id,
    c.ccx_id as ccx_id,
    avgOrNull(g.course_grade) as avg_course_grade,
    count(g.course_grade) as course_grade_learners
from {{ ref("int_pss_class_scope") }} as c
left join {{ ref("int_pss_reporting_roster") }} as r on c.ccx_id = r.ccx_id
left join
    {{ ref("int_pss_lms_course_grades") }} as g
    on r.ccx_id = g.ccx_id
    and r.actor_id = g.actor_id
group by c.institution_id, c.ccx_id
