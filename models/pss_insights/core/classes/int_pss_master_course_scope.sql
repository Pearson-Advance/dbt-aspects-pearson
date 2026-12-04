{{ config(tags=["pss_insights", "pss_insights_classes"]) }}

select master_course
from {{ ref("int_pss_class_scope") }}
where master_course is not null
union distinct
select course_key as master_course
from {{ source("pss_event_sink", "pss_subsection_assignment_types") }}
where startsWith(course_key, 'course-v1:')
