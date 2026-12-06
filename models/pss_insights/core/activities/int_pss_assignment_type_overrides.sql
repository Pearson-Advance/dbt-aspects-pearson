{{ config(tags=["pss_insights", "pss_insights_activities"]) }}

select
    master_course,
    assignment_type,
    count() as mapping_count,
    if(
        mapping_count = 1
        and any(activity_type) in ('Quiz', 'Lab', 'Practice Exam', 'Final Exam'),
        any(activity_type),
        null
    ) as mapped_type
from
    (
        {{
            pss_optional_input(
                var("pss_assignment_type_mapping_model", none),
                {
                    "master_course": "String",
                    "assignment_type": "String",
                    "activity_type": "String",
                },
            )
        }}
    )
where notEmpty(assignment_type)
group by master_course, assignment_type
