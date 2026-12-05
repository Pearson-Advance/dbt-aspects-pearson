{{ config(tags=["pss_insights", "pss_insights_grading_policy"]) }}

select
    trim(master_course) as master_course,
    trim(activity_type) as activity_type,
    weight,
    nullIf(trim(coalesce(final_exam_pass_rule, '')), '') as final_exam_pass_rule,
    final_exam_pass_mark
from
    (
        {{
            pss_optional_input(
                var("pss_grading_policy_model", none),
                {
                    "master_course": "String",
                    "activity_type": "String",
                    "weight": "Nullable(Float64)",
                    "final_exam_pass_rule": "Nullable(String)",
                    "final_exam_pass_mark": "Nullable(Float64)",
                },
            )
        }}
    )
