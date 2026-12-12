{{ config(schema="pss_restricted", tags=["pss_scores"]) }}

select * except (activity_type)
from {{ ref("int_pss_native_submissions") }}
where activity_type = 'Final Exam' or activity_type is null
