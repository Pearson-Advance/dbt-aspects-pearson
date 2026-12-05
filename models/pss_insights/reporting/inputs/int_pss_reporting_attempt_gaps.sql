{{ config(schema="pss_restricted") }}

select
    'measureup' as provider,
    exam_attempt_id,
    institution_id,
    ccx_id,
    actor_id,
    subsection_block_id,
    activity_type,
    attempted_at
from {{ ref("int_pss_reporting_unlinked_attempts") }}
union all
select
    'native' as provider,
    exam_attempt_id,
    institution_id,
    ccx_id,
    actor_id,
    subsection_block_id,
    'Final Exam' as activity_type,
    attempted_at
from {{ ref("int_pss_native_final_submissions") }}
where
    linkage_status != 'linked'
    and notEmpty(ifNull(institution_id, ''))
    and notEmpty(ifNull(actor_id, ''))
