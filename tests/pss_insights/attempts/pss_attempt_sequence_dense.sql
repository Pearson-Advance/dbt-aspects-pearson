{{ config(tags=["pss_scores"]) }}

select
    ccx_id,
    actor_id,
    subsection_block_id,
    provider,
    exam_test_id,
    if(provider = 'measureup', mode, '') as sequence_mode
from {{ ref("rpt_pss_activity_attempts") }}
-- A CAPA source ordinal can have gaps when earlier submission dates are unavailable.
where numbering_status = 'numbered'
group by ccx_id, actor_id, subsection_block_id, provider, exam_test_id, sequence_mode
having
    min(attempt_number) != 1
    or max(attempt_number) != count()
    or uniqExact(attempt_number) != count()
