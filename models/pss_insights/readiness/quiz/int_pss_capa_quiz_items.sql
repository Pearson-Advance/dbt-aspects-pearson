{{ config(schema="pss_restricted", tags=["pss_readiness", "pss_quiz_weakness"]) }}

with
    captures as (
        select master_course, observed_at, capture_id, capture_status
        from {{ ref("int_pss_course_tag_captures") }}
        where problem_block_id = ''
    )
select
    s.institution_id as institution_id,
    s.ccx_id as ccx_id,
    s.master_course as master_course,
    s.actor_id as actor_id,
    s.subsection_block_id as subsection_block_id,
    s.attempt_key as claimed_attempt_key,
    s.submitted_at as attempted_at,
    s.attempt_catalog_snapshot_id as snapshot_id,
    s.problem_block_id as problem_block_id,
    s.earned_points as earned_points,
    s.possible_points as possible_points,
    toUInt64(0) as unlinked_claims,
    m.objective_keys as objective_keys,
    m.labels as labels,
    multiIf(
        c.capture_status != 'observed'
        or m.mapping_status != 'observed'
        or empty(ifNull(m.subsection_block_id, ''))
        or m.subsection_block_id != s.subsection_block_id,
        'mapping_at_attempt_unverified',
        empty(m.objective_keys),
        'unmapped',
        'mapped'
    ) as mapping_status
from {{ ref("int_pss_capa_quiz_submissions") }} as s
asof left join
    captures as c
    on s.master_course = c.master_course
    and assumeNotNull(s.submitted_at) >= c.observed_at
left join
    {{ ref("int_pss_quiz_problem_objectives") }} as m
    on s.master_course = m.master_course
    and c.observed_at = m.observed_at
    and c.capture_id = m.capture_id
    and s.problem_block_id = m.problem_block_id
