{{ config(schema="pss_restricted", tags=["pss_scores"]) }}

-- A CAPA score array is indexed by submission ordinal. Only its last entry
-- carries a submission timestamp. A later source revision can correct earlier
-- scores, but cannot supply an earlier sitting's missing date.
with
    revisions as (
        select
            ccx_id,
            user_id,
            student_module_id,
            block_id,
            i as problem_ordinal,
            source_modified_at,
            minOrNullIf(submitted_at, i = ordinal) as confirmed_time,
            uniqExactIf(submitted_at, i = ordinal) as time_claims,
            groupUniqArray(2)
            (scores[i]) as grades
        from {{ source("pss_event_sink", "pss_capa_submission_history") }} array
        join arrayEnumerate(scores) as i
        where length(scores) = ordinal and startsWith(ccx_id, 'ccx-v1:')
        group by ccx_id, user_id, student_module_id, block_id, i, source_modified_at
    ),
    versions as (
        select
            ccx_id,
            user_id,
            student_module_id,
            block_id,
            problem_ordinal,
            max(source_modified_at) as latest_revision,
            minOrNull(confirmed_time) as submitted_at,
            argMax(tuple(grades), source_modified_at) .1 as latest_grades
        from revisions
        group by ccx_id, user_id, student_module_id, block_id, problem_ordinal
        -- A reset that reuses an ordinal cannot transfer a later score to a prior
        -- sitting.
        having uniqExact(confirmed_time) = 1 and max(time_claims) = 1
    ),
    scoped as (
        select
            v.* except (ccx_id),
            v.ccx_id as ccx_id,
            assumeNotNull(r.actor_id) as actor_id,
            s.institution_id as institution_id,
            s.master_course as master_course,
            replaceOne(
                v.block_id,
                concat('ccx-block-v1:', substring(v.ccx_id, 8), '+type@problem+block@'),
                concat(
                    'block-v1:', substring(s.master_course, 11), '+type@problem+block@'
                )
            ) as master_block_id
        from versions as v
        inner join {{ ref("int_pss_class_scope") }} as s on v.ccx_id = s.ccx_id
        inner join
            {{ ref("int_pss_roster_evidence") }} as r
            on v.ccx_id = r.ccx_id
            and toString(v.user_id) = r.lms_user_id
        where
            r.is_registered
            and r.identity_status = 'resolved'
            and notEmpty(r.actor_id)
            and startsWith(
                master_block_id,
                concat(
                    'block-v1:', substring(s.master_course, 11), '+type@problem+block@'
                )
            )
    )
select
    s.ccx_id as ccx_id,
    s.institution_id as institution_id,
    s.master_course as master_course,
    s.actor_id as actor_id,
    s.master_block_id as problem_block_id,
    p.subsection_block_id as subsection_block_id,
    concat(
        'native:capa:',
        toString(s.student_module_id),
        ':',
        toString(s.problem_ordinal),
        ':',
        toString(toUnixTimestamp64Micro(assumeNotNull(s.submitted_at)))
    ) as attempt_key,
    s.student_module_id as student_module_id,
    s.problem_ordinal as attempt_number,
    s.submitted_at as submitted_at,
    h.snapshot_id as attempt_catalog_snapshot_id,
    nullIf(c.activity_type, '') as catalog_activity_type,
    nullIf(c.snapshot_id, '') as catalog_snapshot_id,
    c.in_latest_publish as activity_in_latest_publish,
    if(length(s.latest_grades) = 1, s.latest_grades[1] .1, null) as earned_points,
    if(length(s.latest_grades) = 1, s.latest_grades[1] .2, null) as possible_points,
    multiIf(
        length(s.latest_grades) > 1,
        'conflicting_source_scores',
        earned_points is null or possible_points is null,
        'missing_score',
        possible_points <= 0 or earned_points < 0 or earned_points > possible_points,
        'invalid_score',
        'observed'
    ) as score_status,
    if(
        score_status = 'observed',
        earned_points / nullIf(possible_points, 0) * 100,
        null
    ) as score_pct
from scoped as s
asof left join
    {{ ref("int_pss_assignment_publications") }} as a
    on s.master_course = a.master_course
    and assumeNotNull(s.submitted_at) >= a.published_time
inner join
    {{ ref("int_pss_standalone_assessment_blocks") }} as p
    on s.master_course = p.master_course
    and a.snapshot_id = p.snapshot_id
    and s.master_block_id = p.component_block_id
asof left join
    {{ ref("int_pss_activity_type_history") }} as h
    on s.ccx_id = h.ccx_id
    and p.subsection_block_id = h.subsection_block_id
    and assumeNotNull(s.submitted_at) >= h.valid_from
left join
    {{ ref("int_pss_activity_catalog") }} as c
    on s.ccx_id = c.ccx_id
    and p.subsection_block_id = c.subsection_block_id
where
    a.snapshot_status = 'observed'
    and h.snapshot_id = a.snapshot_id
    and h.activity_type = 'Quiz'
    and (h.valid_until is null or s.submitted_at < h.valid_until)
