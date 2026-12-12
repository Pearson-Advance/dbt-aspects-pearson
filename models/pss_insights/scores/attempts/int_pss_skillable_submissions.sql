{{ config(schema="pss_restricted", tags=["pss_scores"]) }}

-- Scope and classify the instance at its actual start. A score callback identifies
-- a whole Lab only where the published subsection has one assessable component.
with
    events as (
        select
            course_key as ccx_id,
            actor_id,
            splitByString('/xblock/', object_id)[-1] as block_id,
            JSONExtractRaw(event, 'result', 'extensions') as extensions,
            JSONExtractUInt(
                extensions, 'http://id.tincanapi.com/extension/attempt-id'
            ) as instance_id,
            JSONExtractUInt(
                extensions, 'https://w3id.org/xapi/openedx/extension/attempt-started'
            ) as started,
            JSONExtractUInt(
                extensions, 'https://w3id.org/xapi/openedx/extension/attempt-completed'
            ) as ended,
            JSONExtract(event, 'result', 'score', 'raw', 'Nullable(Float64)') as earned,
            JSONExtract(
                event, 'result', 'score', 'max', 'Nullable(Float64)'
            ) as possible
        from {{ ref("xapi_events_all_parsed") }}
        where
            verb_id = 'http://adlnet.gov/expapi/verbs/scored'
            and position(object_id, '+type@skillable_xblock+block@') > 0
            and position(object_id, '/xblock/') > 0
            and instance_id > 0
    ),
    instances as (
        select
            instance_id,
            groupUniqArray(2)
            (tuple(ccx_id, actor_id, block_id, started, ended)) as owners,
            groupUniqArray(2)
            (tuple(earned, possible)) as scores
        from events
        group by instance_id
        having length(owners) = 1
    ),
    identified as (
        select
            instance_id,
            owners[1] .1 as ccx_id,
            owners[1] .2 as actor_id,
            owners[1] .3 as block_id,
            fromUnixTimestamp64Second(toInt64(owners[1] .4), 'UTC') as attempted_at,
            fromUnixTimestamp64Second(
                toInt64(owners[1] .5), 'UTC'
            ) as attempt_finished_at,
            length(scores) > 1 as conflicting_scores,
            scores[1] .1 as earned,
            scores[1] .2 as possible,
            length(scores) = 1
            and isFinite(earned)
            and isFinite(possible)
            and possible > 0
            and earned between 0 and possible as has_score
        from instances
        where owners[1] .4 > 0 and owners[1] .5 between owners[1] .4 and 4294967295
    ),
    scoped as (
        select
            i.* except (ccx_id, actor_id),
            i.ccx_id as ccx_id,
            i.actor_id as actor_id,
            c.institution_id as institution_id,
            c.master_course as master_course,
            concat(
                'block-v1:',
                substring(c.master_course, 11),
                substring(i.block_id, position(i.block_id, '+type@'))
            ) as master_block_id
        from identified as i
        inner join {{ ref("int_pss_class_scope") }} as c on i.ccx_id = c.ccx_id
        inner join
            {{ ref("int_pss_learner_class_context") }} as r
            on i.ccx_id = r.ccx_id
            and i.actor_id = r.actor_id
            and r.is_registered = 1
        where
            startsWith(
                i.block_id,
                concat(
                    'ccx-block-v1:',
                    substring(c.ccx_id, 8),
                    '+type@skillable_xblock+block@'
                )
            )
    )
select
    s.ccx_id as ccx_id,
    s.institution_id as institution_id,
    s.master_course as master_course,
    s.actor_id as actor_id,
    s.instance_id as instance_id,
    s.master_block_id as master_block_id,
    s.block_id as block_id,
    p.subsection_block_id as subsection_block_id,
    a.published_time as first_parent_observed_at,
    s.attempted_at as attempted_at,
    s.attempt_finished_at as attempt_finished_at,
    h.snapshot_id as attempt_catalog_snapshot_id,
    nullIf(c.activity_type, '') as catalog_activity_type,
    nullIf(c.snapshot_id, '') as catalog_snapshot_id,
    c.in_latest_publish as activity_in_latest_publish,
    multiIf(
        s.conflicting_scores,
        'conflicting_source_scores',
        s.has_score,
        'observed',
        'invalid_score'
    ) as score_status,
    if(
        score_status = 'observed', 100 * s.earned / nullIf(s.possible, 0), null
    ) as score_pct
from scoped as s
asof left join
    {{ ref("int_pss_assignment_publications") }} as a
    on s.master_course = a.master_course
    and s.attempted_at >= a.published_time
inner join
    {{ ref("int_pss_standalone_assessment_blocks") }} as p
    on s.master_course = p.master_course
    and a.snapshot_id = p.snapshot_id
    and s.master_block_id = p.component_block_id
asof left join
    {{ ref("int_pss_activity_type_history") }} as h
    on s.ccx_id = h.ccx_id
    and p.subsection_block_id = h.subsection_block_id
    and s.attempted_at >= h.valid_from
left join
    {{ ref("int_pss_activity_catalog") }} as c
    on s.ccx_id = c.ccx_id
    and p.subsection_block_id = c.subsection_block_id
where
    a.snapshot_status = 'observed'
    and h.snapshot_id = a.snapshot_id
    and h.activity_type = 'Lab'
    and (h.valid_until is null or s.attempted_at < h.valid_until)
