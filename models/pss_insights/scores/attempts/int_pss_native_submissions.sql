{{
    config(
        schema="pss_restricted",
        materialized="materialized_view",
        engine=aspects.get_engine("MergeTree()"),
        order_by="(ccx_id, actor_id, exam_attempt_id)",
        refreshable={"interval": var("pss_attempt_refresh", "EVERY 1 MINUTE")},
        tags=["pss_scores"],
    )
}}

-- Count each submitted edx-proctoring exam attempt once across xAPI redeliveries.
with
    statements as (
        select
            course_key as ccx_id,
            actor_id,
            event_id,
            splitByString('/xblock/', object_id)[-1] as object_key,
            JSONExtractString(event, 'object', 'definition', 'type') as exam_type,
            JSONExtractRaw(
                event, 'context', 'contextActivities', 'grouping', 1
            ) as attempt_group,
            JSONExtractRaw(attempt_group, 'definition', 'extensions') as extensions,
            JSONExtractRaw(
                extensions, 'http://id.tincanapi.com/extension/attempt-id'
            ) as numeric_id,
            if(
                toUInt64OrZero(numeric_id) > 0
                and toString(toUInt64OrZero(numeric_id)) = numeric_id,
                numeric_id,
                ''
            ) as exam_attempt_id,
            parseDateTime64BestEffortOrNull(
                JSONExtractString(
                    extensions,
                    'https://w3id.org/xapi/openedx/extension/attempt-started'
                ),
                6,
                'UTC'
            ) as attempted_at,
            parseDateTime64BestEffortOrNull(
                JSONExtractString(
                    extensions,
                    'https://w3id.org/xapi/openedx/extension/attempt-completed'
                ),
                6,
                'UTC'
            ) as attempt_finished_at
        from {{ ref("xapi_events_all_parsed") }}
        where
            verb_id = 'http://adlnet.gov/expapi/verbs/terminated'
            and position(object_id, '/xblock/') > 0
            and exam_type in (
                'https://w3id.org/xapi/openedx/activity/timed-assessment',
                'https://w3id.org/xapi/openedx/activity/proctored-assessment'
            )
            and JSONExtractString(attempt_group, 'definition', 'type')
            = 'http://adlnet.gov/expapi/activities/attempt'
            and course_key in (select ccx_id from {{ ref("int_pss_class_scope") }})
    ),
    scoped as (
        select
            s.*,
            assumeNotNull(c.master_course) as master_course,
            assumeNotNull(c.institution_id) as institution_id,
            multiIf(
                startsWith(
                    s.object_key,
                    concat(
                        'block-v1:',
                        substring(c.master_course, 11),
                        '+type@sequential+block@'
                    )
                ),
                s.object_key,
                startsWith(
                    s.object_key,
                    concat(
                        'ccx-block-v1:',
                        substring(c.ccx_id, 8),
                        '+type@sequential+block@'
                    )
                ),
                concat(
                    'block-v1:',
                    substring(c.master_course, 11),
                    substring(s.object_key, position(s.object_key, '+type@'))
                ),
                ''
            ) as master_block
        from statements as s
        inner join {{ ref("int_pss_class_scope") }} as c on s.ccx_id = c.ccx_id
    ),
    claims as (
        select
            ccx_id,
            master_course,
            institution_id,
            actor_id,
            master_block,
            exam_attempt_id,
            -- A malformed ID cannot name a sitting. Keep the statement for
            -- reporting coverage without confusing it with other malformed IDs.
            if(empty(exam_attempt_id), toString(event_id), '') as missing_id_statement,
            groupUniqArray(2)
            (tuple(exam_type, attempted_at, attempt_finished_at)) as variants,
            count() over (partition by exam_attempt_id) as ownership_claims
        from scoped
        group by
            ccx_id,
            master_course,
            institution_id,
            actor_id,
            master_block,
            exam_attempt_id,
            missing_id_statement
    ),
    submissions as (
        select
            *,
            length(variants) = 1 and ownership_claims = 1 as consistent,
            if(consistent, variants[1] .3, null) as finish_utc,
            if(consistent, variants[1] .2, null) as participation_utc,
            if(
                endsWith(variants[1] .1, '/timed-assessment'), 'timed', 'proctored'
            ) as mode
        from claims
    )
select
    s.ccx_id as ccx_id,
    s.institution_id as institution_id,
    s.master_course as master_course,
    s.actor_id as actor_id,
    s.exam_attempt_id as exam_attempt_id,
    if(
        notEmpty(ifNull(c.snapshot_id, '')) or notEmpty(ifNull(h.snapshot_id, '')),
        nullIf(s.master_block, ''),
        null
    ) as subsection_block_id,
    s.mode as mode,
    s.participation_utc as attempted_at,
    s.finish_utc as attempt_finished_at,
    if(linkage_status = 'linked', h.activity_type, null) as activity_type,
    if(linkage_status = 'linked', h.snapshot_id, null) as attempt_catalog_snapshot_id,
    nullIf(c.activity_type, '') as catalog_activity_type,
    nullIf(c.snapshot_id, '') as catalog_snapshot_id,
    c.in_latest_publish as activity_in_latest_publish,
    multiIf(
        empty(s.exam_attempt_id),
        'missing_attempt_identifier',
        not s.consistent,
        'conflicting_attempt',
        empty(s.master_block),
        'invalid_subsection_scope',
        s.participation_utc is null
        or s.finish_utc is null
        or s.finish_utc < s.participation_utc,
        'invalid_attempt_times',
        empty(ifNull(h.snapshot_id, ''))
        or (h.valid_until is not null and s.participation_utc >= h.valid_until),
        'activity_type_at_start_unavailable',
        h.activity_type not in ('Quiz', 'Lab', 'Final Exam'),
        'unsupported_activity_type',
        'linked'
    ) as linkage_status
from submissions as s
inner join
    {{ ref("int_pss_learner_class_context") }} as r
    on s.ccx_id = r.ccx_id
    and s.actor_id = r.actor_id
    and r.is_registered = 1
asof left join
    {{ ref("int_pss_activity_type_history") }} as h
    on s.ccx_id = h.ccx_id
    and s.master_block = h.subsection_block_id
    and ifNull(s.participation_utc, toDateTime64(0, 6, 'UTC')) >= h.valid_from
left join
    {{ ref("int_pss_activity_catalog") }} as c
    on s.ccx_id = c.ccx_id
    and s.master_block = c.subsection_block_id
where linkage_status != 'unsupported_activity_type'
