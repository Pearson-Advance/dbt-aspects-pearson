{{
    config(
        materialized="materialized_view",
        engine=aspects.get_engine("MergeTree()"),
        order_by="(institution_id, ccx_id, actor_id, subsection_block_id, attempt_key)",
        refreshable={
            "interval": var("pss_attempt_refresh", "EVERY 1 MINUTE"),
            "depends_on": [
                target.schema ~ "_pss_restricted.int_pss_native_submissions_mv",
            ],
            "depends_on_validation": true,
        },
        post_hook=[
            "system refresh view {{ this.schema }}.{{ this.identifier }}_mv",
            "system wait view {{ this.schema }}.{{ this.identifier }}_mv",
        ],
        tags=["pss_scores"],
    )
}}

with
    notEmpty(ifNull(u.master_course, '')) as has_score_override,
    notEmpty(ifNull(r.master_course, '')) as has_eligibility_override,
    legacy_scope as (
        -- A missing historical type prevents an exact override match. Keep the
        -- possible legacy sitting without attributing it to its current type.
        select
            master_course, required_state, required_mode, max(final) as possible_final
        from {{ ref("int_pss_measureup_attempt_rules") }}
        where valid_rule and participation = 1
        group by master_course, required_state, required_mode
    ),
    linked as (
        select
            e.*,
            lowerUTF8(trim(ifNull(e.raw_state, ''))) as flow_state,
            lowerUTF8(trim(ifNull(e.raw_mode, ''))) as mode,
            parseDateTime64BestEffortOrNull(
                e.raw_finish, 6, 'UTC'
            ) as attempt_finished_at,
            parseDateTime64BestEffortOrNull(
                e.exam_last_updated, 6, 'UTC'
            ) as version_updated_at,
            toFloat64OrNull(e.raw_score) as observed_score,
            toFloat64OrNull(e.raw_cut_score) as observed_cut_score
        from {{ ref("int_pss_measureup_attempt_attribution") }} as e
        where e.resolved_link_status = 'linked'
    )
select
    assumeNotNull(e.ccx_id) as ccx_id,
    assumeNotNull(e.institution_id) as institution_id,
    assumeNotNull(e.master_course) as master_course,
    assumeNotNull(e.actor_id) as actor_id,
    assumeNotNull(e.subsection_block_id) as subsection_block_id,
    e.type_at_start as activity_type,
    e.classification_status as classification_status,
    e.snapshot_at_start as attempt_catalog_snapshot_id,
    e.activity_type as catalog_activity_type,
    e.catalog_snapshot_id as catalog_snapshot_id,
    e.activity_in_latest_publish as activity_in_latest_publish,
    'measureup' as provider,
    concat('measureup:', e.exam_attempt_id) as attempt_key,
    e.exam_attempt_id as exam_attempt_id,
    e.exam_test_id as exam_test_id,
    e.lti_launch_event_id as lti_launch_event_id,
    e.launch_block_id as launch_block_id,
    e.first_parent_observed_at as first_parent_observed_at,
    e.master_block_id as master_block_id,
    e.raw_mode as raw_mode,
    e.mode as mode,
    e.raw_state as raw_state,
    e.flow_state as flow_state,
    e.attempted_at as attempted_at,
    e.attempt_finished_at as attempt_finished_at,
    e.flow_state = 'finished'
    and e.attempt_finished_at is not null
    and (
        e.attempted_at is null or e.attempt_finished_at >= e.attempted_at
    ) as is_finished,
    n.attempt_number as provider_attempt_number,
    e.raw_score as raw_score,
    multiIf(
        not has_score_override,
        'fraction',
        u.valid_policy,
        nullIf(u.approved_unit, ''),
        null
    ) as score_unit,
    multiIf(
        empty(trim(ifNull(e.raw_score, ''))),
        'missing_score',
        e.observed_score is null
        or not isFinite(e.observed_score)
        or e.observed_score < 0
        or e.observed_score > 100,
        'invalid_score',
        e.observed_score = 0,
        'observed',
        score_unit is null,
        'score_unit_unconfirmed',
        score_unit = 'fraction' and e.observed_score > 1,
        'invalid_score',
        'observed'
    ) as score_status,
    if(
        score_status = 'observed',
        -- The persisted decimal has two places. Remove multiplication noise
        -- before comparing a fractional score with an integer pass mark.
        if(score_unit = 'fraction', round(e.observed_score * 100, 8), e.observed_score),
        null
    ) as score_pct,
    multiIf(
        lower(trim(ifNull(e.raw_passed, ''))) in ('true', '1'),
        toBool(1),
        lower(trim(ifNull(e.raw_passed, ''))) in ('false', '0'),
        toBool(0),
        null
    ) as is_passed,
    nullIf(e.catalog_test_id, '') as catalog_test_id,
    e.version_updated_at as version_updated_at,
    if(
        e.observed_cut_score between 0 and 100, e.observed_cut_score, null
    ) as catalog_cut_score,
    multiIf(
        empty(ifNull(e.catalog_test_id, '')) or e.version_updated_at is null,
        'missing_test_version',
        e.version_conflict,
        'conflicting_version_history',
        e.attempted_at is null,
        'missing_start_time',
        e.version_updated_at > e.attempted_at,
        'version_after_start',
        if(
            has_score_override,
            not u.valid_policy or u.version_pairing != 1,
            not ifNull(e.version_product_matches, false)
            or ifNull(e.type_at_start, '') != 'Practice Exam'
        ),
        'version_pairing_unconfirmed',
        catalog_cut_score is null,
        'invalid_version_mark',
        'verified'
    ) as version_status,
    if(version_status = 'verified', catalog_cut_score, null) as cut_score,
    multiIf(
        e.classification_status != 'classified',
        e.classification_status,
        has_eligibility_override and not r.valid_rule,
        'invalid_eligibility_rule',
        e.flow_state = 'finished' and not is_finished,
        'finish_time_unverified',
        not has_eligibility_override and e.flow_state = 'started',
        'unfinished_attempt',
        not has_eligibility_override and e.flow_state != 'finished',
        'unrecognized_flow_state',
        not has_eligibility_override
        and e.mode not in ('training', 'practice', 'certification'),
        'unrecognized_mode',
        not has_eligibility_override and e.mode = 'certification',
        'ineligible_mode',
        'approved'
    ) as eligibility_status,
    multiIf(
        eligibility_status = 'ineligible_mode',
        toUInt8(0),
        eligibility_status = 'approved',
        if(has_eligibility_override, r.participation, 1),
        null
    ) as is_participation,
    multiIf(
        e.type_at_start != 'Practice Exam' or eligibility_status = 'ineligible_mode',
        toUInt8(0),
        eligibility_status != 'approved',
        null,
        if(has_eligibility_override, r.practice, 1)
    ) as is_eligible_practice,
    multiIf(
        e.type_at_start is null and not ifNull(legacy.possible_final, 0),
        toUInt8(0),
        e.type_at_start != 'Final Exam',
        toUInt8(0),
        eligibility_status != 'approved',
        null,
        r.final
    ) as is_qualifying_final,
    multiIf(
        e.type_at_start = 'Final Exam',
        is_qualifying_final,
        e.type_at_start = 'Practice Exam',
        is_eligible_practice,
        is_participation
    ) as sequence_eligibility,
    multiIf(
        sequence_eligibility is null,
        'eligibility_unavailable',
        sequence_eligibility = 0,
        'ineligible',
        e.attempted_at is null,
        'start_time_unavailable',
        empty(ifNull(e.catalog_test_id, '')),
        'test_version_unavailable',
        empty(e.mode),
        'mode_unavailable',
        'numbered'
    ) as numbering_status,
    if(
        numbering_status = 'numbered',
        row_number() over (
            partition by
                e.ccx_id,
                e.actor_id,
                e.subsection_block_id,
                e.exam_test_id,
                e.mode,
                numbering_status
            order by
                e.attempted_at, toUInt64OrZero(e.exam_attempt_id), e.exam_attempt_id
        ),
        null
    ) as attempt_number
from linked as e
left join
    {{ ref("mart_measureup_attempt_numbering") }} as n
    on n.exam_attempt_id = e.exam_attempt_id
left join
    {{ ref("int_pss_measureup_score_units") }} as u on u.master_course = e.master_course
left join
    {{ ref("int_pss_measureup_attempt_rules") }} as r
    on r.master_course = e.master_course
    and r.activity_type = e.type_at_start
    and r.required_state = e.flow_state
    and r.required_mode = e.mode
left join
    legacy_scope as legacy
    on legacy.master_course = e.master_course
    and legacy.required_state = e.flow_state
    and legacy.required_mode = e.mode
where
    e.type_at_start = 'Practice Exam'
    or (has_eligibility_override and r.valid_rule)
    or (e.type_at_start is null and notEmpty(ifNull(legacy.master_course, '')))

union all

-- A grade can update only its matching submitted sitting. A missing grade retains the
-- submission.
select
    n.ccx_id as ccx_id,
    institution_id,
    master_course,
    n.actor_id as actor_id,
    assumeNotNull(n.subsection_block_id) as subsection_block_id,
    activity_type,
    'classified' as classification_status,
    attempt_catalog_snapshot_id,
    catalog_activity_type,
    catalog_snapshot_id,
    activity_in_latest_publish,
    'native' as provider,
    concat('native:', n.exam_attempt_id) as attempt_key,
    n.exam_attempt_id as exam_attempt_id,
    null as exam_test_id,
    null as lti_launch_event_id,
    null as launch_block_id,
    null as first_parent_observed_at,
    n.subsection_block_id as master_block_id,
    mode as raw_mode,
    mode,
    'submitted' as raw_state,
    'submitted' as flow_state,
    attempted_at,
    attempt_finished_at,
    true as is_finished,
    null as provider_attempt_number,
    toString(g.score_pct) as raw_score,
    if(g.score_pct is not null, 'percent', null) as score_unit,
    if(
        empty(ifNull(g.score_status, '')), 'missing_score', g.score_status
    ) as score_status,
    toFloat64OrNull(toString(g.score_pct)) as score_pct,
    if(
        n.activity_type = 'Final Exam', g.score_pct >= policy.pass_mark_pct, null
    ) as is_passed,
    null as catalog_test_id,
    null as version_updated_at,
    null as catalog_cut_score,
    'not_applicable' as version_status,
    if(
        n.activity_type = 'Final Exam',
        toFloat64OrNull(toString(policy.pass_mark_pct)),
        null
    ) as cut_score,
    'approved' as eligibility_status,
    toUInt8(1) as is_participation,
    toUInt8(0) as is_eligible_practice,
    toUInt8(activity_type = 'Final Exam') as is_qualifying_final,
    toUInt8(1) as sequence_eligibility,
    'numbered' as numbering_status,
    row_number() over (
        partition by n.ccx_id, n.actor_id, n.subsection_block_id
        order by attempted_at, toUInt64(n.exam_attempt_id), attempt_key
    ) as attempt_number
from {{ ref("int_pss_native_submissions") }} as n
left join
    {{ ref("int_pss_native_sitting_grades") }} as g
    on g.ccx_id = n.ccx_id
    and g.actor_id = n.actor_id
    and g.subsection_block_id = n.subsection_block_id
    and g.exam_attempt_id = n.exam_attempt_id
asof left join
    {{ ref("int_pss_ccx_pass_mark_history") }} as policy
    on n.ccx_id = policy.ccx_id
    and assumeNotNull(n.attempted_at) >= policy.valid_from
where linkage_status = 'linked'

union all

select
    ccx_id,
    assumeNotNull(institution_id) as institution_id,
    assumeNotNull(master_course) as master_course,
    actor_id,
    assumeNotNull(subsection_block_id) as subsection_block_id,
    'Lab' as activity_type,
    'classified' as classification_status,
    attempt_catalog_snapshot_id,
    catalog_activity_type,
    catalog_snapshot_id,
    activity_in_latest_publish,
    'skillable' as provider,
    concat('skillable:', toString(instance_id)) as attempt_key,
    toString(instance_id) as exam_attempt_id,
    null as exam_test_id,
    null as lti_launch_event_id,
    block_id as launch_block_id,
    first_parent_observed_at,
    master_block_id,
    null as raw_mode,
    '' as mode,
    'scored' as raw_state,
    'scored' as flow_state,
    attempted_at,
    attempt_finished_at,
    true as is_finished,
    null as provider_attempt_number,
    toString(score_pct) as raw_score,
    'percent' as score_unit,
    score_status,
    score_pct,
    null as is_passed,
    null as catalog_test_id,
    null as version_updated_at,
    null as catalog_cut_score,
    'not_applicable' as version_status,
    null as cut_score,
    'approved' as eligibility_status,
    toUInt8(1) as is_participation,
    toUInt8(0) as is_eligible_practice,
    toUInt8(0) as is_qualifying_final,
    toUInt8(1) as sequence_eligibility,
    'numbered' as numbering_status,
    row_number() over (
        partition by ccx_id, actor_id, subsection_block_id
        order by attempted_at, instance_id
    ) as attempt_number
from {{ ref("int_pss_skillable_submissions") }}

union all

select
    ccx_id,
    assumeNotNull(institution_id) as institution_id,
    assumeNotNull(master_course) as master_course,
    actor_id,
    subsection_block_id,
    'Quiz' as activity_type,
    'classified' as classification_status,
    attempt_catalog_snapshot_id,
    catalog_activity_type,
    catalog_snapshot_id,
    activity_in_latest_publish,
    'native' as provider,
    attempt_key,
    attempt_key as exam_attempt_id,
    null as exam_test_id,
    null as lti_launch_event_id,
    null as launch_block_id,
    null as first_parent_observed_at,
    problem_block_id as master_block_id,
    'capa' as raw_mode,
    'capa' as mode,
    'submitted' as raw_state,
    'submitted' as flow_state,
    submitted_at as attempted_at,
    submitted_at as attempt_finished_at,
    true as is_finished,
    attempt_number as provider_attempt_number,
    toString(score_pct) as raw_score,
    'percent' as score_unit,
    score_status,
    score_pct,
    null as is_passed,
    null as catalog_test_id,
    null as version_updated_at,
    null as catalog_cut_score,
    'not_applicable' as version_status,
    null as cut_score,
    'approved' as eligibility_status,
    toUInt8(1) as is_participation,
    toUInt8(0) as is_eligible_practice,
    toUInt8(0) as is_qualifying_final,
    toUInt8(1) as sequence_eligibility,
    'source_ordinal' as numbering_status,
    attempt_number
from {{ ref("int_pss_capa_quiz_submissions") }}
