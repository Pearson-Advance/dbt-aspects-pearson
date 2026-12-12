{{ config(schema="pss_restricted", tags=["pss_scores"]) }}

-- The source revision identifies regrades independently of queue delivery order.
with
    events as (
        select
            course_key as ccx_id,
            actor_id,
            splitByString('/xblock/', object_id)[-1] as block_key,
            concat(
                'ccx-block-v1:', substring(ccx_id, 8), '+type@sequential+block@'
            ) as ccx_prefix,
            substring(block_key, length(ccx_prefix) + 1) as block_id,
            concat(
                'block-v1:',
                splitByString('+ccx@', substring(ccx_id, 8))[1],
                '+type@sequential+block@',
                block_id
            ) as subsection_block_id,
            JSONExtractRaw(event, 'result', 'extensions') as extensions,
            JSONExtractRaw(
                extensions, 'http://id.tincanapi.com/extension/attempt-id'
            ) as exam_attempt_id,
            JSONExtractRaw(
                extensions, 'https://w3id.org/xapi/openedx/extension/grade-revision'
            ) as raw_revision,
            toUInt64OrZero(raw_revision) as revision,
            JSONExtractRaw(
                extensions, 'https://w3id.org/xapi/openedx/extension/grade-status'
            ) as grade_status,
            JSONHas(event, 'result', 'score') as has_score,
            {{ pss_grade_decimal("JSONExtractRaw(event, 'result', 'score', 'raw')") }}
            as earned,
            {{ pss_grade_decimal("JSONExtractRaw(event, 'result', 'score', 'max')") }}
            as possible
        from {{ ref("xapi_events_all_parsed") }}
        where
            verb_id = 'http://adlnet.gov/expapi/verbs/scored'
            and startsWith(ccx_id, 'ccx-v1:')
            and notEmpty(actor_id)
            and position(object_id, '/xblock/') > 0
            and startsWith(block_key, ccx_prefix)
            and notEmpty(block_id)
            and JSONExtractString(event, 'object', 'definition', 'type')
            = 'http://adlnet.gov/expapi/activities/assessment'
            and toUInt64OrZero(exam_attempt_id) > 0
            and toString(toUInt64OrZero(exam_attempt_id)) = exam_attempt_id
            and revision > 0
            and toString(revision) = raw_revision
    ),
    latest as (
        select
            ccx_id,
            actor_id,
            subsection_block_id,
            exam_attempt_id,
            revision,
            groupUniqArray(2)
            (tuple(earned, possible, grade_status, has_score)) as grades
        from events
        group by ccx_id, actor_id, subsection_block_id, exam_attempt_id, revision
        qualify
            revision = max(revision) over (
                partition by ccx_id, actor_id, subsection_block_id, exam_attempt_id
            )
    )
select
    ccx_id,
    actor_id,
    subsection_block_id,
    exam_attempt_id,
    revision,
    multiIf(
        length(grades) != 1,
        'conflicting_source_scores',
        grades[1] .3 = '"withheld"' and not grades[1] .4,
        'withheld',
        empty(grades[1] .3)
        and grades[1] .2 > 0
        and grades[1] .1 between 0 and grades[1] .2,
        'observed',
        'invalid_score'
    ) as score_status,
    if(
        score_status = 'observed',
        divideDecimal(grades[1] .1, nullIf(grades[1] .2, 0), 36) * 100,
        null
    ) as score_pct
from latest
