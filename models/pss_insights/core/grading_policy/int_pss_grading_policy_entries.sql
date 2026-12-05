{{ config(tags=["pss_insights", "pss_insights_grading_policy"]) }}

with
    versions as (
        select
            course_key,
            snapshot_id,
            uniqExact(arraySort(grading_weights)) as variants,
            any(arraySort(grading_weights)) as weights
        from {{ source("pss_event_sink", "pss_subsection_assignment_types") }}
        where grading_weights_observed = 1
        group by course_key, snapshot_id
    ),
    current_weights as (
        select
            p.master_course as master_course,
            p.snapshot_id as snapshot_id,
            if(v.variants = 1, v.weights, []) as weights
        from {{ ref("int_pss_master_publication") }} as p
        inner join
            versions as v
            on v.course_key = p.master_course
            and v.snapshot_id = p.snapshot_id
        where
            p.publication_status = 'observed'
            and (v.variants != 1 or notEmpty(v.weights))
    ),
    grades as (
        select
            master_course,
            snapshot_id,
            item.assignment_type as assignment_type,
            if(notEmpty(item.assignment_type), item.weight_percent, null) as weight
        from
            current_weights
            -- Preserve a conflicting observation as an invalid entry.
            left array
        join weights as item
    ),
    mapped as (
        select
            g.master_course as master_course,
            g.snapshot_id as snapshot_id,
            g.assignment_type as assignment_type,
            {{ pss_assignment_type("g.assignment_type", "m") }} as activity_type,
            g.weight as weight
        from grades as g
        left join
            {{ ref("int_pss_assignment_type_overrides") }} as m
            on m.master_course = g.master_course
            and m.assignment_type = g.assignment_type
    ),
    published as (
        select
            master_course,
            snapshot_id,
            activity_type,
            if(
                uniqExact(assignment_type) = count()
                and countIf(isFinite(weight) and weight between 0 and 100) = count(),
                sum(weight),
                null
            ) as published_weight
        from mapped
        group by master_course, snapshot_id, activity_type
    ),
    configured as (select * from {{ ref("int_pss_configured_grading_policy") }}),
    final_rules as (
        select
            master_course,
            if(count() = 1, any(final_exam_pass_rule), 'ambiguous_rule') as pass_rule,
            any(final_exam_pass_mark) as pass_mark
        from configured
        where activity_type = 'Final Exam'
        group by master_course
    )
select
    p.master_course as master_course,
    p.activity_type as activity_type,
    p.published_weight as weight,
    if(
        p.activity_type = 'Final Exam',
        if(
            ifNull(r.pass_rule, '') in ('', 'native_pass_mark'),
            'openedx_course_passing_grade',
            r.pass_rule
        ),
        null
    ) as final_exam_pass_rule,
    if(
        p.activity_type = 'Final Exam'
        and final_exam_pass_rule != 'openedx_course_passing_grade',
        r.pass_mark,
        null
    ) as final_exam_pass_mark,
    'studio' as weight_source,
    p.snapshot_id as snapshot_id
from published as p
left join final_rules as r on r.master_course = p.master_course
union all
select
    master_course,
    activity_type,
    weight,
    final_exam_pass_rule,
    final_exam_pass_mark,
    'configuration' as weight_source,
    cast(null as Nullable(String)) as snapshot_id
from configured
-- Retain legacy policy only until this master has supplied published weights.
where master_course not in (select course_key from versions)
