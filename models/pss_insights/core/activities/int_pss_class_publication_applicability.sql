{{ config(tags=["pss_insights", "pss_insights_activities"]) }}

with
    publications as (
        select
            master_course,
            snapshot_id,
            published_time,
            arrayMap(s -> s.subsection_block_id, subsections) as subsection_ids
        from {{ ref("int_pss_assignment_publications") }}
        where snapshot_status = 'observed'
    ),
    observations as (
        -- A schedule change can replace the class selection within one master revision.
        select course_key, ccx_id, snapshot_id, arraySort(subsection_block_ids) as items
        from {{ source("pss_event_sink", "pss_ccx_visible_subsections") }}
        qualify
            observed_at
            = max(observed_at) over (partition by course_key, ccx_id, snapshot_id)
    ),
    captured_rules as (
        select
            o.ccx_id as ccx_id,
            p.master_course as master_course,
            p.snapshot_id as snapshot_id,
            p.published_time as published_time,
            if(uniqExact(o.items) = 1, any(o.items), []) as allowed_subsections,
            multiIf(
                uniqExact(o.items) != 1
                or not hasAll(p.subsection_ids, allowed_subsections),
                'invalid_applicability',
                empty(allowed_subsections),
                'empty',
                'include_subsection'
            ) as scope_rule
        from observations as o
        inner join
            publications as p
            on p.master_course = o.course_key
            and p.snapshot_id = o.snapshot_id
        inner join
            {{ ref("int_pss_class_scope") }} as c
            on c.ccx_id = o.ccx_id
            and c.master_course = o.course_key
        group by
            o.ccx_id, p.master_course, p.snapshot_id, p.published_time, p.subsection_ids
    ),
    approvals as (
        select
            master_course,
            ccx_id,
            snapshot_id,
            any(rule) as scope_rule,
            groupUniqArrayIf(
                subsection_block_id, notEmpty(subsection_block_id)
            ) as allowed_subsections,
            uniqExact(rule) = 1
            and multiIf(
                scope_rule = 'inherit_master',
                empty(allowed_subsections),
                scope_rule = 'empty',
                notEmpty(ccx_id)
                and notEmpty(snapshot_id)
                and empty(allowed_subsections),
                scope_rule = 'include_subsection',
                notEmpty(ccx_id)
                and notEmpty(snapshot_id)
                and countIf(empty(subsection_block_id)) = 0,
                false
            ) as valid
        from
            (
                {{
                    pss_optional_input(
                        var("pss_class_applicability_model", none),
                        {
                            "master_course": "String",
                            "ccx_id": "String",
                            "snapshot_id": "String",
                            "rule": "String",
                            "subsection_block_id": "String",
                        },
                    )
                }}
            )
        group by master_course, ccx_id, snapshot_id
    ),
    candidates as (
        select
            c.ccx_id as ccx_id,
            p.master_course as master_course,
            p.snapshot_id as snapshot_id,
            if(
                a.valid and hasAll(p.subsection_ids, a.allowed_subsections),
                a.scope_rule,
                'invalid_applicability'
            ) as scope_rule,
            a.allowed_subsections as allowed_subsections,
            2 * notEmpty(a.ccx_id) + notEmpty(a.snapshot_id) as priority
        from {{ ref("int_pss_class_scope") }} as c
        inner join publications as p on c.master_course = p.master_course
        inner join approvals as a on a.master_course = p.master_course
        left join
            (
                select
                    master_course,
                    ccx_id,
                    min(published_time) as first_captured_revision,
                    1 as captured
                from captured_rules
                group by master_course, ccx_id
            ) as first_capture
            on first_capture.master_course = p.master_course
            and first_capture.ccx_id = c.ccx_id
        where
            (
                a.ccx_id = c.ccx_id
                or (
                    empty(a.ccx_id)
                    and (c.ccx_id, c.master_course) not in (
                        select ccx_id, master_course
                        from approvals
                        where notEmpty(ccx_id)
                    )
                )
            )
            and (a.snapshot_id = p.snapshot_id or empty(a.snapshot_id))
            -- Preserve previously approved historical inheritance before the first
            -- capture.
            -- A blanket legacy rule cannot vouch for a subsequent unobserved schedule.
            and (
                notEmpty(a.snapshot_id)
                or not ifNull(first_capture.captured, 0)
                or p.published_time < first_capture.first_captured_revision
            )

        union all

        select
            ccx_id,
            master_course,
            snapshot_id,
            scope_rule,
            allowed_subsections,
            4 as priority
        from captured_rules
    )
select ccx_id, master_course, snapshot_id, scope_rule, allowed_subsections
from candidates
qualify
    row_number() over (
        partition by ccx_id, master_course, snapshot_id order by priority desc
    )
    = 1
