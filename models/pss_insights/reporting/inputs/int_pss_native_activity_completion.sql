{{ config(schema="pss_restricted") }}

with
    latest as (
        select
            ccx_id,
            user_id,
            snapshot_id,
            arraySort(arrayDistinct(subsection_block_ids)) as visible_ids,
            arraySort(arrayDistinct(completed_subsection_block_ids)) as complete_ids
        from {{ source("pss_event_sink", "pss_learner_subsection_completion") }}
        qualify observed_at = max(observed_at) over (partition by ccx_id, user_id)
    ),
    -- Accept identical retries. Conflicting observations at the same time
    -- cannot establish whether a learner has completed an activity.
    agreed as (
        select
            ccx_id,
            user_id,
            any(snapshot_id) as revision,
            any(visible_ids) as visible,
            any(complete_ids) as completed
        from latest
        group by ccx_id, user_id
        having uniqExact(tuple(snapshot_id, visible_ids, complete_ids)) = 1
    ),
    subsections as (
        select
            ccx_id,
            toString(user_id) as lms_user_id,
            revision,
            subsection_id,
            toNullable(has(completed, subsection_id)) as is_complete
        from agreed array
        join visible as subsection_id
        where hasAll(visible, completed)
    )
select
    c.institution_id as institution_id,
    c.ccx_id as ccx_id,
    c.snapshot_id as snapshot_id,
    c.subsection_block_id as subsection_block_id,
    assumeNotNull(r.actor_id) as actor_id,
    s.is_complete as is_complete
from subsections as s
inner join
    {{ ref("int_pss_roster_evidence") }} as r
    on s.ccx_id = r.ccx_id
    and s.lms_user_id = r.lms_user_id
inner join
    {{ ref("int_pss_activity_catalog") }} as c
    on s.ccx_id = c.ccx_id
    and s.revision = c.snapshot_id
    and s.subsection_id = c.subsection_block_id
where
    r.is_registered
    and r.identity_status = 'resolved'
    and notEmpty(r.actor_id)
    and c.in_latest_publish
    -- The LMS outline supplies delivery for a Quiz or Lab made of native
    -- problems. Provider launches and a timed Final's submission are separate events.
    and c.activity_type in ('Quiz', 'Lab')
    and (c.master_course, c.snapshot_id, c.subsection_block_id) in (
        select master_course, snapshot_id, subsection_block_id
        from {{ ref("int_pss_subsection_assignments") }}
        where
            problem_count > 0 and lti_consumer_count = 0 and skillable_xblock_count = 0
    )
