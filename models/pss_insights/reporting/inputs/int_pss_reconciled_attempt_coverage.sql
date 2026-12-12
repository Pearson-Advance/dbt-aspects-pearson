{{ config(schema="pss_restricted", tags=["pss_reporting"]) }}

-- Compare candidate source IDs before applying dbt's participation policy. Match
-- the learner as well as the attempt ID so reassigned records cannot close a gap.
with
    source_activities as (
        select
            ccx_id,
            institution_id,
            snapshot_id,
            observed_at,
            activity .1 as subsection_block_id,
            activity .2 as provider,
            activity .3 as source_attempts,
            activity .4 as unresolved_users,
            arrayFilter(
                x -> x .1 = activity .1 and x .2 = activity .2, attempt_starts
            ) as date_observations,
            arrayMap(
                x -> tuple(x .1, parseDateTime64BestEffortOrNull(x .2, 6, 'UTC')),
                date_observations[1] .3
            ) as source_dates
        from {{ ref("int_pss_class_reconciliation") }} array
        join activities as activity
        qualify count() over (partition by ccx_id, subsection_block_id) = 1
    ),
    landed as (
        select
            a.institution_id as institution_id,
            a.ccx_id as ccx_id,
            a.subsection_block_id as subsection_block_id,
            arraySort(
                groupArray(
                    tuple(
                        if(
                            a.provider = 'native'
                            and a.mode not in ('timed', 'proctored'),
                            a.mode,
                            a.provider
                        ),
                        a.exam_attempt_id,
                        assumeNotNull(r.lms_user_id)
                    )
                )
            ) as attempt_ids,
            arraySort(
                groupArray(
                    tuple(a.exam_attempt_id, toDateTime64(a.attempted_at, 6, 'UTC'))
                )
            ) as attempt_dates
        from {{ ref("rpt_pss_activity_attempts") }} as a
        inner join
            {{ ref("int_pss_roster_evidence") }} as r
            on a.ccx_id = r.ccx_id
            and a.actor_id = r.actor_id
        where r.is_registered = 1 and r.identity_status = 'resolved'
        group by a.institution_id, a.ccx_id, a.subsection_block_id
    )
select
    s.institution_id as institution_id,
    s.ccx_id as ccx_id,
    s.snapshot_id as snapshot_id,
    s.subsection_block_id as subsection_block_id,
    s.observed_at as checked_at,
    s.provider = 'native'
    and length(s.date_observations) = 1
    and arrayAll(x -> x .2 is not null, s.source_dates)
    and arraySort(arrayMap(x -> x .1, s.source_dates))
    = arraySort(arrayMap(x -> x .1, s.source_attempts))
    and arraySort(s.source_dates) = l.attempt_dates as start_times_match
from source_activities as s
inner join
    {{ ref("int_pss_activity_catalog") }} as c
    on s.ccx_id = c.ccx_id
    and s.institution_id = c.institution_id
    and s.snapshot_id = c.snapshot_id
    and s.subsection_block_id = c.subsection_block_id
left join
    landed as l
    on s.institution_id = l.institution_id
    and s.ccx_id = l.ccx_id
    and s.subsection_block_id = l.subsection_block_id
where
    c.in_latest_publish
    and (s.provider, c.activity_type) in (
        ('native', 'Quiz'),
        ('native', 'Lab'),
        ('native', 'Final Exam'),
        ('measureup', 'Practice Exam')
    )
    and empty(s.unresolved_users)
    and arrayAll(x -> notEmpty(x .1) and notEmpty(x .2), s.source_attempts)
    and length(arrayDistinct(arrayMap(x -> x .1, s.source_attempts)))
    = length(s.source_attempts)
    and arraySort(arrayMap(x -> tuple(s.provider, x .1, x .2), s.source_attempts))
    = l.attempt_ids
