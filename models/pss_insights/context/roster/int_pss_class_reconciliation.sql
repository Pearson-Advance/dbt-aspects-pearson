{{ config(schema="pss_restricted", tags=["pss_context"]) }}

-- The producer checks every licensed member and the supported provider scopes in
-- one source observation. A newer unusable observation supersedes an older one.
with
    recent as (
        select *
        from {{ source("pss_event_sink", "pss_class_reconciliation") }}
        where observed_at >= {{ pss_snapshot_time() }} - interval 2 hour
        qualify observed_at = max(observed_at) over (partition by ccx_id)
    ),
    snapshots as (
        select
            ccx_id,
            any(institution_id) as source_institution,
            any(institution_ccx_id) as source_class,
            any(snapshot_id) as revision,
            max(observed_at) as checked_at,
            any(roster) as source_roster,
            any(activities) as activities_checked,
            if(
                uniqExact(attempt_starts) = 1, any(attempt_starts), []
            ) as starts_checked,
            uniqExact(
                tuple(
                    institution_id, institution_ccx_id, snapshot_id, roster, activities
                )
            )
            = 1 as unambiguous
        from recent
        group by ccx_id
    ),
    members as (
        select
            ccx_id,
            arraySort(
                groupArray(
                    tuple(enrollment_key, ifNull(lms_user_id, ''), ifNull(actor_id, ''))
                )
            ) as landed_roster
        from {{ ref("int_pss_roster_evidence") }} array
        join source_enrollment_keys as enrollment_key
        where is_registered = 1
        group by ccx_id
    )
select
    s.ccx_id as ccx_id,
    c.institution_id as institution_id,
    s.checked_at as observed_at,
    s.unambiguous
    and s.checked_at <= {{ pss_snapshot_time() }}
    and notEmpty(s.revision)
    and notEmpty(s.source_class)
    and s.source_class = ifNull(c.institution_ccx_id, '')
    and notEmpty(s.source_institution)
    and s.source_institution = ifNull(c.institution_id, '')
    and arrayAll(
        x -> notEmpty(x .1) and notEmpty(x .2) and notEmpty(x .3), s.source_roster
    )
    and length(arrayDistinct(arrayMap(x -> x .1, s.source_roster)))
    = length(s.source_roster)
    and arraySort(
        arrayMap(
            x -> tuple(concat('licensed_enrollment:', x .1), x .2, x .3),
            s.source_roster
        )
    )
    = m.landed_roster as roster_matches,
    if(roster_matches, s.revision, '') as snapshot_id,
    if(roster_matches, s.activities_checked, []) as activities,
    if(roster_matches, s.starts_checked, []) as attempt_starts
from snapshots as s
inner join {{ ref("int_pss_class_context") }} as c on s.ccx_id = c.ccx_id
left join members as m on s.ccx_id = m.ccx_id
where c.class_scope_status = 'in_scope'
