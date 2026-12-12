{{
    config(
        materialized="materialized_view",
        engine=aspects.get_engine("MergeTree()"),
        order_by="(coalesce(institution_id, ''), ccx_id, subsection_block_id)",
        refreshable={
            "interval": var("pss_snapshot_refresh", "EVERY 5 MINUTE"),
            "depends_on": [target.schema ~ ".rpt_pss_class_activity_delivery_mv"],
            "depends_on_validation": true,
        },
        tags=["pss_reporting"],
    )
}}

-- Group the dates of each eligible learner's sittings together. The public
-- reporting relation needs neither their identity nor the restricted gap records.
with
    activities as (select * from {{ ref("rpt_pss_class_activity_delivery") }}),
    candidates as (
        select
            a.institution_id as institution_id,
            a.ccx_id as ccx_id,
            a.subsection_block_id as subsection_block_id,
            a.snapshot_id as snapshot_id,
            s.actor_id as actor_id,
            s.attempted_at as attempted_at,
            if(
                a.snapshot_id = s.attempt_catalog_snapshot_id,
                s.is_participation = 1,
                null
            ) as qualifies,
            s.score_pct as score_pct
        from {{ ref("rpt_pss_activity_attempts") }} as s
        inner join
            activities as a
            on a.institution_id = s.institution_id
            and a.ccx_id = s.ccx_id
            and a.subsection_block_id = s.subsection_block_id
        where
            (s.is_participation = 1 or s.is_participation is null)
            and (
                empty(ifNull(s.attempt_catalog_snapshot_id, ''))
                or a.snapshot_id = s.attempt_catalog_snapshot_id
            )
        union all
        -- An unattributed sitting can affect any matching activity in its class.
        select
            a.institution_id,
            a.ccx_id,
            a.subsection_block_id,
            a.snapshot_id,
            g.actor_id,
            g.attempted_at,
            null,
            null
        from {{ ref("int_pss_reporting_attempt_gaps") }} as g
        inner join
            activities as a
            on a.institution_id = g.institution_id
            and a.ccx_id = g.ccx_id
            and a.activity_type = g.activity_type
        where
            empty(ifNull(g.subsection_block_id, ''))
            or g.subsection_block_id = a.subsection_block_id
    ),
    by_member as (
        select
            institution_id,
            ccx_id,
            subsection_block_id,
            snapshot_id,
            groupArray(tuple(attempted_at, qualifies, score_pct)) as member_sittings
        from candidates
        where
            (ccx_id, actor_id)
            in (select ccx_id, actor_id from {{ ref("int_pss_reporting_roster") }})
        group by institution_id, ccx_id, subsection_block_id, snapshot_id, actor_id
    ),
    by_activity as (
        select
            institution_id,
            ccx_id,
            subsection_block_id,
            snapshot_id,
            groupArray(member_sittings) as sittings
        from by_member
        group by institution_id, ccx_id, subsection_block_id, snapshot_id
    ),
    coverage as (
        select
            institution_id,
            ccx_id,
            subsection_block_id,
            snapshot_id,
            groupUniqArray(
                tuple(coverage_start, if(full_history, verified_through, coverage_end))
            ) as intervals
        from {{ ref("int_pss_reporting_coverage") }}
        group by institution_id, ccx_id, subsection_block_id, snapshot_id
    )
select
    a.institution_id as institution_id,
    a.ccx_id as ccx_id,
    a.master_course as master_course,
    a.snapshot_id as snapshot_id,
    a.subsection_block_id as subsection_block_id,
    a.activity_type as activity_type,
    a.registered_learners as registered_learners,
    b.sittings as sittings,
    c.intervals as intervals
from activities as a
left join
    by_activity as b using (institution_id, ccx_id, snapshot_id, subsection_block_id)
left join coverage as c using (institution_id, ccx_id, snapshot_id, subsection_block_id)
