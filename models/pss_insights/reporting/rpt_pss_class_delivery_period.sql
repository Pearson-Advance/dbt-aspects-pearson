-- Parameterized ClickHouse view for the Admin dashboard. The report account
-- reads only public reporting relations and receives aggregate class results.
with
    classes as (
        select *, registered_actor_denominator as registered_learners
        from {{ ref("int_pss_class_catalog_coverage") }}
        where
            (institution_id, ccx_id) in (
                select institution_id, ccx_id
                from {{ ref("rpt_pss_class_metrics") }}
                where
                    concat(
                        coalesce(nullIf(class_name, ''), master_course, 'Class'),
                        ' · #',
                        arrayElement(splitByChar('@', ccx_id), -1)
                    )
                    = {class_label:String}
            )
    ),
    scoped_evidence as (
        select
            e.* except (registered_learners),
            if(
                c.registered_learners = e.registered_learners,
                e.registered_learners,
                null
            ) as registered_learners
        from {{ ref("rpt_pss_delivery_period_evidence") }} as e
        inner join classes as c using (institution_id, ccx_id, snapshot_id)
    ),
    activities as (
        {{
            pss_delivery_window_activities(
                "scoped_evidence",
                "classes",
                "parseDateTime64BestEffortOrNull({start_utc:String}, 6, 'UTC')",
                "parseDateTime64BestEffortOrNull({end_utc:String}, 6, 'UTC')",
            )
        }}
    ),
    type_counts as ({{ pss_delivery_type_counts("classes", "classes", "activities") }}),
    scores as (
        select
            institution_id,
            ccx_id,
            activity_type,
            sum(score_sum) / nullIf(sum(scored_sittings), 0) / 100 as avg_score
        from activities
        group by institution_id, ccx_id, activity_type
    )
select
    d.institution_id as institution_id,
    d.ccx_id as ccx_id,
    d.activity_type as activity_type,
    d.completed_activities as completed,
    d.total_activities as total,
    d.remaining_activities as remaining,
    s.avg_score as avg_score
from type_counts as d
left join scores as s using (institution_id, ccx_id, activity_type)
union all
select
    institution_id,
    ccx_id,
    'All activities',
    if(count(completed_activities) = count(), sum(completed_activities), null),
    if(count(total_activities) = count(), sum(total_activities), null),
    if(count(remaining_activities) = count(), sum(remaining_activities), null),
    cast(null as Nullable(Float64))
from type_counts
group by institution_id, ccx_id
