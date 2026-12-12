{# Dates refer to the current licensed roster and published inventory, even
   when a learner has no sittings or eligibility is unknown for the interval. #}
{% macro pss_delivery_window_activities(
    evidence, authorized_classes, period_start, period_end
) %}
    with
        {{ period_start }} as window_start,
        {{ period_end }} as window_end,
        window_start is null
        or window_end is null
        or window_start < window_end as valid_window,
        e -> (window_start is null or e .1 >= window_start)
        and (window_end is null or e .1 < window_end) as in_window,
        e -> e .1 is not null and in_window(e) and e .2 = 1 as confirmed,
        e -> e .1 is null or in_window(e) as possible
    select
        institution_id,
        ccx_id,
        master_course,
        activity_type,
        subsection_block_id,
        arrayCount(events -> arrayExists(confirmed, events), sittings) as learners_seen,
        arrayCount(
            events -> arrayExists(possible, events), sittings
        ) as learners_possible,
        arrayExists(
            bounds -> (
                bounds .1 is null
                or (window_start is not null and bounds .1 <= window_start)
            )
            and window_end is not null
            and bounds .2 >= window_end,
            intervals
        ) as verified_window,
        multiIf(
            not valid_window or ifNull(registered_learners, 0) = 0,
            null,
            learners_seen = registered_learners,
            true,
            verified_window and learners_possible < registered_learners,
            false,
            null
        ) as delivery_complete,
        delivery_complete as all_observed_learners_attempted,
        arrayFilter(
            e -> confirmed(e) and e .3 between 0 and 100, arrayFlatten(sittings)
        ) as graded,
        arraySum(e -> ifNull(e .3, 0), graded) as score_sum,
        length(graded) as scored_sittings
    from {{ evidence }}
    where
        (institution_id, ccx_id)
        in (select institution_id, ccx_id from {{ authorized_classes }})
{% endmacro %}
