{{ config(tags=["pss_reporting", "pss_reporting_fixture"]) }}

-- Two learners took the same Quiz, one twice on 2 March and one on 3 March.
with
    authorized as (select 'I' as institution_id, 'C' as ccx_id),
    examples as (
        select
            *,
            'C' as ccx_id,
            'master' as master_course,
            'Quiz' as activity_type,
            toDateTime64('2026-03-01 00:00:00', 6, 'UTC') as origin,
            origin + interval 1 day as a,
            origin + interval 2 day as b,
            [
                [(a, toNullable(1), toNullable(60.0)), (a + interval 1 hour, 1, 80.0)],
                [(b, 1, 100.0)]
            ] as reported,
            if(
                subsection_block_id = 'uncertain',
                [[(a, null, null)], [(null, null, null)]],
                reported
            ) as sittings,
            if(certified, [(origin, origin + interval 3 day)], []) as intervals
        from
        values
            (
                'subsection_block_id String, institution_id String, registered_learners Nullable(UInt64), first_day UInt8, last_day UInt8, certified Bool, expected Nullable(UInt8), scored UInt8',
                ('none', 'I', 2, 0, 1, 1, 0, 0),
                ('two-retakes', 'I', 2, 1, 2, 1, 0, 2),
                ('second-only', 'I', 2, 2, 3, 1, 0, 1),
                ('all-learners', 'I', 2, 1, 3, 0, 1, 3),
                ('gap', 'I', 2, 0, 1, 0, null, 0),
                ('partial-without-coverage', 'I', 2, 1, 2, 0, null, 2),
                ('outside-coverage', 'I', 2, 3, 4, 1, null, 0),
                ('uncertain', 'I', 2, 0, 2, 1, null, 0),
                ('empty-roster', 'I', 0, 0, 1, 1, null, 0),
                ('unknown-roster', 'I', null, 0, 1, 1, null, 0),
                ('other-institution', 'J', 2, 1, 3, 1, 1, 3)
            )
    ),
    actual as (
        {{
            pss_delivery_window_activities(
                "examples",
                "authorized",
                "origin + toIntervalDay(first_day)",
                "origin + toIntervalDay(last_day)",
            )
        }}
    )
select e.subsection_block_id
from examples as e
left join actual as a using (subsection_block_id)
where
    if(
        e.institution_id = 'I',
        empty(a.subsection_block_id)
        or ifNull(toUInt8(a.delivery_complete), 2) != ifNull(e.expected, 2)
        or a.scored_sittings != e.scored,
        notEmpty(a.subsection_block_id)
    )
