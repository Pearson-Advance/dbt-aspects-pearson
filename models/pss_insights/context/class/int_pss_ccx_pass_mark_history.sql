{{ config(tags=["pss_context"]) }}

-- Keep an unusable revision in the timeline: it ends the preceding policy.
with
    exports as (
        select
            course_key as ccx_id,
            parseDateTime64BestEffortOrNull(modified, 6, 'UTC') as revision_at,
            {{ pss_lms_pass_mark_pct("course_data_json") }} as mark_pct,
            countIf(revision_at is null) over (partition by ccx_id) as undated_revisions
        from {{ source("event_sink", "course_overviews") }}
        where startsWith(course_key, 'ccx-v1:')
    )
select
    ccx_id,
    assumeNotNull(revision_at) as valid_from,
    if(uniqExact(tuple(mark_pct)) = 1, anyOrNull(mark_pct), null) as pass_mark_pct
from exports
where revision_at is not null and undated_revisions = 0
group by ccx_id, revision_at
