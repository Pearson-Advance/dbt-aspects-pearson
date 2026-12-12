{{ config(tags=["pss_scores"]) }}

-- Report only placements explicitly attested in the exact published revision.
select
    course_key as master_course,
    snapshot_id,
    pair .2 as component_block_id,
    min(pair .1) as subsection_block_id
from {{ source("pss_event_sink", "pss_subsection_assignment_types") }} array
join
    arrayConcat(
        arrayMap(
            x -> tuple(x.subsection_block_id, x.problem_block_id),
            standalone_problem_blocks
        ),
        arrayMap(
            x -> tuple(x.subsection_block_id, x.lab_block_id), standalone_lab_blocks
        )
    ) as pair
group by course_key, snapshot_id, component_block_id
having uniqExact(pair .1) = 1
