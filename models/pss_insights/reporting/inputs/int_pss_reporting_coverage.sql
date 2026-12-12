{% set coverage_model = var("pss_activity_coverage_model", none) %}

-- Bounded windows use the merged, independently reconciled score model ledger.
select
    institution_id,
    ccx_id,
    subsection_block_id,
    snapshot_id,
    toNullable(coverage_start) as coverage_start,
    toNullable(coverage_end) as coverage_end,
    false as full_history,
    coverage_end as verified_through
from {{ ref("int_pss_activity_attempt_coverage") }}
union all
-- A matching source inventory covers dated sittings only for its own publication,
-- through the instant the LMS read began. The next publication closes this window.
select
    s.institution_id,
    s.ccx_id,
    s.subsection_block_id,
    s.snapshot_id,
    toNullable(h.valid_from) as coverage_start,
    toNullable(s.checked_at) as coverage_end,
    false as full_history,
    s.checked_at as verified_through
from {{ ref("int_pss_reconciled_attempt_coverage") }} as s
inner join
    {{ ref("int_pss_activity_type_history") }} as h
    on h.ccx_id = s.ccx_id
    and h.subsection_block_id = s.subsection_block_id
    and h.snapshot_id = s.snapshot_id
where
    s.start_times_match
    and h.valid_from < s.checked_at
    and (h.valid_until is null or s.checked_at <= h.valid_until)
{% if coverage_model %}
    union all
    select
        institution_id,
        ccx_id,
        subsection_block_id,
        snapshot_id,
        cast(null as Nullable(DateTime64(6, 'UTC'))) as coverage_start,
        cast(null as Nullable(DateTime64(6, 'UTC'))) as coverage_end,
        true as full_history,
        checked_at as verified_through
    from ({{ pss_valid_reporting_attestations(ref(coverage_model)) }})
    where notEmpty(ifNull(subsection_block_id, ''))
{% endif %}
