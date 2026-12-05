{{ config(schema="pss_restricted") }}

{% set coverage_model = var("pss_class_coverage_model", none) %}

-- An unresolved sitting can affect the Final outcome of its learner. Event arrival
-- alone cannot prove that a class has complete historical data.
with
    {% if coverage_model %}
        attested as (
            select
                institution_id,
                ccx_id,
                snapshot_id,
                min(final_attempts_complete = 1) as finals_checked,
                min(navigation_complete = 1) as navigation_checked
            from ({{ pss_valid_reporting_attestations(ref(coverage_model)) }})
            group by institution_id, ccx_id, snapshot_id
        ),
    {% endif %}
    gaps as (
        select
            institution_id,
            ccx_id,
            groupUniqArrayIf(actor_id, provider = 'measureup') as measureup_actors,
            groupUniqArrayIf(actor_id, provider = 'native') as native_actors
        from {{ ref("int_pss_reporting_attempt_gaps") }}
        where activity_type = 'Final Exam'
        group by institution_id, ccx_id
    ),
    measureup_finals as (
        select master_course
        from {{ ref("int_pss_grading_policy") }}
        where
            activity_type = 'Final Exam'
            and final_exam_pass_rule = 'measureup_cut_score'
    )
select
    c.institution_id as institution_id,
    c.ccx_id as ccx_id,
    c.snapshot_id as snapshot_id,
    {% if coverage_model %}
        c.catalog_status = 'complete' and ifNull(e.finals_checked, false)
    {% else %} false
    {% endif %} as final_attempts_complete,
    if(
        c.master_course in (select master_course from measureup_finals),
        g.measureup_actors,
        g.native_actors
    ) as unresolved_final_actors,
    {% if coverage_model %} ifNull(e.navigation_checked, false)
    {% else %} false
    {% endif %} as navigation_complete
from {{ ref("int_pss_class_catalog_coverage") }} as c
{% if coverage_model %}
    left join
        attested as e
        on c.institution_id = e.institution_id
        and c.ccx_id = e.ccx_id
        and c.snapshot_id = e.snapshot_id
{% endif %}
left join gaps as g on c.institution_id = g.institution_id and c.ccx_id = g.ccx_id
