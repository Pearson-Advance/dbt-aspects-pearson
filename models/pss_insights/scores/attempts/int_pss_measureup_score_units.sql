{{ config(tags=["pss_scores"]) }}

select
    master_course,
    any(score_unit) as approved_unit,
    any(accept_version_pairing) as version_pairing,
    count() = 1
    and approved_unit in ('', 'fraction', 'percent')
    and version_pairing in (0, 1) as valid_policy
from
    (
        {{
            pss_optional_input(
                var("pss_measureup_score_units_model", none),
                {
                    "master_course": "String",
                    "score_unit": "String",
                    "accept_version_pairing": "UInt8",
                },
            )
        }}
    )
group by master_course
