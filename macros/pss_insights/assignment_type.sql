{% macro pss_assignment_type(raw, overrides) %}
    multiIf(
        ifNull({{ overrides }}.mapping_count, 0) > 0,
        {{ overrides }}.mapped_type,
        {{ raw }} in ('Quiz', 'Lab', 'Practice Exam', 'Final Exam'),
        {{ raw }},
        null
    )
{% endmacro %}
