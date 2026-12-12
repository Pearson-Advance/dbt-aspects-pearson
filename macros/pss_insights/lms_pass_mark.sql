{# Preserve source point and policy values across the xAPI/ClickHouse boundary. #}
{% macro pss_grade_decimal(raw) -%}
    {%- set decimal = "toDecimal256OrNull(" ~ raw ~ ", 36)" -%}
    if(
        toFloat64OrNull(toString({{ decimal }})) = toFloat64OrNull({{ raw }}),
        {{ decimal }},
        null
    )
{%- endmacro %}

{% macro pss_lms_pass_mark_pct(course_data) -%}
    {%- set mark = pss_grade_decimal(
        "JSONExtractRaw(" ~ course_data ~ ", 'lowest_passing_grade')"
    ) -%}
    if({{ mark }} > 0 and {{ mark }} <= 1, {{ mark }} * 100, null)
{%- endmacro %}
