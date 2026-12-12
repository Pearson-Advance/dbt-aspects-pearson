{% macro pss_apply_refresh_schedule() %}
    {# dbt-clickhouse 1.9 modifies only the SELECT when updating an existing MV. #}
    {% if config.get("refreshable") %}
        {% set relation = this.incorporate(type="table") %}
        alter table {{ relation.derivative("_mv", "materialized_view") }}
        {{ on_cluster_clause(relation) }} modify {{ refreshable_mv_clause() }}
    {% endif %}
{% endmacro %}
