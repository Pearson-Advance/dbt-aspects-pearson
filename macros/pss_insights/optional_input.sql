{% macro pss_optional_input(model_name, columns) %}
    {% if model_name %} select {{ columns | join(", ") }} from {{ ref(model_name) }}
    {% else %}
        select
            {% for column, data_type in columns.items() %}
                defaultValueOfTypeName('{{ data_type }}') as {{ column }}
                {% if not loop.last %},{% endif %}
            {% endfor %}
        where 0
    {% endif %}
{% endmacro %}
