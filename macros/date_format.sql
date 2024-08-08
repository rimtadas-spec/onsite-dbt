
{% macro date_format(field) %}
    case when  typeof({{ field }}) = 'date' then {{ filed }} else '{{ field }}' end
{% endmacro %}