{% macro cast_run_dt_to_varchar() %}
    {% if not execute %}{{ return('') }}{% endif %}

    {% set run_dt = var('run_dt', run_dt ) %}

    {{ log('1 - ' + run_dt, info=true) }} {# For demonstration purposes #}

    {% if 'current_date()' in run_dt %}
        {% set run_dt_varchar = "cast('" + run_dt + "' as varchar)" %}
    {% else %}
        {% set run_dt_varchar = run_dt %}
    {% endif %}

    {{ log('2 - ' + run_dt_varchar, info=true) }} {# For demonstration purposes #}

    {{ return(run_dt_varchar) }}
{% endmacro %}

-- dbt run-operation cast_run_dt_to_varchar --vars '{run_dt: "2023-11-02"}'
-- dbt run-operation cast_run_dt_to_varchar