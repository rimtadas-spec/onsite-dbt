{% test unique_combination_of_columns(model, combination_of_columns) %}
with base as (
    select
        {{ combination_of_columns | join(', ') }}
    from {{ model }}
    where
      {% for c in combination_of_columns -%}
        {{ c }} is not null{% if not loop.last %} and {% endif %}
      {%- endfor %}
),
validation as (
    select
        {{ combination_of_columns | join(', ') }},
        count(*) as n
    from base
    group by {{ combination_of_columns | join(', ') }}
),
duplicates as (
    select *
    from validation
    where n > 1
)
select *
from duplicates
{% endtest %}
