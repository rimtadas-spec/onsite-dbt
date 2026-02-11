{% test relationships_composite(model, to, field_mapping) %}

with child as (
    select
        {% for m in field_mapping -%}
        {{ m.from }}{% if not loop.last %}, {% endif %}
        {%- endfor %}
    from {{ model }}
    where
      {% for m in field_mapping -%}
        {{ m.from }} is not null{% if not loop.last %} and {% endif %}
      {%- endfor %}
),
parent as (
    select
        {% for m in field_mapping -%}
        {{ m.to }}{% if not loop.last %}, {% endif %}
        {%- endfor %}
    from {{ to }}
),
violations as (
    select c.*
    from child c
    left join parent p
      on {% for m in field_mapping -%}
         c.{{ m.from }} = p.{{ m.to }}{% if not loop.last %} and {% endif %}
         {%- endfor %}
    where
      {% for m in field_mapping -%}
      p.{{ m.to }} is null{% if not loop.last %} and {% endif %}
      {%- endfor %}
)
select *
from violations

{% endtest %}
