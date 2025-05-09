{{
    config(
      unique_key='login_date',
      properties={"partitioning": "ARRAY['login_date']"},
      tags=["starburst","level1","once","many"],
    )
}}


-- setup date variables
{% if is_incremental() %}

    {% set start_date = var("start_dt_2") %}
    {% set end_date = var("end_dt_1") %}

{% else %}

    {% set start_date = "'2024-01-01'" %}
    {% set end_date = var("end_dt_1") %}

{% endif %}




-- extract backend login data
with login_data as (
select login_date
	 , hyb_customer_id
from {{ source('dat_core', 'fct_customer_login') }}
where login_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)

-- extract user dimension data
, dim_customer as (
select hyb_customer_id
	 , ga_customer_id
	 , customer_country_code
from {{ source('dat_core', 'dim_customer') }}
)

-- join user dimensions to login data
, login_base as (
select a.*
	 , ga_customer_id
	 , customer_country_code
from login_data a
left join dim_customer b on a.hyb_customer_id = b.hyb_customer_id
)

-- tracked users - based on ga data 
, tracked as (
select event_date
	 , user_id
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and user_id is not null
group by 1,2
)

-- final table
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.login_date
     , a.hyb_customer_id
     , a.ga_customer_id
     , a.customer_country_code
	 , b.user_id is not null as is_tracked
from login_base a
left join tracked b on a.login_date = b.event_date and a.ga_customer_id = b.user_id
