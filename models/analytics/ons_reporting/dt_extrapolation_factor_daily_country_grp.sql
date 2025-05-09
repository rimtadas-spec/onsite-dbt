{{
    config(
      unique_key='login_date',
      properties={"partitioning": "ARRAY['login_date']"},
      tags=["starburst","level2","once","many"],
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



select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , login_date
     , case when customer_country_code in ('DE', 'AT', 'CH', 'HR', 'SE', 'FR', 'PL', 'NL', 'IT', 'BE') then customer_country_code else 'other' end as customer_country_code
	 , cast(count(distinct ga_customer_id) as double) users_loggedin
	 , cast(count(distinct case when is_tracked = true then ga_customer_id end) as double) as users_loggedin_tracked
	 , cast(count(distinct case when is_tracked = true then ga_customer_id end) as double) / cast(count(distinct ga_customer_id) as double) as share_tracked
from {{ ref('dim_daily_logins') }}
where login_date between date( {{ start_date }} ) and date( {{ end_date }} )
and customer_country_code is not null
group by 1,2,3