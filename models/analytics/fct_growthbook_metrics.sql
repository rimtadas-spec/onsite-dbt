{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
      tags=["starburst","growthbook","level2"],
	 on_schema_change='append_new_columns',
	 pre_hook=["set role role_onsite"],
	 full_refresh=false
    )
}}


with order_data as (
select b.ga_customer_id
	 , a.order_date
	 , cast(a.order_timestamp at time zone 'UTC' as timestamp) as order_timestamp_utc
	 , a.order_code
	 , a.amt_nmv_before_return
from {{ source('dat_core','fct_order') }} a
left join {{ source('dat_core','dim_customer') }} b on a.customer_id = b.customer_id
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	order_date between date('2024-08-01') and {{var("end_dt_1")}} 
{% endif %}
and is_webshop = true
)


select distinct
	   --cast(d.event_date as timestamp) as timestamp
       d.event_date
	, d.user_id
--	, d.session_id
	-- , concat(d.user_id, '__', d.session_id) as user_id
	, case when regexp_like(d.application_environment,'app_i') then 'app_ios' else d.application_environment end as application_environment
	-- plp overall
	, cast(sum(f.unique_list_impressions) as double) as unique_list_impressions
     , cast(sum(f.unique_list_clicks) as double) as unique_list_clicks
     , cast(sum(f.unique_list_addtocarts) as double) as unique_list_addtocarts
     , cast(sum(f.unique_list_addtowishlists) as double) as unique_list_addtowishlists
     , cast(sum(f.unique_list_transactions) as double) as unique_list_transactions
     -- plp stories
     , cast(sum(f.unique_list_impressions_stories) as double) as unique_list_impressions_stories
     , cast(sum(f.unique_list_clicks_stories) as double) as unique_list_clicks_stories
     , cast(sum(f.unique_list_addtocarts_stories) as double) as unique_list_addtocarts_stories
     , cast(sum(f.unique_list_addtowishlists_stories) as double) as unique_list_addtowishlists_stories
     , cast(sum(f.unique_list_transactions_stories) as double) as unique_list_transactions_stories
     -- plp category
     , cast(sum(f.unique_list_impressions_category) as double) as unique_list_impressions_category
     , cast(sum(f.unique_list_clicks_category) as double) as unique_list_clicks_category
     , cast(sum(f.unique_list_addtocarts_category) as double) as unique_list_addtocarts_category
     , cast(sum(f.unique_list_addtowishlists_category) as double) as unique_list_addtowishlists_category
     , cast(sum(f.unique_list_transactions_category) as double) as unique_list_transactions_category
     -- plp designer
     , cast(sum(f.unique_list_impressions_designer) as double) as unique_list_impressions_designer
     , cast(sum(f.unique_list_clicks_designer) as double) as unique_list_clicks_designer
     , cast(sum(f.unique_list_addtocarts_designer) as double) as unique_list_addtocarts_designer
     , cast(sum(f.unique_list_addtowishlists_designer) as double) as unique_list_addtowishlists_designer
     , cast(sum(f.unique_list_transactions_designer) as double) as unique_list_transactions_designer
     -- size selectore
     , cast(sum(f.unique_sizeselector_opens) as double) as unique_sizeselector_opens
     , cast(sum(f.unique_sizeselector_selects) as double) as unique_sizeselector_selects
     -- order metrics
     , cast(count(distinct o.order_code) as double) as count_orders
     , cast(sum(o.amt_nmv_before_return) as double) as amt_nmv_before_return
     -- count events
     , cast(sum(f.count_addtocarts) as double) as count_addtocarts
from {{ ref('dim_user_session') }} d
--
left join 
     {{ ref('fct_user_session') }} f 
on d.event_date = f.event_date 
and d.session_id = f.session_id
-- adapt the date period depending on whether the load is incremental or not - no need to read the full table for the join
{% if is_incremental() %}
	and f.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	and f.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
left join 
     order_data o 
on d.user_id = o.ga_customer_id 
and o.order_timestamp_utc between d.start_timestamp and d.last_timestamp
-- adapt the date period depending on whether the load is incremental or not - no need to read the full table for the join
{% if is_incremental() %}
	and o.order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	and o.order_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	d.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	d.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
group by 1,2,3