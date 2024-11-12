{{
    config(
      materialized='incremental',
      unique_key='week',
      properties={"partitioning": "ARRAY['week']"},
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","view","level1"],
	    on_schema_change='append_new_columns',
	    pre_hook=["set role role_onsite"],
	    full_refresh=false
    )
}}


with list_data as (
select distinct
       event_date
     , user_id
     , case when applicationCountry is null or lower(applicationCountry) = 'undefined' then 'undefined' else upper(applicationCountry) end as application_country
     , count(distinct session_id) as qty_with_productimpression
     , count(distinct case when select_item_firsthit > list_firsthit then session_id end) as  qty_with_productclick
     , count(distinct case when with_addtocart >0 and addtocart_firsthit > list_firsthit then session_id end) as  qty_addtocart
     , count(distinct case when with_addtowishlist >0 and addtowishlist_firsthit > list_firsthit then session_id end) as  qty_addtowishlist
     , count(distinct case when with_transaction >0 and transaction_firsthit > list_firsthit then session_id end) as qty_withtransaction
from  {{ source('ga4_staging', 'ga4_productlist_metrics_raw') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-08-14') and {{var("end_dt_1")}}
{% endif %}
--
group by 1,2,3
)


, size_selector_data as (
select distinct
       a.event_date
     , a.user_id
     , case when b.applicationCountry is null or lower(b.applicationCountry) = 'undefined' then 'undefined' else upper(b.applicationCountry) end as application_country
     , sum(a.qty_open_sizeselector) as qty_open_sizeselector
     , sum(a.qty_select_sizeselector) as qty_select_sizeselector
from {{ source('ga4', 'ga4_product_fact') }} a
inner join 
     {{ source('ga4', 'ga4_sessions_dim') }} b 
on a.event_date = b.event_date 
and a.session_id = b.session_id
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    and b.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    and b.event_date between date('2024-08-14') and {{var("end_dt_1")}}
{% endif %}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2024-08-14') and {{var("end_dt_1")}}
{% endif %}
--
and a.qty_open_sizeselector > 0
group by 1,2,3
)


, user_base as (
select distinct event_date, user_id, max(application_country) over (partition by user_id) as application_country from list_data
union distinct
select distinct event_date, user_id, max(application_country) over (partition by user_id) as application_country from size_selector_data
)


, engagement_data as (
select a.*
	   , b.qty_with_productimpression
     , b.qty_with_productclick     
     , b.qty_addtocart
     , b.qty_addtowishlist
     , b.qty_withtransaction
     , c.qty_open_sizeselector
     , c.qty_select_sizeselector
from user_base a
left join list_data b 		     on a.event_date = b.event_date and a.user_id = b.user_id
left join size_selector_data c on a.event_date = c.event_date and a.user_id = c.user_id
)


, transaction_data as (
select distinct
	     a.order_date
	   , b.ga_customer_id
     , count(distinct a.order_code) as cnt_orders
     , sum(a.amt_nmv_before_return) as nmv_br
from {{ source('dat_core', 'fct_order') }} a
left join 
     {{ source('dat_core', 'dim_customer') }} b 
on a.customer_id = b.customer_id
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.order_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.order_date between date('2024-08-14') and {{var("end_dt_1")}}
{% endif %}
--
and is_webshop = true
group by 1,2
)


, size_recommender_profiles as (
select distinct
	   message_date
	 , ga_customer_id
from (
      select distinct
      	     date(a.message_time) as message_date
      	   , b.ga_customer_id
      	   , max(cast(json_format(cast(a.women_shoe_size as json)) as varchar) != '[]') as women_shoe_size
      	   , max(cast(json_format(cast(a.women_overall as json)) as varchar) != '[]') as women_overall
      	   , max(cast(json_format(cast(a.women_width as json)) as varchar) != '[]') as women_width
      	   , max(cast(json_format(cast(a.women_length as json)) as varchar) != '[]') as women_length
      	   , max(cast(json_format(cast(a.men_shoe_size as json)) as varchar) != '[]') as men_shoe_size
      	   , max(cast(json_format(cast(a.men_overall as json)) as varchar) != '[]') as men_overall
      	   , max(cast(json_format(cast(a.men_width as json)) as varchar) != '[]') as men_width
      	   , max(cast(json_format(cast(a.men_length as json)) as varchar) != '[]') as men_length
      from {{ source('dat_kafka_stg', 'stg_webshop_recommendation_customersizeprofileretrieved') }} a
      left join 
           {{ source('dat_core', 'dim_customer') }} b
      on a.account_id = b.hyb_customer_id
      group by 1,2
     )
where women_shoe_size = true or women_overall = true or women_width = true or women_length = true or
      men_shoe_size = true or men_overall = true or men_width = true or men_length = true
)


select distinct
	     date_trunc('week',event_date) as week
	   , coalesce(application_country,'undefined') as application_country
	   , size_recommender_profile
	   , cast(count(distinct case when qty_with_productimpression >0 then user_id end) as double) as users_with_impression
	   , cast(sum(qty_with_productimpression) as double) as qty_with_productimpression
	   , cast(sum(qty_with_productclick) as double) as qty_with_productclick
	   , cast(sum(qty_addtocart) as double) as qty_addtocart
	   , cast(sum(qty_addtowishlist) as double) as qty_addtowishlist
	   , cast(sum(qty_withtransaction) as double) as qty_withtransaction
	   , cast(sum(qty_open_sizeselector) as double) as qty_open_sizeselector
     , cast(sum(qty_select_sizeselector) as double) as qty_select_sizeselector
     , cast(sum(cnt_orders) as double) as cnt_orders
     , cast(sum(nmv_br) as double) as nmv_br
from (
	    select a.*
		       , b.cnt_orders
		       , b.nmv_br
		       , sr.ga_customer_id is not null as size_recommender_profile
	    from engagement_data a
	    left join transaction_data b           on a.event_date = b.order_date and a.user_id = b.ga_customer_id and a.qty_with_productimpression > 0
	    left join size_recommender_profiles sr on a.event_date = sr.message_date and a.user_id = sr.ga_customer_id
	   )
group by 1,2,3