{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
    )
}}

-- MODEL IS CURRENTLY INACTIVE


-- PREPARE ORDER DATA 
with order_data as (
select b.ga_customer_id
	 , a.order_date
	 , cast(a.order_timestamp at time zone 'UTC' as timestamp) as order_timestamp_utc
	 , a.order_code
	 , sum(a.amt_nmv_before_return) as amt_nmv_before_return
      , sum(case when a.order_timestamp <  date_add('day',-43, current_date) then a.amt_pc_2_operative
    	 	else pr.amt_pc_2_operative_prediction
       end) as amt_pc_2_anticipated
      , sum(a.qty_items_sold) as count_items_sold
from {{ source('dat_core','fct_order_item') }} a
left join {{ source('dat_core','fct_order_item_return_prediction_product_variant') }} pr
on a.order_code = pr.order_code and a.product_variant_id =pr.product_variant_id
left join {{ source('dat_core','dim_customer') }} b on a.customer_id = b.customer_id
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	a.order_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	a.order_date >= date('2024-08-01')
{% endif %}
and a.is_webshop = true
group by 1,2,3,4
)



-- PREPARE REGISTRATION DATA
, registration_experiment_assignment as (
select *
from (
      select a.event_date
           , a.session_id
           , b.session_id_adj
      	 , b.start_timestamp_utc
      	 , b.last_timestamp_utc
           , a.acq_anonymous_id
           , a.registration_id
           , a.user_id
      from {{ ref('dim_growthbook_registration_experiment_assignment') }} a
      left join {{ ref('dim_ga_sessions') }} b 
      on a.event_date = b.event_date 
      and a.session_id = b.session_id
      --
      -- adapt the date period depending on whether the load is incremental or not - no need to read the full table for the join
      {% if is_incremental() %}
          and b.event_date >= {{var("start_dt_46")}}
      {% else %}
          and b.event_date >= date('2024-08-01')
      {% endif %}
      --
      where 
      -- adapt the date period depending on whether the load is incremental or not
      {% if is_incremental() %}
      	a.event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
      {% else %}
      	a.event_date >= date('2024-08-01')
      {% endif %}
     )
)

, new_customer as (
select ga_customer_id
     , cast(min(date(cohort_timestamp))as timestamp(6)) as cohort_timestamp
from {{ source('dat_core','fct_customer_first_cohort') }}
where cohort_timestamp is not null
and ga_customer_id is not null
and is_webshop = true
group by 1
)

, new_account as (
select ga_customer_id
     , customer_activation_timestamp
     , cast(customer_activation_timestamp at time zone 'UTC' as timestamp(6)) as customer_activation_timestamp_utc
     , is_activated_account
from {{ source('dat_core','dim_customer') }}
where customer_activation_timestamp is not null
and ga_customer_id is not null
)

, registration_data as (
select distinct
       event_date
     , session_id
     , session_id_adj
     , acq_anonymous_id
     , count(distinct case when registration_id is not null then session_id end) as with_complete_registration
     , count(distinct case when is_activated_account = true then session_id end) as is_activated_account
     , count(distinct case when days_between_activation_first_purchase between 0 and 7 then session_id end) as with_purchase_7d_from_activation
from (
      select a.*
           , c.cohort_timestamp
           , d.customer_activation_timestamp
           , d.is_activated_account
           , date_diff('day', date(d.customer_activation_timestamp), date(cohort_timestamp)) as days_between_activation_first_purchase
      from registration_experiment_assignment a
      left join new_customer c on a.user_id = c.ga_customer_id
      left join new_account d on a.user_id = d.ga_customer_id
     )
group by 1,2,3,4
)




-- ALL TOGETHER
select distinct
       d.event_date
     , cast(d.start_timestamp at time zone 'UTC' as timestamp) as start_timestamp_utc
     , coalesce(r.session_id, d.session_id) as session_id_adj
     , d.user_id
     , r.acq_anonymous_id
     , case when regexp_like(d.application_environment,'app_i') then 'app_ios' else d.application_environment end as application_environment
     --
     -- registration
     , cast(sum(r.with_complete_registration) as double) as with_complete_registration
     , cast(sum(r.is_activated_account) as double) as is_activated_account
     , cast(sum(r.with_purchase_7d_from_activation) as double) as with_purchase_7d_from_activation
     --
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
     , cast(sum(o.amt_pc_2_anticipated) as double) as amt_pc_2_anticipated
     , cast(sum(o.count_items_sold) as double) as count_items_sold
     -- count events
     , cast(sum(f.count_addtocarts) as double) as count_addtocarts
from {{ ref('dim_user_session') }} d
--
left join
     registration_data r
on d.event_date = r.event_date
and d.session_id = r.session_id_adj
--
left join 
     {{ ref('fct_user_session') }} f 
on d.event_date = f.event_date 
and d.session_id = f.session_id
-- adapt the date period depending on whether the load is incremental or not - no need to read the full table for the join
{% if is_incremental() %}
	and f.event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	and f.event_date >= date('2024-08-01')
{% endif %}
--
left join 
     order_data o 
on d.user_id = o.ga_customer_id 
and o.order_timestamp_utc between d.start_timestamp and d.last_timestamp
-- adapt the date period depending on whether the load is incremental or not - no need to read the full table for the join
{% if is_incremental() %}
	and o.order_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	and o.order_date >= date('2024-08-01')
{% endif %}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	d.event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	d.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
group by 1,2,3,4,5,6