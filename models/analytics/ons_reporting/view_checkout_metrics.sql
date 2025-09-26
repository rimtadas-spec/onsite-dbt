{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level9","once"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
with  cust_data as (
select a.*, ga_customer_id 
from {{ source('dat_core', 'dim_customer_vip_status_hist') }} a
inner join
 {{ source('dat_core', 'dim_customer') }} b
on a.customer_id = b.customer_id)

-- Extract the relevant checkout events 
, base as (
    select 
        event_date
        , session_id_adj
        , event_timestamp_utc
        , user_id
        , event_name
        , payment_type
        , checkout_express
        , checkout_coupon
    from {{ ref('ga_events') }}
    where event_name in ('view_cart', 'view_shipping', 'view_billing', 'view_payment', 'view_summary', 'click_purchase', 'purchase')
    and event_date between date( {{ start_date }} ) and date( {{ end_date }} )
) 
, dim_user_session as (
select a.event_date
     , a.session_id_adj
     , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
     , device_category
     , application_country
     , case when cust_data.vip_status is null then 'NA'
            when cust_data.vip_status !='nostatus' then cust_data.vip_status
            else 'NA'
	     end as user_club
     , case when cast(user_days_since_registration as integer) is null then 'z) n/a'
            when cast(user_days_since_registration as integer) between 0 and 7 then '1) 0-7'
            when cast(user_days_since_registration as integer) between 8 and 30 then '2) 8-30'
            when cast(user_days_since_registration as integer) between 8 and 30 then '3) 31-180'
            when cast(user_days_since_registration as integer) >180 then '4) >180 days'
            else 'other'
       end as user_days_since_registration
     , case when lower(user_registration_source_acquisition) like '%fb_g%' then 'facebook'
            when lower(user_Registration_Channel) like '%viral%' then 'viral'
            else coalesce(user_registration_source_acquisition, user_Registration_Channel)
       end as user_registration_source
    , with_checkout_express
from {{ ref('dim_user_session') }} a
inner join
{{ ref('fct_user_session') }} b
on a.event_date = b.event_date
and a.session_id_adj = b.session_id_adj
and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
left join cust_data
on a.user_id = cust_data.ga_customer_id
and a.event_date between date(cust_data.valid_from) and date(coalesce(cust_data.valid_to, date'9999-12-31'))
)
,
-- Aggregate on the events
payment_type_agg as (
    select 
        a.event_date
        , event_name
        , lower(payment_type) as payment_type
        , checkout_express as is_checkout_express_event
        , checkout_coupon
        , application_environment
        , device_category
        , user_club
        , application_country
        , user_registration_source
        , user_days_since_registration
        , with_checkout_express as is_checkout_express_session
        , cast(count(distinct a.session_id_adj) as int) as sessions
        , cast(count(distinct case when event_name = 'view_cart' then a.session_id_adj end) as int) as sessions_w_view_cart
        , cast(count(distinct case when event_name = 'click_purchase' then a.session_id_adj end) as int) as sessions_w_click_purchase
        , cast(count(distinct case when event_name= 'view_summary' then a.session_id_adj end) as int) as sessions_w_view_summary
        , cast(count(distinct case when event_name = 'purchase' then a.session_id_adj end) as int) as sessions_w_purchase
        , cast(count(distinct case when event_name = 'view_shipping' then a.session_id_adj end) as int) as sessions_w_view_shipping
        , cast(count(distinct case when event_name = 'view_billing' then a.session_id_adj end) as int) as sessions_w_view_billing
        , cast(count(distinct case when event_name = 'view_payment' then a.session_id_adj end) as int) as sessions_w_view_payment

    from 
        base a 
        left join dim_user_session b
        on a.session_id_adj = b.session_id_adj 
    group by 
      1,2,3,4,5,6,7,8,9,10,11,12
),

total_agg as (
    select 
        a.event_date
        , event_name
        , 'total' as payment_type
        , checkout_express as is_checkout_express_event
        , checkout_coupon
        , application_environment
        , device_category
        , user_club
        , application_country
        , user_registration_source
        , user_days_since_registration
        , with_checkout_express as is_checkout_express_session
        , cast(count(distinct a.session_id_adj) as int) as sessions
        , cast(count(distinct case when event_name = 'view_cart' then a.session_id_adj end)  as int) as sessions_w_view_cart
        , cast(count(distinct case when event_name = 'click_purchase' then a.session_id_adj end) as int) as sessions_w_click_purchase
        , cast(count(distinct case when event_name= 'view_summary' then a.session_id_adj end) as int) as sessions_w_view_summary
        , cast(count(distinct case when event_name = 'purchase' then a.session_id_adj end) as int) as sessions_w_purchase
        , cast(count(distinct case when event_name = 'view_shipping' then a.session_id_adj end) as int) as sessions_w_view_shipping
        , cast(count(distinct case when event_name = 'view_billing' then a.session_id_adj end) as int) as sessions_w_view_billing
        , cast(count(distinct case when event_name = 'view_payment' then a.session_id_adj end) as int) as sessions_w_view_payment
    from 
        base a 
        left join dim_user_session b
        on a.session_id_adj = b.session_id_adj 
    group by 
      1,2,3,4,5,6,7,8,9,10,11,12
)

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
, * from payment_type_agg
union all
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
, * from total_agg