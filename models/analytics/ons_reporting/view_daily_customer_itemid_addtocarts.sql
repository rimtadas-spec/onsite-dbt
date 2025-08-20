{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","many"],
    )
}}

-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -60 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}

create or replace view iceberg.ons_analytics_reporting.view_daily_customer_itemid_addtocarts security invoker as
select 
max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
, event_date
, user_id as ga_customer_id
, hyb_customer_id
, item_id
, count(*) as count_addtocart_events
from 
iceberg.ons_analytics_raw.ga_events a
inner join
iceberg.dat_core.dim_customer b
on a.user_id = b.ga_customer_id
and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'add_to_cart'
group by 2,3,4,5

