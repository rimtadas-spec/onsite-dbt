
{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2","once"],
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


with
dim_ga_session as (
    select event_date
    , session_id
    , user_id
    , application_environment
    from {{ ref('dim_ga_sessions') }}
    where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    and (application_environment) not in ('app_ios', 'app_noplatform')
    and application_environment is not null
    group by 1,2,3,4
)
,
 total_users as (
    select event_date
    , application_environment
    , count(distinct user_id) as total_users
    from dim_ga_session
    group by 1,2
)
,

filtered_events as (
  select distinct
     a.user_id
    , application_environment
    , a.event_date
    , event_name
    , element
    , voucher_type
    , voucher_category
    , checkout_coupon
    , game_prize_won
    , event_timestamp_local
    , max(case when event_name = 'play_marketing_game' then event_timestamp_utc else null end) over (partition by a.user_id, a.event_date) as last_played_game_timestamp_local
  from {{ ref('ga_events') }} a
  left join
  dim_ga_session b
  on a.event_date = b.event_date 
  and a.session_id = b.session_id
  and a.event_date  between date( {{ start_date }} ) and date( {{ end_date }} )
  and event_name in ('view_element', 'play_marketing_game', 'click_element', 'add_to_cart', 'select_item', 'redeem', 'purchase')
  where a.event_date  between date( {{ start_date }} ) and date( {{ end_date }} )
  and event_name in ('view_element', 'play_marketing_game', 'click_element', 'add_to_cart', 'select_item', 'redeem', 'purchase')
  and application_environment is not null
),

filtered_with_rules as (
  select 
    *
    , case 
      when event_name = 'add_to_cart' and event_timestamp_local > last_played_game_timestamp_local then 1 
      when event_name = 'select_item' and event_timestamp_local > last_played_game_timestamp_local then 1
      when event_name = 'redeem' and event_timestamp_local > last_played_game_timestamp_local then 1
      when event_name = 'purchase' and event_timestamp_local > last_played_game_timestamp_local then 1
      else 0 
    end as valid_event
  from filtered_events
)
, advent_metrics as (
select 
  event_date
  , application_environment
  , count(distinct case when event_name = 'view_element' and element = 'advent calendar' then user_id else null end) as users_w_view_game
  , count(distinct case when event_name = 'play_marketing_game' and game_prize_won is not null then user_id else null end) as users_w_played_game
  , count(distinct case when event_name = 'click_element' and element = 'advent calendar' then user_id else null end) as users_w_view_prize
  , count(distinct case when event_name = 'add_to_cart' and valid_event = 1 then user_id else null end) as users_w_add_to_cart
  , count(distinct case when event_name = 'select_item' and valid_event = 1 then user_id else null end) as users_w_select_item
  , count(distinct case when event_name = 'redeem' and valid_event = 1 and voucher_type = 'coupon' and  voucher_category in ('bestsecret','campaign') then user_id else null end) as users_w_redeem
  , count(distinct case when event_name = 'purchase' and valid_event = 1 and checkout_coupon like '%voucher%' then user_id else null end) as users_w_purchase
from 
filtered_with_rules
group by 1,2
)

select 
    cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
  , a.event_date
  , date_diff('day', date('2024-12-01'), a.event_date) + 1 as game_day
  , a.application_environment
  , total_users
  , users_w_view_game
  , users_w_played_game
  , users_w_view_prize
  , users_w_add_to_cart
  , users_w_select_item
  , users_w_redeem
  , users_w_purchase
  from total_users a
  left join 
  advent_metrics b
  on a.event_date = b.event_date
  and a.application_environment = b.application_environment