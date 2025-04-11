{{
    config(
      materialized='incremental',
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","attribution","level1"],
	  on_schema_change='append_new_columns',
    )
}}


with
      -- Step 1: Create base tables with data from Google analytics
      --
      -- Transactions from GA
      ga_trans as
          (
            select distinct a.transaction_id,
            max(a.user_pseudo_id) as user_pseudo_id,
            max(b.session_id) as session_id,
            max(cast(a.event_timestamp as timestamp)) as transaction_timestamp,
            --max(b.applicationenvironment) as applicationenvironment,
            max(case when b.applicationenvironment is null or
                          regexp_like(b.applicationenvironment,'(?i)app_no') or
                          (regexp_like(b.applicationenvironment,'(?i)web') and lower(b.device_category) = 'smart tv')
                     then 'other'
                     when regexp_like(b.applicationenvironment,'(?i)web') then concat('web_',lower(b.device_category))
                     when regexp_like(b.applicationenvironment,'(?i)app_i') then 'APP iOS'
                     else 'APP Android'
                end) as applicationenvironment
            from {{ source('ga4', 'ga4_transactions') }} a
            left join {{ source('ga4', 'ga4_sessions_dim') }}  b 
            on a.event_date =b.event_date and a.user_pseudo_id = b.user_pseudo_id
            -- adapt the date period depending on whether the load is incremental or not
              {% if is_incremental() %}
                  and b.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
              {% else %}
                  and b.event_date between date('2024-02-12') and {{var("end_dt_1")}}
              {% endif %}
          --
            where 
            -- adapt the date period depending on whether the load is incremental or not
            {% if is_incremental() %}
                a.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
            {% else %}
                a.event_date between date('2024-02-12') and {{var("end_dt_1")}} -- only take data from 12.02.2024
            {% endif %}
            group by a.transaction_id
            )
      --
      --Attribution events from GA
      --  , replace(event_traffic_campaign,'%253A', ':') as event_traffic_campaign
      --  , replace(event_traffic_campaign_attributed, '%253A', ':') as event_traffic_campaign_attributed
      -- , replace(event_traffic_campaign_attributed_w_excl, '%253A', ':') as event_traffic_campaign_attributed_w_excl
      ,attributions as (
          select user_id, session_id, event_date, cast(event_timestamp as timestamp) as event_timestamp
          , event_name, app_env_eventpar,  event_traffic_source
          , regexp_replace(event_traffic_campaign,'%(25)*3A', ':') as event_traffic_campaign
          , event_traffic_medium
          , is_direct
          , days_since_previous_nondirect,hours_since_previous_nondirect
          , event_traffic_source_attributed
          , regexp_replace(event_traffic_campaign_attributed, '%(25)*3A', ':') as event_traffic_campaign_attributed
          , event_traffic_medium_attributed
          , days_since_previous_nondirect_or_excl
          , hours_since_previous_nondirect_or_excl
          , event_traffic_source_attributed_w_excl
          , regexp_replace(event_traffic_campaign_attributed_w_excl, '%(25)*3A', ':') as event_traffic_campaign_attributed_w_excl
          , event_traffic_medium_attributed_w_excl
          , cnt_addtocart , cnt_addtowishlist, cnt_productclick
          from {{ source('ga4_staging', 'ga4_attribution_events_final') }}
          where user_id is not null
          -- adapt the date period depending on whether the load is incremental or not
          {% if is_incremental() %}
            and event_date between {{var("start_dt_attr_14")}} and {{var("end_dt_1")}}
          {% else %}
              and event_date between date('2024-01-29') and {{var("end_dt_1")}} -- only take data from 29.01.2024
          {% endif %}
        )
    --
    -- ##########################################################################
    --
    --            Step 2) Start building the dataset.
    --
    -- Start with all orders, add the GA data from above. The key for joining is transaction id
    , base as (
        select  distinct
        o.order_code , o.customer_id , cust.ga_customer_id ,cust.customer_country_code, o.order_date ,
        cast(o.order_timestamp as timestamp) as order_timestamp,
        -- We need the order timestamp in UTC format, and the UTC casting in looker doesnt work properly.
        -- Therefore the casting is done with a manual logic (handling winter and summer time periods )
        case
          when
            o.order_date between cast('2024-03-31' as date) and cast('2024-10-26' as date)
            or
            o.order_date between cast('2025-03-30' as date) and cast('2025-10-25' as date)
          then cast(order_timestamp  - interval '2' hour as timestamp(3)) -- summer time, 2 hour diff to utc
          else cast(order_timestamp  - interval '1' hour as timestamp(3))  -- else just one hour diff to utc
          end as order_timestamp_utc,

      --    cast(order_timestamp AT TIME ZONE 'UTC' as timestamp) as order_timestamp_utc, -- THIS doesnt work in looker

      o.amt_pc_2_operative as amt_pc_2 , o.amt_nmv , o.amt_nmv_before_return, o.qty_items_ordered,
      --
      -- For the anticipated values, we use prediction up until 42 days after order date - thereafter we take the real value
      case
      when o.order_timestamp <  DATE_ADD('day',-42, current_date) then o.amt_nmv
      else pr.AMT_NMV_PREDICTION
      end as amt_anticipated_nmv,
      case
      when o.order_timestamp <  DATE_ADD('day',-42, current_date) then o.amt_pc_2_operative --amt_pc_2
      else pr.amt_pc_2_operative_prediction --AMT_PC_2_PREDICTION
      end as amt_pc_2_anticipated,
      --
      ga.transaction_timestamp as ga_order_timestamp,
      ga.session_id as ga_order_session_id,
      ga.applicationenvironment as transaction_applicationenvironment
      from {{ source('dat_core', 'fct_order') }} o
      left join {{ source('dat_core', 'fct_order_return_prediction') }} pr on o.order_code = pr.order_code
      left join ga_trans ga on o.order_code = ga.transaction_id
      left join {{ source('dat_core', 'dim_customer') }} cust on o.customer_id = cust.customer_id
      -- where order_date  >= cast('2023-12-15' as date)
      where
      -- adapt the date period depending on whether the load is incremental or not
      {% if is_incremental() %}
        o.order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
      {% else %}
          o.order_date between date('2024-02-12') and {{var("end_dt_1")}} -- in case it's not increamental it will only take data from 02.12.2024
      {% endif %}
      and o.is_webshop
      and not o.is_cancelled
      and not o.is_return_only
      )
      --
      -- Now join on the attributions, with key user id together with condition that the touch must happen before the order timestamp
      -- We join 15 days back in time, but this is just to have a little buffer - later on the 7d and 14d windows will be created
      ,base2 as (
      select o.*,
      session_id, event_date, event_timestamp,
      event_name, app_env_eventpar,  event_traffic_source, event_traffic_campaign, event_traffic_medium,is_direct,
      event_traffic_source_attributed, event_traffic_campaign_attributed, event_traffic_medium_attributed, days_since_previous_nondirect,
      event_traffic_source_attributed_w_excl, event_traffic_campaign_attributed_w_excl, event_traffic_medium_attributed_w_excl, days_since_previous_nondirect_or_excl,
      cnt_addtocart , cnt_addtowishlist, cnt_productclick, coalesce(cnt_addtocart,0)+coalesce(cnt_addtowishlist,0) as cnt_addto_events
      from base o
      left join attributions a on o.ga_customer_id = a.user_id
      and
      a.event_timestamp between date_add('DAY', -15, o.order_timestamp_utc) and o.order_timestamp_utc
      )
      --
      -- Add some calculations for session value calculations, and days before transactions
      , base3 as (
      select *
      , coalesce(cnt_productclick,0) * 1 + coalesce(cnt_addtowishlist,0) * 10 + coalesce(cnt_addtocart,0) * 20 as session_value_v2
      ,date_diff('day',  cast(event_timestamp as date), cast(order_date as date)) as days_before_transaction
      ,date_diff('day',  cast(event_timestamp as date), cast(order_date as date))<=6  as attribution_window_7d
      ,date_diff('day',  cast(event_timestamp as date), cast(order_date as date))<=13  as attribution_window_14d
      from base2
      )
      -- Additional helper and window calculations
      select * ,
      -- Count the total number of touches within the 7d and 14 d periods
      sum(case when attribution_window_7d then 1 end) over (partition by order_code) as touches_7d,
      sum(case when attribution_window_14d then 1 end) over (partition by order_code) as touches_14d,

      -- Count the ascening/descending touch rank for 7d (needed to be able to identify last and first touch)
      case when attribution_window_7d then row_number() over (partition by order_code, attribution_window_7d order by event_timestamp asc) end as touch_7d_rk_desc,
      case when attribution_window_7d then row_number() over (partition by order_code, attribution_window_7d order by event_timestamp desc) end as touch_7d_rk_asc,
      -- Count the ascening/descending touch rank for 14d (needed to be able to identify last and first touch)
      case when attribution_window_14d then row_number() over (partition by order_code, attribution_window_14d order by event_timestamp asc) end as touch_14d_rk_desc,
      case when attribution_window_14d then row_number() over (partition by order_code, attribution_window_14d order by event_timestamp desc) end as touch_14d_rk_asc,
      --
      -- Count the total number of A2* Events within the 7d and 14 d periods
      sum(case when attribution_window_7d then cnt_addto_events end) over (partition by order_code) as addto_events_7d,
      sum(case when attribution_window_14d then cnt_addto_events end) over (partition by order_code) as addto_events_14d,

      -- sesssion value sum within 7d and 14d
      sum(case when attribution_window_7d then session_value_v2 end) over (partition by order_code) as sessionvalue_v2_7d,
      sum(case when attribution_window_14d then session_value_v2 end) over (partition by order_code) as sessionvalue_v2_14d,

      -- count total nbr of rows per order code
      count(*) over (partition by order_code) as order_rows,
      row_number() over (partition by order_code order by event_timestamp asc) as order_row_rk,
      -- count total nbr of rows with a ga user_id
      sum(case when session_id is not null then 1 end) over (partition by order_code) as order_rows_with_sessionid,

      -- Create the channel grouping.
      -- We need to do three new variables where the logic is the same:
      -- One for normal traffic
      -- One for the attribution
      -- One for the attribution excl. sources
      CASE
      WHEN
      (event_traffic_source = '(direct)' and  event_traffic_medium = '(not set)')
      OR
      event_traffic_medium = '(none)'
      OR
      event_traffic_medium = 'direct'
      OR
      event_traffic_medium = 'organic'
      then 'Direct & Organic'
      WHEN
      event_traffic_medium in ('email', 'e-mail', 'e_main', 'e mail')
      OR
      event_traffic_source in ('email', 'e-mail', 'e_main', 'e mail')
      then 'Email'
      WHEN
      event_traffic_medium = 'push-notification'
      OR
      event_traffic_medium = 'in-app-message'
      then 'Push & In-APP notification'
      WHEN
      regexp_like(event_traffic_source, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$')
      AND
      regexp_like(event_traffic_medium, '^(.*cp.*|ppc|paid.*)$')
      then 'global_social'

      WHEN event_traffic_medium = 'global_social'
      THEN 'Paid social'

      WHEN event_traffic_medium = 'global_display'
      THEN 'Retargeting'

      WHEN
      event_traffic_medium = 'pdp_share'
      OR
      event_traffic_source = 'invitation'
      THEN 'Viral'

      WHEN regexp_like(event_traffic_medium, '^(affiliate|affiliatesl)$')
      then 'Affiliates'
      WHEN event_traffic_medium = 'referral'
      then 'Referral'
      WHEN regexp_like(event_traffic_source, '^(google|bing)$')
      AND regexp_like(event_traffic_medium, '^(.*cp.*|ppc|paid.*)$')
      THEN 'Paid search'

      ELSE 'other'
      end as channel_grouping,

      -- channel grouping attribution
      CASE
      WHEN
      (event_traffic_source_attributed = '(direct)' and  event_traffic_medium_attributed = '(not set)')
      OR
      event_traffic_medium_attributed = '(none)'
      OR
      event_traffic_medium_attributed = 'direct'
      OR
      event_traffic_medium_attributed = 'organic'
      then 'Direct & Organic'
      WHEN
      event_traffic_medium_attributed in ('email', 'e-mail', 'e_main', 'e mail')
      OR
      event_traffic_source_attributed in ('email', 'e-mail', 'e_main', 'e mail')
      then 'Email'
      WHEN
      event_traffic_medium_attributed = 'push-notification'
      OR
      event_traffic_medium_attributed = 'in-app-message'
      then 'Push & In-APP notification'
      WHEN
      regexp_like(event_traffic_source_attributed, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$')
      AND
      regexp_like(event_traffic_medium_attributed, '^(.*cp.*|ppc|paid.*)$')
      then 'global_social'

      WHEN event_traffic_medium_attributed = 'global_social'
      THEN 'Paid social'

      WHEN event_traffic_medium_attributed = 'global_display'
      THEN 'Retargeting'

      WHEN
      event_traffic_medium_attributed = 'pdp_share'
      OR
      event_traffic_source_attributed = 'invitation'
      THEN 'Viral'

      WHEN regexp_like(event_traffic_medium_attributed, '^(affiliate|affiliatesl)$')
      then 'Affiliates'
      WHEN event_traffic_medium_attributed = 'referral'
      then 'Referral'
      WHEN regexp_like(event_traffic_source_attributed, '^(google|bing)$')
      AND regexp_like(event_traffic_medium_attributed, '^(.*cp.*|ppc|paid.*)$')
      THEN 'Paid search'

      ELSE 'other'
      end as channel_grouping_attributed,

      -- channel grouping attribution
      CASE
      WHEN
      (event_traffic_source_attributed_w_excl = '(direct)' and  event_traffic_medium_attributed_w_excl = '(not set)')
      OR
      event_traffic_medium_attributed_w_excl = '(none)'
      OR
      event_traffic_medium_attributed_w_excl = 'direct'
      OR
      event_traffic_medium_attributed_w_excl = 'organic'
      then 'Direct & Organic'
      WHEN
      event_traffic_medium_attributed_w_excl in ('email', 'e-mail', 'e_main', 'e mail')
      OR
      event_traffic_source_attributed_w_excl in ('email', 'e-mail', 'e_main', 'e mail')
      then 'Email'
      WHEN
      event_traffic_medium_attributed_w_excl = 'push-notification'
      OR
      event_traffic_medium_attributed_w_excl = 'in-app-message'
      then 'Push & In-APP notification'
      WHEN
      regexp_like(event_traffic_source_attributed_w_excl, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$')
      AND
      regexp_like(event_traffic_medium_attributed_w_excl, '^(.*cp.*|ppc|paid.*)$')
      then 'global_social'

      WHEN event_traffic_medium_attributed_w_excl = 'global_social'
      THEN 'Paid social'

      WHEN event_traffic_medium_attributed_w_excl = 'global_display'
      THEN 'Retargeting'

      WHEN
      event_traffic_medium_attributed_w_excl = 'pdp_share'
      OR
      event_traffic_source_attributed_w_excl = 'invitation'
      THEN 'Viral'

      WHEN regexp_like(event_traffic_medium_attributed_w_excl, '^(affiliate|affiliatesl)$')
      then 'Affiliates'
      WHEN event_traffic_medium_attributed_w_excl = 'referral'
      then 'Referral'
      WHEN regexp_like(event_traffic_source_attributed_w_excl, '^(google|bing)$')
      AND regexp_like(event_traffic_medium_attributed_w_excl, '^(.*cp.*|ppc|paid.*)$')
      THEN 'Paid search'

      ELSE 'other'
      end as channel_grouping_attributed_w_excl
      , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc

      from base3