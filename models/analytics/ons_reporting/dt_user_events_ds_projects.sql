{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","once"],
    )
}}

-- #####################################################################################################################
-- # 
-- #                            SCRIPT TO DEFINE GA4 AB TEST MONITORING TABLE
-- # 
-- # 
-- # Output:   iceberg.ons_analytics_reporting.dt_user_events_ds_projects
-- # 
-- # Version:
-- # - 1.0  - Brand new build in Starburst
-- # 
-- # Table Dependencies:
-- #    - iceberg.ons_analytics_stg.dim_ga_sessions
-- #    - iceberg.ons_analytics_raw.ga_events        
-- #    - iceberg.ons_analytics_raw.ga_events_select_item
-- #
-- ######################################################################################################################
-- # 
-- # -- data since 01.10.2023:
-- #        -- apply_filter is alright
-- #               -- available for the whole period of the table
-- #        -- open_size_selector is alright
-- #               -- ios and web since Jun 23 - so the whole period of the table
-- #               -- android since 8.10.23 - so also the whole period of the table
-- #               -- open_size_selector was excluded after 28.02.24. in the `ga4.osf_events` table. It's not included at all in the `ga4.ga4_user_events_ds_projects` table
-- #        -- select_size_from_selector is alright
-- #               -- ios and web since Jun 23 - so the whole period of the table
-- #               -- android since 8.10.23 - so also the whole period of the table
-- #        -- add_to_wishlist is alright
-- #               -- available on all platforms
-- #               -- iphone had a dups issue - trustworthy after ~9.7.23 or so - the whole period of the table
-- #        -- add_to_cart is alright
-- #               -- available on all platforms - the whole period of the table
-- #               -- web had a drop between 7.7 and 25.7.23 - the whole period of the table
-- #        -- select_item is alright
-- #               -- available for the whole period of the table
-- # 
-- # -- selected_size:
-- #        -- available for the size selector for the whole period of the table
-- #        -- available for add_to_wishlist from ~13.12.2023
-- #        -- NOT currently available for add_to_cart
-- # -- appliction_country:
-- #        -- upper case
-- #        -- when missing -> 'undefined' (as written)
-- #
-- ######################################################################################################################


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



-- extract session data
with dim_ga_sessions as (
select event_date
	, session_id
	, max(case when application_environment is null or regexp_like(application_environment,'(?i)app_no') then 'undefined'
                when regexp_like(application_environment,'(?i)web') then 'web_browser'
                when regexp_like(application_environment,'(?i)app_i') then 'app_ios'
                else 'app_android'
           end) as application_environment
     , max(application_country) as application_country
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)


-- a2* ,size selector click and filter apply data
, engagement as (
select a.user_id
	, b.application_country
     , b.application_environment
     , a.event_date
     , a.event_timestamp_utc
     , a.event_name
     , a.item_id
     , lower(coalesce(a.selected_size,a.filter_value)) as selected_size
from {{ ref('ga_events') }} a
--
left join dim_ga_sessions b on a.event_date = b.event_date and a.session_id = b.session_id
--
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and a.user_id is not null
and (
     a.event_name in ('add_to_wishlist', 'add_to_cart', 'select_size_from_selector')
     or
     (a.event_name ='apply_filter' and a.filter_group in ('size','sizes'))
    )
)


-- product click data
, click as (
select a.user_id
	, b.application_country
     , b.application_environment
     , a.event_date
     , a.event_timestamp_utc
     , 'select_item' as event_name
     , a.item_id
     , '' as selected_size
from {{ ref('ga_events_select_item') }} a
--
left join dim_ga_sessions b on a.event_date = b.event_date and a.session_id = b.session_id
--
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and (
     a.item_list_name_2 in ('campaigns','designers','search results','no search results') -- known PLPs
     or 
     coalesce(a.item_list_name_2, a.item_list_name_1) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') -- category PLPs
    )
)


-- final table
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , user_id
	, coalesce(application_country,'undefined') as application_country
	, coalesce(application_environment,'undefined') as application_environment
	, event_date
	, event_timestamp_utc
	, event_name
	, item_id
	, selected_size
from (
      select * from engagement
      union all
      select * from click
     )