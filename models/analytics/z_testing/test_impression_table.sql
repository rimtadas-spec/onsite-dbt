
-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


{% set start_date = "'2025-05-01'" %}
{% set end_date = "'2025-05-01'" %}



select item_list_name, sum(count_item_list_impressions) as count_item_list_impressions, sum(unique_impression_events) as unique_impression_events from (
select event_date
     , event_timestamp_local
     , event_timestamp_utc
     , event_name
     , session_id
     , session_id_adj
     , user_id
     , item_list_id
     , item_list_name
     , item_list_name_1
     , item_list_name_2
     , item_list_name_3
     , gender
     , is_luxury
     , page_screen
     , active_filter
     , active_filter_flag
     , search_source
     -- count the total number of item list impressions - account for item_id and index
     , cast(count(*) as double) as count_item_list_impressions
     , count(distinct event_timestamp_utc) as unique_impression_events
     --
     , min(item_list_index) as min_index
     , max(item_list_index) as max_index
-- from "iceberg"."ons_analytics_raw"."tmp_ga_daily_raw" a
from {{ ref('ga_events_view_item_list_index') }}
where event_name = 'view_item_list'
and event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and session_id = '000034B64ADE44199354D910117CDE341746087102'
--
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18
-- order by 1,3
) group by 1 order by 1