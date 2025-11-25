{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level1"],
    )
}}


-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}


with dim_ga_sessions as (
select event_date
     , session_id
     , data_source_
     , session_id_adj
from {{ ref('dim_ga_sessions') }}
--
{% if is_incremental() %}
    where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
{% endif %}
--
)


select distinct
       b.data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , a.event_date
     , a.event_timestamp_local
     , a.event_timestamp_utc
     , a.event_name
     , a.session_id
     , b.session_id_adj
     , a.user_id
     , a.item_list_id
     , a.item_list_name
     , split_part(a.item_list_name,'/',1) as item_list_name_1
     , split_part(a.item_list_name,'/',2) as item_list_name_2
     , split_part(a.item_list_name,'/',3) as item_list_name_3
     , a.gender
     , a.is_luxury
     , a.page_screen
     , a.active_filter
     -- count the total number of item list impressions
     , cast(count(*) as double) as count_item_list_impressions
     --
     , case when a.active_filter is null then false
            when (a.active_filter like 'friendly_category%' and strpos(a.active_filter,',') = 0) then false -- exclude cases when only 'friendly_category' is applied
            when a.active_filter like '%object%' then false -- exclude '[object object]'
            when a.active_filter like '%undefined%' then false -- exclude 'undefined'
            else true
       end as active_filter_flag
     , a.search_source
from {{ ref('tmp_ga_daily_raw') }} a
left join dim_ga_sessions b
on a.event_date = b.event_date 
and a.session_id = b.session_id
--
where a.event_name = 'view_item_list'
and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
--
group by b.data_source_
       , a.event_date
       , a.event_timestamp_local
       , a.event_timestamp_utc
       , a.event_name
       , a.session_id
       , b.session_id_adj
       , a.user_id
       , a.item_list_id
       , a.item_list_name
       , a.gender
       , a.is_luxury
       , a.page_screen
       , a.active_filter
       , a.search_source
