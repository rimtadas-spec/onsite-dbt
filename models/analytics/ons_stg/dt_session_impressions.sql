{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2","once"],
    )
}}

with view_item_list_index as (
    select *
         , concat(item_list_name, cast(is_luxury as varchar)) as list
         , concat(item_list_name,item_id, cast(is_luxury as varchar)) as list_itemid
         , concat(item_list_name,item_id,cast(item_list_index as varchar), cast(is_luxury as varchar)) as list_itemid_index
    from {{ ref('ga_events_view_item_list_index') }}
where 


{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}

)
select max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
     , event_date
	 , session_id
	 --	 count of all impressions
     , count(event_timestamp_utc) as count_impressions
	 , count(case when page_screen = 'home' then event_timestamp_utc end) as count_impressions_home
     , count(case when item_list_name_2 = 'campaigns' then event_timestamp_utc end) as count_impressions_stories
     , count(case when item_list_name_2 = 'designers' then event_timestamp_utc end) as count_impressions_designers
     , count(case when item_list_name_2 in ('search results','no search results') then event_timestamp_utc end) as count_impressions_search
     , count(case when coalesce(item_list_name_2, item_list_name_1) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys')
                  then event_timestamp_utc 
             end) as count_impressions_category
     , count(case when item_list_name_2 like '%diamond%' then event_timestamp_utc end) as count_impressions_diamond
    -- count of unique list impressions
     , count(distinct list) as unique_list_impressions
     , count(distinct case when item_list_name_2 = 'campaigns' then list end) as unique_list_impressions_stories
     , count(distinct case when item_list_name_2 = 'designers' then list end) as unique_list_impressions_designers
     , count(distinct case when item_list_name_2 in ('search results','no search results') then list end) as unique_list_impressions_search
     , count(distinct case when coalesce(item_list_name_2, item_list_name_1) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys')
                  then list
             end) as unique_list_impressions_category
    , count(distinct case when item_list_name_2 like '%diamond%' then list end) as unique_list_impressions_diamond
    -- count of unique list & itemid impressions
     , count(distinct list_itemid) as unique_list_itemid_impressions
     , count(distinct case when item_list_name_2 = 'campaigns' then list_itemid end) as unique_list_itemid_impressions_stories
     , count(distinct case when item_list_name_2 = 'designers' then list_itemid end) as unique_list_itemid_impressions_designers
     , count(distinct case when item_list_name_2 in ('search results','no search results') then list_itemid end) as unique_list_itemid_impressions_search
     , count(distinct case when coalesce(item_list_name_2, item_list_name_1) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys')
                  then list_itemid
             end) as unique_list_itemid_impressions_category
    , count(distinct case when item_list_name_2 like '%diamond%' then list_itemid end) as unique_list_itemid_impressions_diamond
    
    -- count od unique list, itemid, index impressions

     , count(distinct list_itemid_index) as unique_list_itemid_index_impressions
     , count(distinct case when item_list_name_2 = 'campaigns' then list_itemid_index end) as unique_list_itemid_index_impressions_stories
     , count(distinct case when item_list_name_2 = 'designers' then list_itemid_index end) as unique_list_itemid_index_impressions_designers
     , count(distinct case when item_list_name_2 in ('search results','no search results') then list_itemid_index end) as unique_list_itemid_index_impressions_search
     , count(distinct case when coalesce(item_list_name_2, item_list_name_1) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys')
                  then list_itemid_index
             end) as unique_list_itemid_index_impressions_category
    , count(distinct case when item_list_name_2 like '%diamond%' then list_itemid_index end) as unique_list_itemid_index_impressions_diamond   
from view_item_list_index

group by 2,3