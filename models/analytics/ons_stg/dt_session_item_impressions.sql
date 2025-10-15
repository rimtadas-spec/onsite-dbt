{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","once"],
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


with base as (
select event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id
     , item_list_name
     , is_luxury
     -- identify the story id from the list
     , case when item_list_name_2 = 'campaigns' then item_list_name_3 end as story_id
     , item_list_index

     -- identify the index with filter 
         --size - including mysize
     , case when active_filter like '%size%' then item_list_index  end as item_list_index_size_filter

     -- calculate first list and story timestamps
     , min(event_timestamp_utc) as first_list_impression_timestamp_utc
     , min(case when item_list_name_2 = 'campaigns' then event_timestamp_utc end) as first_item_impression_story_timestamp_utc

     -- calculate total impressions
     , count(event_timestamp_utc) as count_item_impressions
    
     -- calculate impressions with and active filter
        -- any - this is set up to exclude cases when active filter is '[object object]', 'undefined' or null
        -- single friendly_category selections are counted here
     , count(case when not regexp_like(coalesce(active_filter,'undefined'),'object|undefined') then event_timestamp_utc end) as count_item_impressions_w_any_filter

        -- valid - this is set up to exclude cases when friendly_category is selected on it's own; same for '[object object]' or 'undefined' or null
     , count(case when active_filter_flag = true then event_timestamp_utc end) as count_item_impressions_w_valid_filter
     
     -- calculate the impressions with a perticular applied filter 
        --size - including mysize
     , count(case when active_filter like '%size%' then event_timestamp_utc end) as count_item_impressions_w_size_filter
        -- price
     , count(case when active_filter like '%price%' then event_timestamp_utc end) as count_item_impressions_w_price_filter
        -- designer
     , count(case when active_filter like '%designer%' then event_timestamp_utc end) as count_item_impressions_w_designer_filter
        -- colour (basecolor)
     , count(case when active_filter like '%basecolor%' then event_timestamp_utc end) as count_item_impressions_w_colour_filter
        -- sleeve length (sleevelength)
     , count(case when active_filter like '%sleevelength%' then event_timestamp_utc end) as count_item_impressions_w_sleevelength_filter
        -- length
     , count(case when active_filter like '%length%' and not active_filter like '%sleeve%' then event_timestamp_utc end) as count_item_impressions_w_length_filter
        -- ai (lengths)
     , count(case when active_filter like '%length%' then event_timestamp_utc end) as count_item_impressions_w_ai_filter

from {{ ref('ga_events_view_item_list_index') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and item_id is not null
and session_id is not null
group by 1,2,3,4,5,6,7,8,9,10
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id
     
     , cast(sum(count_item_impressions) as double) as count_item_impressions

     -- calculate the positions weights for the impression events - this will be used to calculate the average impression position
         -- overall
     , cast(sum(item_list_index * count_item_impressions) as double) as sum_list_impression_position
         -- size - including mysize
     , cast(sum(item_list_index_size_filter * count_item_impressions_w_size_filter) as double) as sum_list_impression_position_size_filter

     , cast(sum(count_item_impressions_w_any_filter) as double) as count_item_impressions_w_any_filter
     , cast(sum(count_item_impressions_w_valid_filter) as double) as count_item_impressions_w_valid_filter

     , cast(sum(count_item_impressions_w_size_filter) as double) as count_item_impressions_w_size_filter
     , cast(sum(count_item_impressions_w_price_filter) as double) as count_item_impressions_w_price_filter
     , cast(sum(count_item_impressions_w_designer_filter) as double) as count_item_impressions_w_designer_filter
     , cast(sum(count_item_impressions_w_colour_filter) as double) as count_item_impressions_w_colour_filter
     , cast(sum(count_item_impressions_w_sleevelength_filter) as double) as count_item_impressions_w_sleevelength_filter
     , cast(sum(count_item_impressions_w_length_filter) as double) as count_item_impressions_w_length_filter
     , cast(sum(count_item_impressions_w_ai_filter) as double) as count_item_impressions_w_ai_filter
     
     -- calculate the first impression list per item_id, per session
     , array_agg(item_list_name order by first_list_impression_timestamp_utc)[1] as first_item_impression_list
     -- calculate the is_luxury flag for the first impression list per item_id, per session
     , array_agg(is_luxury order by first_list_impression_timestamp_utc)[1] as is_luxury_impression_list
     -- calculate the first story_id per item_id, per session - even if the first impression was not on a story list
     , array_agg(story_id order by first_item_impression_story_timestamp_utc)[1] as first_item_impression_story_id
     -- calculate the unique story_ids with an impression per item_id, per session
     , cast(count(distinct story_id) as double) as unique_stories_w_impression
     
from base
group by 1,2,3,4,5,6
