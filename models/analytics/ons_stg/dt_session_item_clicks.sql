{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","once"],
    )
}}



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

     -- calculate first list and story timestamps
     , min(event_timestamp_utc) as first_list_click_timestamp_utc
     , min(case when item_list_name_2 = 'campaigns' then event_timestamp_utc end) as first_item_click_story_timestamp_utc

     -- calculate total clicks
     , count(event_timestamp_utc) as count_item_clicks
    
     -- calculate clicks with and active filter
        -- any - this is set up to exclude cases when active filter is '[object object]', 'undefined' or null
        -- single friendly_category selections are counted here
     , count(case when not regexp_like(coalesce(active_filter,'undefined'),'object|undefined') then event_timestamp_utc end) as count_item_clicks_w_any_filter

        -- valid - this is set up to exclude cases when friendly_category is selected on it's own; same for '[object object]' or 'undefined', or null
     , count(case when active_filter_flag = true then event_timestamp_utc end) as count_item_clicks_w_valid_filter
     
     -- calculate the clicks with a perticular applied filter 
        --size - including mysize
     , count(case when active_filter like '%size%' then event_timestamp_utc end) as count_item_clicks_w_size_filter
        -- price
     , count(case when active_filter like '%price%' then event_timestamp_utc end) as count_item_clicks_w_price_filter
        -- designer
     , count(case when active_filter like '%designer%' then event_timestamp_utc end) as count_item_clicks_w_designer_filter
        -- colour (basecolor)
     , count(case when active_filter like '%basecolor%' then event_timestamp_utc end) as count_item_clicks_w_colour_filter
        -- sleeve length (sleevelength)
     , count(case when active_filter like '%sleevelength%' then event_timestamp_utc end) as count_item_clicks_w_sleevelength_filter
        -- length
     , count(case when active_filter like '%length%' and not active_filter like '%sleeve%' then event_timestamp_utc end) as count_item_clicks_w_length_filter
        -- ai (lengths)
     , count(case when active_filter like '%length%' then event_timestamp_utc end) as count_item_clicks_w_ai_filter

from {{ ref('ga_events_select_item') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2025-01-01') and {{var("end_dt_1")}}
{% endif %}
--
and item_id is not null
and session_id is not null
group by 1,2,3,4,5,6,7,8,9
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id
     
     , cast(sum(count_item_clicks) as double) as count_item_clicks

     -- calculate the positions weights for the click events - this will be used to calculate the average click position
     , cast(sum(item_list_index * count_item_clicks) as double) as sum_list_click_position

     , cast(sum(count_item_clicks_w_any_filter) as double) as count_item_clicks_w_any_filter
     , cast(sum(count_item_clicks_w_valid_filter) as double) as count_item_clicks_w_valid_filter

     , cast(sum(count_item_clicks_w_size_filter) as double) as count_item_clicks_w_size_filter
     , cast(sum(count_item_clicks_w_price_filter) as double) as count_item_clicks_w_price_filter
     , cast(sum(count_item_clicks_w_designer_filter) as double) as count_item_clicks_w_designer_filter
     , cast(sum(count_item_clicks_w_colour_filter) as double) as count_item_clicks_w_colour_filter
     , cast(sum(count_item_clicks_w_sleevelength_filter) as double) as count_item_clicks_w_sleevelength_filter
     , cast(sum(count_item_clicks_w_length_filter) as double) as count_item_clicks_w_length_filter
     , cast(sum(count_item_clicks_w_ai_filter) as double) as count_item_clicks_w_ai_filter
     
     -- calculate the first click list per item_id, per session
     , array_agg(item_list_name order by first_list_click_timestamp_utc)[1] as first_item_click_list
     -- calculate the is_luxury flag for the first click list per item_id, per session
     , array_agg(is_luxury order by first_list_click_timestamp_utc)[1] as is_luxury_click_list
     -- calculate the first story_id per item_id, per session - even if the first click was not on a story list
     , array_agg(story_id order by first_item_click_story_timestamp_utc)[1] as first_item_click_story_id
     -- calculate the unique story_ids with a click per item_id, per session
     , cast(count(distinct story_id) as double) as unique_stories_w_click
     
from base
group by 1,2,3,4,5,6