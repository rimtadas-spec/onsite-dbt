{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level3"],
    )
}}

-- testing a merge comment
-- testing a merge comment again
-- testing conflict on main

-- extract and aggregate item click data
-- aggregate per date, session, prduct and position
-- then aggregate again but drop the position - this allows us to calculate the weights for the avg position calculations

select distinct
       cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id

     , cast(sum(count_item_clicks) as double) as count_item_clicks

     -- calculate the positions weights for the click events - this will be used to calculate the average click position
     , cast(sum(item_list_index * count_item_clicks) as double) as sum_list_click_position

     , cast(sum(count_item_clicks_w_filter) as double) as count_item_clicks_w_filter
     , cast(sum(count_item_clicks_w_size_filter) as double) as count_item_clicks_w_size_filter
     , cast(sum(count_item_clicks_w_price_filter) as double) as count_item_clicks_w_price_filter
from (
      select distinct
             event_date
           , session_id
           , session_id_adj
           , user_id
           , item_id
           , item_list_index
           , count(event_timestamp_utc) as count_item_clicks

           -- calculate impressions with and active filter
           , count(case when active_filter_flag = true then event_timestamp_utc end) as count_item_clicks_w_filter

           -- calculate the clicks with a size or price active filter
           , count(case when active_filter like '%size%' then event_timestamp_utc end) as count_item_clicks_w_size_filter
           , count(case when active_filter like '%price%' then event_timestamp_utc end) as count_item_clicks_w_price_filter
      from {{ ref('ga_events_select_item') }}
      where 
      -- adapt the date period depending on whether the load is incremental or not
      {% if is_incremental() %}
          event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
      {% else %}
          event_date between date('2024-04-01') and date('2024-04-01') --{{var("end_dt_1")}}
      {% endif %}
      --
      and item_id is not null
      group by 1,2,3,4,5,6
     )
group by 2,3,4,5,6