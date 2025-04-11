{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level3"],
    )
}}



-- extract and aggregate impression product data
-- aggregate per date, session, prduct and position
-- then aggregate again but drop the position - this allows us to calculate the weights for the avg position calculations
with view_item_list as (
select --distinct
       event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id

     , sum(count_item_impressions) as count_item_impressions

     -- calculate the positions weights for the impression events - this will be used to calculate the average click position
     , sum(item_list_index * count_item_impressions) as sum_list_impression_position

     , sum(count_item_impressions_w_filter) as count_item_impressions_w_filter
     , sum(count_item_impressions_w_size_filter) as count_item_impressions_w_size_filter
     , sum(count_item_impressions_w_price_filter) as count_item_impressions_w_price_filter
from (
      select --distinct
             event_date
           , session_id
           , session_id_adj
           , user_id
           , item_id
           , item_list_index

           -- calculate total impressions
           , cast(count(event_timestamp_utc) as double) as count_item_impressions
          
           -- calculate impressions with and active filter
           , cast(count(case when active_filter_flag = true then event_timestamp_utc end) as double) as count_item_impressions_w_filter
           
           -- calculate the impressions with a size or price active filter
           , cast(count(case when active_filter like '%size%' then event_timestamp_utc end) as double) as count_item_impressions_w_size_filter
           , cast(count(case when active_filter like '%price%' then event_timestamp_utc end) as double) as count_item_impressions_w_price_filter
      from {{ ref('ga_events_view_item_list_index') }}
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
group by 1,2,3,4,5
)


-- identify the first list and story per item
, first_list_and_story as (
select distinct
       event_date
     , session_id
     , item_id
     	
     -- identify the first list per item_id per session
     , first_value(event_timestamp_utc) over w1 as first_item_impression_timestamp_utc
     , first_value(item_list_name) over w1 as first_item_impression_list
     , first_value(item_list_name_1) over w1 as first_item_impression_list_1
     , first_value(item_list_name_2) over w1 as first_item_impression_list_2
     , first_value(item_list_name_3) over w1 as first_item_impression_list_3
     	
     -- identify the first story per item_id per session - event if the item was first seen on another list type
     , first_value(case when item_list_name_2 = 'campaigns' then event_timestamp_utc end) over w1 as first_item_impression_story_timestamp_utc
     , first_value(case when item_list_name_2 = 'campaigns' then item_list_name_3 end) over w1 as first_item_impression_story_id
from {{ ref('ga_events_view_item_list_index') }}
where 
      -- adapt the date period depending on whether the load is incremental or not
      {% if is_incremental() %}
          event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
      {% else %}
          event_date between date('2024-04-01') and date('2024-04-01') --{{var("end_dt_1")}}
      {% endif %}
      --
and item_id is not null
window w1 as (partition by event_date, session_id, item_id order by event_timestamp_utc)
) 
     

-- identify the number of unique story_ids per product, per session
, stories_per_item as (
select --distinct
       event_date
     , session_id
     , item_id
     -- calculate the unique story_ids per product - ised to calculate is_multiple_stories flag below
     , count(distinct item_list_name_3) as unique_stories_w_impression
from {{ ref('ga_events_view_item_list_index') }}
where 
      -- adapt the date period depending on whether the load is incremental or not
      {% if is_incremental() %}
          event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
      {% else %}
          event_date between date('2024-04-01') and date('2024-04-01') --{{var("end_dt_1")}}
      {% endif %}
      --
and item_list_name_2 = 'campaigns'
and item_id is not null
group by 1,2,3
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
	 --
     , a.*
     --
     , f.first_item_impression_timestamp_utc
     , f.first_item_impression_list
     , f.first_item_impression_list_1
     , f.first_item_impression_list_2
     , f.first_item_impression_list_3
     , f.first_item_impression_story_timestamp_utc
     , f.first_item_impression_story_id
     --
     , coalesce(s.unique_stories_w_impression > 1,false) as is_multiple_stories
from view_item_list a
left join first_list_and_story f on a.event_date = f.event_date and a.session_id = f.session_id and a.item_id = f.item_id
left join stories_per_item s 	 on a.event_date = s.event_date and a.session_id = s.session_id and a.item_id = s.item_id




/* V1
-- extract and aggregate impression product data
-- aggregate per date, session, prduct and position
-- then aggregate again but drop the position - this allows us to calculate the weights for the avg position calculations
with view_item_list as (
select distinct
       event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id
     
     , max(first_item_impression_timestamp_utc) as first_item_impression_timestamp_utc
     , max(first_item_impression_list) as first_item_impression_list
     , max(first_item_impression_list_1) as first_item_impression_list_1
     , max(first_item_impression_list_2) as first_item_impression_list_2
     , max(first_item_impression_list_3) as first_item_impression_list_3
     
     , max(first_item_impression_story_timestamp_utc) as first_item_impression_story_timestamp_utc
     , max(first_item_impression_story_id) as first_item_impression_story_id

     , sum(count_item_impressions) as count_item_impressions

     -- calculate the positions weights for the impression events - this will be used to calculate the average click position
     , sum(item_list_index * count_item_impressions) as sum_list_impression_position

     , sum(count_item_impressions_w_filter) as count_item_impressions_w_filter
     , sum(count_item_impressions_w_size_filter) as count_item_impressions_w_size_filter
     , sum(count_item_impressions_w_price_filter) as count_item_impressions_w_price_filter
from (
      select distinct
             event_date
           , session_id
           , session_id_adj
           , user_id
           , item_id
           , item_list_index
           
           -- identify the first list per item_id per session
           , first_value(event_timestamp_utc) over w1 as first_item_impression_timestamp_utc
           , first_value(item_list_name) over w1 as first_item_impression_list
           , first_value(item_list_name_1) over w1 as first_item_impression_list_1
           , first_value(item_list_name_2) over w1 as first_item_impression_list_2
           , first_value(item_list_name_3) over w1 as first_item_impression_list_3
           
           -- identify the first story per item_id per session - event if the item was first seen on another list type
           , first_value(case when item_list_name_2 = 'campaigns' then event_timestamp_utc end) over w1 as first_item_impression_story_timestamp_utc
           , first_value(case when item_list_name_2 = 'campaigns' then item_list_name_3 end) over w1 as first_item_impression_story_id

           -- calculate total impressions
           , cast(count(event_timestamp_utc) over w2 as double) as count_item_impressions
          
           -- calculate impressions with and active filter
           , cast(count(case when active_filter_flag = true then event_timestamp_utc end) over w2 as double) as count_item_impressions_w_filter
           
           -- calculate the impressions with a size or price active filter
           , cast(count(case when active_filter like '%size%' then event_timestamp_utc end) over w2 as double) as count_item_impressions_w_size_filter
           , cast(count(case when active_filter like '%price%' then event_timestamp_utc end) over w2 as double) as count_item_impressions_w_price_filter
      from {{ ref('ga_events_view_item_list_index') }}
      where 
      -- adapt the date period depending on whether the load is incremental or not
      {% if is_incremental() %}
          event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
      {% else %}
          event_date between date('2024-04-01') and date('2024-04-01') --{{var("end_dt_1")}}
      {% endif %}
      --
      and item_id is not null
      window w1 as (partition by event_date, session_id, item_id order by event_timestamp_utc)
           , w2 as (partition by event_date, session_id, item_id, item_list_index)
     )
group by 1,2,3,4,5
)


-- identify the number of unique story_ids per product, per session
, stories_per_item as (
select distinct
       event_date
     , session_id
     , item_id
     -- calculate the unique story_ids per product - ised to calculate is_multiple_stories flag below
     , count(distinct item_list_name_3) as unique_stories_w_impression
from {{ ref('ga_events_view_item_list_index') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-04-01') and date('2024-04-01') --{{var("end_dt_1")}}
{% endif %}
--
and item_list_name_2 = 'campaigns'
and item_id is not null
group by 1,2,3
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.*
     , coalesce(b.unique_stories_w_impression > 1,false) as is_multiple_stories
from view_item_list a
left join stories_per_item b on a.event_date = b.event_date and a.session_id = b.session_id and a.item_id = b.item_id
*/