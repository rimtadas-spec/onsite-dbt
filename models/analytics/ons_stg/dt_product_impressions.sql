{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
	    on_schema_change='append_new_columns',
      tags=["level2", "starburst"],
    )
}}



-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}

select max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)))  as modified_at_timestamp_utc
     , event_date
     , session_id_adj
     , user_id
     , cast(count(distinct item_id) as double) as unique_product_impressions
     , cast(count(distinct case when item_list_name_2 = 'campaigns' then item_id end) as double) as unique_product_impressions_stories
     , cast(count(distinct case when item_list_name_2 = 'designers' then item_id end) as double) as unique_product_impressions_designers
     , cast(count(distinct case when item_list_name_2 = 'search results' then item_id end) as double) as unique_product_impressions_search
     , cast(count(distinct case when (coalesce(item_list_name_2, item_list_name_1)) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then item_id end) as double) as unique_product_impressions_category
     , cast(count(distinct case when item_list_name_2 like '%diamond%' then item_id end) as double) as unique_product_impressions_diamond
     
from {{ ref('ga_events_view_item_list_index') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 2,3,4