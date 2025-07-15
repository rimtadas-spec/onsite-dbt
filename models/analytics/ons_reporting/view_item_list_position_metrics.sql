{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level5","once"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


-- FINISH THE MODEL

-- gest session dimensions
with dim_user_session as (
select event_date
     , session_id_adj
     -- , user_id
     , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
     , device_category
     , application_country
     , application_language
     , case when user_club = 'status_group_basic' then 'basic'
			      when user_club = 'status_group_10' then 'silver'
			      when user_club = 'status_group_20' then 'gold'
			      when user_club = 'status_group_30' then 'diamond'
			      else null
	     end as user_club
    --  , cast(user_days_since_registration as integer) as user_days_since_registration
     , case when cast(user_days_since_registration as integer) is null then 'n/a'
            when cast(user_days_since_registration as integer) between 0 and 6 then '0 to 7 days'
            when cast(user_days_since_registration as integer) between 7 and 28 then '8 to 28 days'
            when cast(user_days_since_registration as integer) >28 then '>28 days'
            else 'other'
       end as user_days_since_registration
     , case when lower(user_registration_source_acquisition) like '%fb_g%' then 'facebook'
            when lower(user_Registration_Channel) like '%viral%' then 'viral'
            else 'other'
       end as user_registration_source
from {{ ref('dim_user_session') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- join session dimensions to summary data
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , a.item_list_name
     , a.item_list_name_1
     , a.item_list_name_2
     , a.item_list_name_3
     , a.item_list_name_4
     , a.item_list_levels
     , a.item_list_type
     , a.search_term_word_count
     , a.is_luxury
     , case 
            when a.item_list_index between 0 and 20 then '1) 1 to 20'
            when a.item_list_index between 21 and 50 then '2) 21 to 50'
            when a.item_list_index between 51 and 75 then '3) 51 to 75'
            when a.item_list_index between 76 and 100 then '4) 76 to 100'
            else 'NA' 
        end as item_list_index_grp
     , b.user_club
     , b.application_environment
     , b.device_category
     , b.application_country
     , b.application_language
     , b.user_days_since_registration
     , b.user_registration_source

     -- overall measures
     , cast(count(distinct a.session_id_adj) as double) as unique_list_impressions
     , cast(sum(a.unique_item_impressions) as double) as unique_item_impressions
     , cast(count(distinct concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id)) as double) as unique_item_position_impression
     , cast(sum(a.count_impressions) as double) as count_impressions

     , cast(count(distinct case when a.count_clicks > 0 then a.session_id_adj end) as double) as unique_list_clicks
     , cast(count(distinct case when a.count_clicks > 0 then concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id) end) as double) as unique_item_position_clicks
     , cast(sum(a.count_clicks) as double) as count_clicks

     , cast(count(distinct case when a.count_addtocarts > 0 then a.session_id_adj end) as double) as unique_list_addtocarts
     , cast(count(distinct case when a.count_addtocarts > 0 then concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id) end) as double) as unique_item_position_addtocarts
     , cast(sum(a.count_addtocarts) as double) as count_addtocarts

     , cast(count(distinct case when a.count_addtowishlists > 0 then a.session_id_adj end) as double) as unique_list_addtowishlists
     , cast(count(distinct case when a.count_addtowishlists > 0 then concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id) end) as double) as unique_item_position_addtowishlists
     , cast(sum(a.count_addtowishlists) as double) as count_addtowishlists

     , cast(count(distinct case when a.count_transactions > 0 then a.session_id_adj end) as double) as unique_list_transactions
     , cast(count(distinct case when a.count_transactions > 0 then concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id) end) as double) as unique_item_position_transactions
     , cast(sum(a.count_transactions) as double) as count_transactions

     -- 

from {{ ref('fct_item_list_position_metrics') }} a
left join dim_user_session b on a.event_date = b.event_date and a.session_id_adj = b.session_id_adj
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and item_list_type in ('stories list','category list','designer list','search list')
and item_list_index between 0 and 100
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19

union all

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , a.item_list_name
     , a.item_list_name_1
     , a.item_list_name_2
     , a.item_list_name_3
     , a.item_list_name_4
     , a.item_list_levels
     , a.item_list_type
     , a.search_term_word_count
     , a.is_luxury
     , '0) total' as item_list_index_grp
     , b.user_club
     , b.application_environment
     , b.device_category
     , b.application_country
     , b.application_language
     , b.user_days_since_registration
     , b.user_registration_source

     -- overall measures
     , cast(count(distinct a.session_id_adj) as double) as unique_list_impressions
     , cast(sum(a.unique_item_impressions) as double) as unique_item_impressions
     , cast(count(distinct concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id)) as double) as unique_item_position_impression
     , cast(sum(a.count_impressions) as double) as count_impressions

     , cast(count(distinct case when a.count_clicks > 0 then a.session_id_adj end) as double) as unique_list_clicks
     , cast(count(distinct case when a.count_clicks > 0 then concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id) end) as double) as unique_item_position_clicks
     , cast(sum(a.count_clicks) as double) as count_clicks

     , cast(count(distinct case when a.count_addtocarts > 0 then a.session_id_adj end) as double) as unique_list_addtocarts
     , cast(count(distinct case when a.count_addtocarts > 0 then concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id) end) as double) as unique_item_position_addtocarts
     , cast(sum(a.count_addtocarts) as double) as count_addtocarts

     , cast(count(distinct case when a.count_addtowishlists > 0 then a.session_id_adj end) as double) as unique_list_addtowishlists
     , cast(count(distinct case when a.count_addtowishlists > 0 then concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id) end) as double) as unique_item_position_addtowishlists
     , cast(sum(a.count_addtowishlists) as double) as count_addtowishlists

     , cast(count(distinct case when a.count_transactions > 0 then a.session_id_adj end) as double) as unique_list_transactions
     , cast(count(distinct case when a.count_transactions > 0 then concat(a.session_id_adj, item_list_name, cast( item_list_index as varchar), item_id) end) as double) as unique_item_position_transactions
     , cast(sum(a.count_transactions) as double) as count_transactions

   
     -- 

from {{ ref('fct_item_list_position_metrics') }} a
left join dim_user_session b on a.event_date = b.event_date and a.session_id_adj = b.session_id_adj
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and item_list_type in ('stories list','category list','designer list','search list')
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19