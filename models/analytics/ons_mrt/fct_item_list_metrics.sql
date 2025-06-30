{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","once"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



-- gest session dimensions
with dim_user_session as (
select event_date
     , session_id_adj
     , user_id
     , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
     , device_category as device_category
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
     -- some list names have the item_id in their name (eg. casr success), hard code this to 'item_id' to save on rows
     , regexp_replace(a.item_list_name,'\/\d+__\d+\/','\/item_id\/') as item_list_name
     -- split the list levels
     , split_part(item_list_name,'/',1) as item_list_name_1
     , split_part(regexp_replace(item_list_name,'\/\d+__\d+\/','\/item_id\/'),'/',2) as item_list_name_2
     , split_part(item_list_name,'/',3) as item_list_name_3
     , split_part(item_list_name,'/',4) as item_list_name_4
     --
     -- calculate the number of item list levels
     , cast(case when item_list_name like '%7/8 jeans%' then regexp_count(item_list_name,'/')-1
                 when item_list_name like '%kid%sweatshirts/hoodies%' then regexp_count(item_list_name,'/')-1
                 else regexp_count(item_list_name,'/')
            end as integer) as item_list_levels
     --
     -- calculate the list_types
     , case when item_list_name is null then 'undefined'
            -- known PLPs
            when split_part(item_list_name,'/',2) = 'campaigns' then 'stories list'
            when split_part(item_list_name,'/',2) = 'designers' then 'designer list'
            when split_part(item_list_name,'/',2) = 'search results' then 'search list'
            when split_part(item_list_name,'/',2) = 'no search results' then 'no search result list'
            -- category PLPs
            when (coalesce(split_part(item_list_name,'/',2), split_part(item_list_name,'/',1))) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then 'category list'
            -- you might also like (with similar products)
            when regexp_like(item_list_name,'(?i)you might also like|similar') then 'you might also like'
            -- your recently viewed items
            when regexp_like(item_list_name,'(?i)your recently viewed items|last viewed products|lvp') then 'your recently viewed items'
            -- matching products
            when item_list_name = 'matching products' then item_list_name
            -- favourite desinger
            when regexp_like(item_list_name,'(?i)favourite designer') then 'favourite designer'
            -- standard desinger
            when regexp_like(item_list_name,'(?i)standard designer') then 'standard designer'
            -- wishlist
            when regexp_like(item_list_name,'(?i)wishlist') then 'wishlist'
            -- top seller & topseller
            when regexp_like(item_list_name,'(?i)top seller|topseller') then 'topseller'
            --product ad
            when item_list_name = 'product ad' then 'product ad'
            --wl low stock - home pdp slider
            when item_list_name = 'wl low stock' then 'wl low stock'
            --wl price drop -home pdp slider
            when item_list_name = 'wl price drop' then 'wl price drop'
            -- magazine
            when item_list_name like '%magazine%' then 'magazine'
            -- other - lists and also the view_item events
            else 'other'
       end as item_list_type
     --
     -- calcualte search word count - only relevant for search lists
     , cast(case when split_part(item_list_name,'/',2) in ('search results','no search results') then length(split_part(item_list_name,'/',3)) - length(replace(split_part(item_list_name,'/',3),' ','')) + 1 end as integer) as search_term_word_count
     --
     , a.is_luxury
     , a.search_source
     , b.user_club
     , b.application_environment
     , b.device_category
     , b.application_country
     , b.application_language
     , b.user_days_since_registration
     , b.user_registration_source
    
     -- overall measures
     , cast(count(distinct a.user_id) as double) as users_w_impression
     , cast(count(distinct a.session_id_adj) as double) as sessions_w_impression
     , cast(min(a.unique_item_impressions) as double) as unique_item_impressions
     , cast(min(a.count_list_impressions) as double) as count_impressions

     , cast(count(distinct case when a.first_click_timestamp_utc > a.first_impression_timestamp_utc then a.user_id end) as double) as users_w_click
     , cast(count(distinct case when a.first_click_timestamp_utc > a.first_impression_timestamp_utc then a.session_id_adj end) as double) as sessions_w_click
     , cast(sum(case when a.first_click_timestamp_utc > a.first_impression_timestamp_utc then 1 else 0 end) as double) as count_clicks

     , cast(count(distinct case when a.with_addtocart = true and a.first_addtocart_timestamp_utc > a.first_impression_timestamp_utc then a.user_id end) as double) as users_w_addtocart
     , cast(count(distinct case when a.with_addtocart = true and a.first_addtocart_timestamp_utc > a.first_impression_timestamp_utc then a.session_id_adj end) as double) as sessions_w_addtocart
     , cast(sum(case when a.with_addtocart = true and a.first_addtocart_timestamp_utc > a.first_impression_timestamp_utc then 1 else 0 end) as double) as count_addtocarts

     , cast(count(distinct case when a.with_addtowishlist = true and a.first_addtowishlist_timestamp_utc > a.first_impression_timestamp_utc then a.user_id end) as double) as users_w_addtowishlist
     , cast(count(distinct case when a.with_addtowishlist = true and a.first_addtowishlist_timestamp_utc > a.first_impression_timestamp_utc then a.session_id_adj end) as double) as sessions_w_addtowishlist
     , cast(sum(case when a.with_addtowishlist = true and a.first_addtowishlist_timestamp_utc > a.first_impression_timestamp_utc then 1 else 0 end) as double) as count_addtowishlists

     , cast(count(distinct case when a.with_transaction = true and a.first_transaction_timestamp_utc > a.first_impression_timestamp_utc then a.user_id end) as double) as users_w_transaction
     , cast(count(distinct case when a.with_transaction = true and a.first_transaction_timestamp_utc > a.first_impression_timestamp_utc then a.session_id_adj end) as double) as sessions_w_transaction
     , cast(sum(case when a.with_transaction = true and a.first_transaction_timestamp_utc > a.first_impression_timestamp_utc then 1 else 0 end) as double) as count_transactions

     -- measures with filter
     , cast(count(distinct case when a.count_list_impressions_w_filter > 0 then a.user_id end ) as double) as users_w_impression_w_filter
     , cast(count(distinct case when a.count_list_impressions_w_filter > 0 then a.session_id_adj end) as double) as sessions_w_impression_w_filter
     , cast(min(a.unique_item_impressions_w_filter) as double) as unique_item_impressions_w_filter
     , cast(min(a.count_list_impressions_w_filter) as double) as count_impressions_w_filter

     , cast(count(distinct case when a.first_click_w_filter_timestamp_utc > a.first_impression_w_filter_timestamp_utc then a.user_id end) as double) as users_w_click_w_filter
     , cast(count(distinct case when a.first_click_w_filter_timestamp_utc > a.first_impression_w_filter_timestamp_utc then a.session_id_adj end) as double) as sessions_w_click_w_filter
     , cast(sum(case when a.first_click_w_filter_timestamp_utc > a.first_impression_w_filter_timestamp_utc then 1 else 0 end) as double) as count_clicks_w_filter

     , cast(count(distinct case when a.with_addtocart = true and a.first_addtocart_timestamp_utc > a.first_impression_w_filter_timestamp_utc then a.user_id end) as double) as users_w_addtocart_w_filter
     , cast(count(distinct case when a.with_addtocart = true and a.first_addtocart_timestamp_utc > a.first_impression_w_filter_timestamp_utc then a.session_id_adj end) as double) as sessions_w_addtocart_w_filter
     , cast(sum(case when a.with_addtocart = true and a.first_addtocart_timestamp_utc > a.first_impression_w_filter_timestamp_utc then 1 else 0 end) as double) as count_addtocarts_w_filter

     , cast(count(distinct case when a.with_addtowishlist = true and a.first_addtowishlist_timestamp_utc > a.first_impression_w_filter_timestamp_utc then a.user_id end) as double) as users_w_addtowishlist_w_filter
     , cast(count(distinct case when a.with_addtowishlist = true and a.first_addtowishlist_timestamp_utc > a.first_impression_w_filter_timestamp_utc then a.session_id_adj end) as double) as sessions_w_addtowishlist_w_filter
     , cast(sum(case when a.with_addtowishlist = true and a.first_addtowishlist_timestamp_utc > a.first_impression_w_filter_timestamp_utc then 1 else 0 end) as double) as count_addtowishlists_w_filter

     , cast(count(distinct case when a.with_transaction = true and a.first_transaction_timestamp_utc > a.first_impression_w_filter_timestamp_utc then a.user_id end) as double) as users_w_transaction_w_filter
     , cast(count(distinct case when a.with_transaction = true and a.first_transaction_timestamp_utc > a.first_impression_w_filter_timestamp_utc then a.session_id_adj end) as double) as sessions_w_transaction_w_filter
     , cast(sum(case when a.with_transaction = true and a.first_transaction_timestamp_utc > a.first_impression_w_filter_timestamp_utc then 1 else 0 end) as double) as count_transactions_w_filter

     -- discount rate
     , cast(sum(a.amt_rrp_total) as double) as amt_rrp_total
     , cast(sum(a.amt_sales_price_total) as double) as amt_sales_price_total
     --     
from {{ ref('dt_item_list_metrics') }} a
left join dim_user_session b on a.event_date = b.event_date and a.session_id_adj = b.session_id_adj
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19
