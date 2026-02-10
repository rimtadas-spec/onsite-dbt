{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","once"],
    )
}}



-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}



select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
     , session_id_adj
     , user_id
     -- some list names have the item_id in their name (eg. casr success), hard code this to 'item_id' to save on rows
     , regexp_replace(item_list_name,'\/\d+__\d+\/','\/item_id\/') as item_list_name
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
            when split_part(item_list_name,'/',2) like '%diamond%' then 'diamond article list'
            when item_list_name like '%diamond%' then 'diamond article slider'
            -- category PLPs
            when (coalesce(split_part(item_list_name,'/',2), split_part(item_list_name,'/',1))) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then 'category list'
            -- you might also like (with similar products)
            when regexp_like(item_list_name,'(?i)you might also like|similar') then 'you might also like'
            -- your recently viewed items
            when regexp_like(item_list_name,'(?i)your recently viewed items|last viewed products|lvp') then 'your recently viewed items'
            -- matching products
            when item_list_name = 'matching products' then item_list_name
            -- favourite desinger
            when regexp_like(item_list_name,'(?i)favourite designer|favourite designer new in') then 'favourite designer'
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
            --wl promotion - home pdp slider
            when item_list_name = 'wl promotion' then 'wl promotion'
            -- continue browsing - home pdp slider
            when item_list_name = 'continue browsing' then 'continue browsing'
            -- magazine
            when item_list_name like '%magazine%' then 'magazine'
            -- other - lists and also the view_item events
            else 'other'
       end as item_list_type
     --
     -- calcualte search word count - only relevant for search lists
     , cast(case when split_part(item_list_name,'/',2) in ('search results','no search results') then length(split_part(item_list_name,'/',3)) - length(replace(split_part(item_list_name,'/',3),' ','')) + 1 end as integer) as search_term_word_count
     --
     , is_luxury
     , search_source
    
     -- overall measures
     , cast(sum(unique_item_impressions) as double) as unique_item_impressions
     , cast(sum(count_list_impressions) as double) as count_impressions

     , cast(sum(case when first_click_timestamp_utc > first_impression_timestamp_utc then 1 else 0 end) as double) as count_clicks
     , cast(sum(case when with_addtocart = true and first_addtocart_timestamp_utc > first_impression_timestamp_utc then 1 else 0 end) as double) as count_addtocarts
     , cast(sum(case when with_addtowishlist = true and first_addtowishlist_timestamp_utc > first_impression_timestamp_utc then 1 else 0 end) as double) as count_addtowishlists
     , cast(sum(case when with_transaction = true and first_transaction_timestamp_utc > first_impression_timestamp_utc then 1 else 0 end) as double) as count_transactions

     -- measures with filter
     , cast(sum(unique_item_impressions_w_filter) as double) as unique_item_impressions_w_filter
     , cast(sum(count_list_impressions_w_filter) as double) as count_impressions_w_filter
     , cast(sum(case when first_click_w_filter_timestamp_utc > first_impression_w_filter_timestamp_utc then 1 else 0 end) as double) as count_clicks_w_filter
     , cast(sum(case when with_addtocart = true and first_addtocart_timestamp_utc > first_impression_w_filter_timestamp_utc then 1 else 0 end) as double) as count_addtocarts_w_filter
     , cast(sum(case when with_addtowishlist = true and first_addtowishlist_timestamp_utc > first_impression_w_filter_timestamp_utc then 1 else 0 end) as double) as count_addtowishlists_w_filter
     , cast(sum(case when with_transaction = true and first_transaction_timestamp_utc > first_impression_w_filter_timestamp_utc then 1 else 0 end) as double) as count_transactions_w_filter

     -- discount rate
     , cast(sum(amt_rrp_total) as double) as amt_rrp_total
     , cast(sum(amt_sales_price_total) as double) as amt_sales_price_total
     , cast(sum(weighted_discount_rate) as double) as weighted_discount_rate
     --     
from {{ ref('dt_item_list_metrics') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14
