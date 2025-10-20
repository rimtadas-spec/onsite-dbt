{{
    config(
      unique_key='report_week',
      properties={"partitioning": "ARRAY['report_week']"},
      tags=["starburst","level6","many"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
    -- start date is calculated as the beginning of the week as of run_date - 2. On Mon and Tue this will resolve to the beginning of the prebvious week.
{% set start_date = "date_trunc('week', date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") ))" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



-- Get the data from view_item_metrics
with base as (
select a.*
     , case when first_item_click_list is null then 'undefined'
            when split_part(first_item_click_list,'/',2) = 'campaigns' or regexp_like(split_part(first_item_click_list,'/',3),'campaign_') then 'stories list'
            when split_part(first_item_click_list,'/',2) = 'designers' then 'designer list'
            when first_item_click_list in ('search result','no search result') then 'search list'
            -- category PLPs
            when coalesce(split_part(first_item_click_list,'/',2), split_part(first_item_click_list,'/',1)) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then 'category list'
            else 'others'
       end as first_item_click_list_grp
     , concat(a.product_id, a.product_color_code) as product_key
from {{ ref("view_item_metrics") }} a
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- Join on needed infos 
, base2 as (
select a.*
     , discount_rate
     , size_availability_rate
     , dim.first_listed_date
     , date_diff('day', first_listed_date, event_date) as Relative_first_list_date
     , ex.share_tracked
from base a
--
left join
     {{ ref("dim_product_item") }} dim
on a.product_id = dim.product_id
and a.product_color_code = dim.product_color_code
--
left join
     {{ ref("dim_product_item_discount") }} di
on a.event_date = di.report_date 
and a.product_id = di.product_id
and a.product_color_code = di.product_color_code
--
left join
     {{ ref("dim_product_item_availability") }} av
on a.event_date = av.report_date 
and a.product_id = av.product_id
and a.product_color_code = av.product_color_code
--
left join 
     {{ ref("dt_extrapolation_factor_daily_country_grp") }} ex
on a.event_date = ex.login_date
and a.application_country = ex.customer_country_code
)



select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , date_trunc('week',event_date) as report_week
     , cast(date_trunc('week',event_date) as timestamp) as report_week_timestamp_utc
     , product_key
     , application_country
     , first_item_click_list_grp

     , sum(count_impressions) as count_impressions
     , sum(sum_list_impression_position) as sum_list_impression_position
     , sum(count_clicks) as count_clicks
     , sum(sum_list_click_position) as sum_list_click_position

     , sum(discount_rate*unique_impressions) as sum_list_impression_discount_rate
     , sum(discount_rate*unique_view_item) as sum_list_view_item_discount_rate
     
     , sum(size_availability_rate*unique_impressions) as sum_list_impression_availability_rate
     , sum(size_availability_rate*unique_view_item) as sum_list_view_item_availability_rate
     
     , sum(relative_first_list_date * unique_impressions) as sum_list_impressions_days_online
     , sum(relative_first_list_date * unique_clicks) as sum_clicks_days_online

     , sum(unique_impressions) as unique_impressions
     , sum(unique_impressions_w_any_filter) as unique_impressions_w_any_filter
     , sum(unique_impressions_w_valid_filter) as unique_impressions_w_valid_filter
     , sum(unique_impressions_w_size_filter) as unique_impressions_w_size_filter

     , sum(count_view_item) as count_view_item
     , sum(unique_view_item) as unique_view_item
     , sum(unique_clicks) as unique_clicks
     , sum(unique_clicks_w_any_filter) as unique_clicks_w_any_filter
     , sum(unique_clicks_w_valid_filter) as unique_clicks_w_valid_filter
     , sum(unique_clicks_w_size_filter) as unique_clicks_w_size_filter

     , sum(unique_addtocart) as unique_addtocart
     , sum(unique_addtowishlist) as unique_addtowishlist

     , sum(unique_notify_me) as unique_notify_me

     , sum(unique_purchase) as unique_purchase
     , sum(count_items_ordered) as count_items_ordered
     , sum(count_items_returned) as count_items_returned
     , sum(count_items_sold) as count_items_sold
     , sum(count_items_sold_prediction) as count_items_sold_prediction
     , sum(count_items_returned_prediction) as count_items_returned_prediction
     , sum(count_items_returned_anticipated) as count_items_returned_anticipated
     , sum(amt_nmv_anticipated) as amt_nmv_anticipated

     -- EXTRAPOLATED
     , sum(unique_impressions/share_tracked) as unique_impressions_extrapolated
     , sum(unique_clicks/ share_tracked) as unique_clicks_extrapolated
     , sum(unique_view_item/ share_tracked) as unique_view_item_extrapolated
     , sum(unique_addtocart/ share_tracked) as unique_addtocart_extrapolated
     , sum(unique_addtowishlist/ share_tracked) as unique_addtowishlist_extrapolated
     , sum(unique_notify_me/ share_tracked) as unique_notifyme_extrapolated

from base2 
group by 1,2,3,4,5,6
