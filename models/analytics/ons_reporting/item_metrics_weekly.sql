{{
    config(
      unique_key='report_week',
      properties={"partitioning": "ARRAY['report_week']"},
      tags=["level6","many"],
    )
}}



-- set date variables
    -- run date reference - today and 'today' 43 days ago
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
{% set run_date = "'2025-10-27'" %}
{% set run_date_43 = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
    -- start and end dates
    -- start date is calculated as the beginning of the week as of run_date - 2. On Mon and Tue this will resolve to the beginning of the prebvious week.
{% set start_date = "date_trunc('week', date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") ))" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
    -- start and end dates as of 43 days ago
    -- start date is calculated as the beginning of the week as of run_date_43.
    -- end date always is the end of that respective week
{% set start_date_43 = "date_trunc('week', date(" ~ run_date_43 ~ "))" %}
{% set end_date_43   = "date_add('day', " ~ 6 ~ ", date(" ~ start_date_43 ~ ") )" %}


/*
-- test dates - good eg -2025-10-26; 2025-10-27; 2025-10-28;
select date( {{ run_date }} ) as run_date
     , date( {{ start_date }} ) as start_date
     , date( {{ end_date }} ) as end_date
     --
     , date( {{ run_date_43 }} ) as run_date_43
     , date( {{ start_date_43 }} ) as start_date_43
     , date( {{ end_date_43 }} ) as end_date_43
*/


-- get the data from view_item_metrics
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
where (a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
       or
       a.event_date between date( {{ start_date_43 }} ) and date( {{ end_date_43 }} ))
)


-- Join on needed infos 
,base2 as (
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

     , concat(date_format(date_trunc('week', event_date), '%Y-%m-%d'), product_key) as product_date_key

     , product_id
     , product_color_code
     , product_key

     , application_environment
     , first_item_click_list_grp

     , sum(count_impressions) as count_impressions
     , sum(sum_list_impression_position) as sum_list_impression_position
     , sum(count_clicks) as count_clicks
     , sum(sum_list_click_position) as sum_list_click_position

     , sum(discount_rate * unique_impressions) as sum_list_impression_discount_rate
     , sum(discount_rate * unique_view_item) as sum_list_view_item_discount_rate
     
     , sum(size_availability_rate * unique_impressions) as sum_list_impression_availability_rate
     , sum(size_availability_rate * unique_view_item) as sum_list_view_item_availability_rate
     
     , sum(relative_first_list_date * unique_impressions) as sum_list_impressions_days_online
     , sum(relative_first_list_date * unique_clicks) as sum_clicks_days_online

     , sum(unique_impressions) as unique_impressions
     , sum(unique_impressions_w_any_filter) as unique_impressions_w_any_filter
     , sum(unique_impressions_w_valid_filter) as unique_impressions_w_valid_filter
     , sum(unique_impressions_w_size_filter) as unique_impressions_w_size_filter
     , sum(unique_impressions_w_price_filter) as unique_impressions_w_price_filter
     , sum(unique_impressions_w_designer_filter) as unique_impressions_w_designer_filter
     , sum(unique_impressions_w_colour_filter) as unique_impressions_w_colour_filter
     , sum(unique_impressions_w_sleevelength_filter) as unique_impressions_w_sleevelength_filter
     , sum(unique_impressions_w_length_filter) as unique_impressions_w_length_filter
     , sum(unique_impressions_w_ai_filter) as unique_impressions_w_ai_filter

     , sum(count_view_item) as count_view_item
     , sum(unique_view_item) as unique_view_item

     , sum(unique_clicks) as unique_clicks
     , sum(unique_clicks_w_any_filter) as unique_clicks_w_any_filter
     , sum(unique_clicks_w_valid_filter) as unique_clicks_w_valid_filter
     , sum(unique_clicks_w_size_filter) as unique_clicks_w_size_filter
     , sum(unique_clicks_w_price_filter) as unique_clicks_w_price_filter
     , sum(unique_clicks_w_designer_filter) as unique_clicks_w_designer_filter
     , sum(unique_clicks_w_colour_filter) as unique_clicks_w_colour_filter
     , sum(unique_clicks_w_sleevelength_filter) as unique_clicks_w_sleevelength_filter
     , sum(unique_clicks_w_length_filter) as unique_clicks_w_length_filter
     , sum(unique_clicks_w_ai_filter) as unique_clicks_w_ai_filter

     , sum(unique_addtocart) as unique_addtocart
     , sum(unique_addtocart_pdp) as unique_addtocart_pdp

     , sum(unique_addtowishlist) as unique_addtowishlist
     , sum(unique_addtowishlist_pdp) as unique_addtowishlist_pdp
     , sum(unique_addtowishlist_plp) as unique_addtowishlist_plp

     , sum(unique_open_sizeselector) as unique_open_sizeselector
     , sum(unique_select_sizeselector) as unique_select_sizeselector
     , sum(unique_select_sizeselector_eu_size) as unique_select_sizeselector_eu_size
     , sum(unique_select_sizeselector_brand_size) as unique_select_sizeselector_brand_size
     , sum(unique_view_sizeselector_tab) as unique_view_sizeselector_tab
     , sum(unique_click_sizeselector_tab) as unique_click_sizeselector_tab

     , sum(unique_click_sizeselector_tab_eu_size) as unique_click_sizeselector_tab_eu_size
     , sum(unique_click_sizeselector_tab_brand_size) as unique_click_sizeselector_tab_brand_size
     , sum(unique_open_sizeselector_pdp) as unique_open_sizeselector_pdp
     , sum(unique_open_sizeselector_wishlist) as unique_open_sizeselector_wishlist
     , sum(unique_open_sizeselector_cart) as unique_open_sizeselector_cart

     , sum(unique_select_sizeselector_pdp) as unique_select_sizeselector_pdp
     , sum(unique_select_sizeselector_wishlist) as unique_select_sizeselector_wishlist
     , sum(unique_select_sizeselector_cart) as unique_select_sizeselector_cart

     , sum(unique_click_size_chart) as unique_click_size_chart

     , sum(unique_click_productimage) as unique_click_productimage
     , sum(unique_click_productimage_zoom) as unique_click_productimage_zoom

     , sum(unique_view_colour_selector) as unique_view_colour_selector
     , sum(unique_click_colour_selector) as unique_click_colour_selector

     , sum(unique_start_share_process) as unique_start_share_process
     , sum(unique_complete_share_process) as unique_complete_share_process

     , sum(unique_click_designer_name) as unique_click_designer_name

     , sum(unique_notify_me) as unique_notify_me
     , sum(unique_notify_me_pdp) as unique_notify_me_pdp

     , sum(unique_view_product_information) as unique_view_product_information
     , sum(unique_view_fit_and_measurements) as unique_view_fit_and_measurements
     , sum(unique_view_materials_and_care) as unique_view_materials_and_care

     , sum(unique_copy_voucher_code_from_banner_pdp) as unique_copy_voucher_code_from_banner_pdp

     , sum(unique_purchase) as unique_purchase
     , sum(count_items_ordered) as count_items_ordered
     , sum(count_items_returned) as count_items_returned
     , sum(count_items_sold) as count_items_sold
     , sum(count_items_sold_prediction) as count_items_sold_prediction
     , sum(count_items_returned_prediction) as count_items_returned_prediction
     , sum(count_items_returned_anticipated) as count_items_returned_anticipated
     , sum(amt_nmv_anticipated) as amt_nmv_anticipated


     --EXTRAPOLATED
     , sum(unique_impressions / share_tracked)  as unique_impressions_extrapolated
     , sum(unique_clicks / share_tracked)  as unique_clicks_extrapolated
     , sum(unique_view_item / share_tracked)  as unique_view_item_extrapolated
     , sum(unique_addtocart / share_tracked)  as unique_addtocart_extrapolated
     , sum(unique_addtowishlist/ share_tracked)  as unique_addtowishlist_extrapolated
     , sum(unique_notify_me / share_tracked)  as unique_notifyme_extrapolated

from base2 
group by 1,2,3,4,5,6,7,8,9
