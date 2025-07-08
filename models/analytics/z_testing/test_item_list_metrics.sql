
{% set start_date = "'2025-06-03'" %}
{% set end_date = "'2025-06-03'" %}


select event_date
, cast(count(distinct a.user_id) as double) as users_w_impression
, cast(count(distinct concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar))) as double) as sessions_w_impression
, cast(sum(a.unique_item_impressions) as double) as unique_item_impressions
, cast(sum(a.count_impressions) as double) as count_impressions

, cast(count(distinct case when a.count_clicks > 0 then a.user_id end) as double) as users_w_click
, cast(count(distinct case when a.count_clicks > 0 then concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar)) end) as double) as sessions_w_click
, cast(sum(a.count_clicks) as double) as count_clicks

, cast(count(distinct case when a.count_addtocarts > 0 then a.user_id end) as double) as users_w_addtocart
, cast(count(distinct case when a.count_addtocarts > 0 then concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar)) end) as double) as sessions_w_addtocart
, cast(sum(a.count_addtocarts) as double) as count_addtocarts

, cast(count(distinct case when a.count_addtowishlists > 0 then a.user_id end) as double) as users_w_addtowishlist
, cast(count(distinct case when a.count_addtowishlists > 0 then concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar)) end) as double) as sessions_w_addtowishlist
, cast(sum(a.count_addtowishlists) as double) as count_addtowishlists

, cast(count(distinct case when a.count_transactions > 0 then a.user_id end) as double) as users_w_transaction
, cast(count(distinct case when a.count_transactions > 0 then concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar)) end) as double) as sessions_w_transaction
, cast(sum(a.count_transactions) as double) as count_transactions

-- measures with filter
, cast(count(distinct case when a.count_impressions_w_filter > 0 then a.user_id end ) as double) as users_w_impression_w_filter
, cast(count(distinct case when a.count_impressions_w_filter > 0 then concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar)) end) as double) as sessions_w_impression_w_filter
, cast(min(a.unique_item_impressions_w_filter) as double) as unique_item_impressions_w_filter
, cast(min(case when a.count_impressions_w_filter > 0 then a.count_impressions_w_filter end) as double) as count_impressions_w_filter

, cast(count(distinct case when a.count_clicks_w_filter > 0 then a.user_id end) as double) as users_w_click_w_filter
, cast(count(distinct case when a.count_clicks_w_filter > 0 then concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar)) end) as double) as sessions_w_click_w_filter
, cast(sum(case when a.count_clicks_w_filter > 0 then 1 else 0 end) as double) as count_clicks_w_filter

, cast(count(distinct case when a.count_addtocarts_w_filter > 0 then a.user_id end) as double) as users_w_addtocart_w_filter
, cast(count(distinct case when a.count_addtocarts_w_filter > 0 then concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar)) end) as double) as sessions_w_addtocart_w_filter
, cast(sum(case when a.count_addtocarts_w_filter > 0 then 1 else 0 end) as double) as count_addtocarts_w_filter

, cast(count(distinct case when a.count_addtowishlists_w_filter > 0 then a.user_id end) as double) as users_w_addtowishlist_w_filter
, cast(count(distinct case when a.count_addtowishlists_w_filter > 0 then concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar)) end) as double) as sessions_w_addtowishlist_w_filter
, cast(sum(case when a.count_addtowishlists_w_filter > 0 then 1 else 0 end) as double) as count_addtowishlists_w_filter

, cast(count(distinct case when a.count_transactions_w_filter > 0 then a.user_id end) as double) as users_w_transaction_w_filter
, cast(count(distinct case when a.count_transactions_w_filter > 0 then concat(a.session_id_adj,a.item_list_name,cast(a.is_luxury as varchar)) end) as double) as sessions_w_transaction_w_filter
, cast(sum(case when a.count_transactions_w_filter > 0 then 1 else 0 end) as double) as count_transactions_w_filter

-- discount rate
-- , cast(sum(a.amt_rrp_total) as double) as amt_rrp_total
-- , cast(sum(a.amt_sales_price_total) as double) as amt_sales_price_total
-- 

from iceberg.ons_analytics_mrt.fct_item_list_metrics a
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1
order by 1