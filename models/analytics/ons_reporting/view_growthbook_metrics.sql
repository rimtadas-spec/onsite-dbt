{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level9","once","many"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}

    -- start and end dates - depending on whether the run is incremental or not
{% if is_incremental() %}

    {% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
    {% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
    {% set date_43    = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}

{% else %}

    {% set start_date = "'2025-01-01'" %}
    {% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
    {% set date_43    = "'2025-01-01'" %} -- dummy

{% endif %}



with fct_user_session as (
select event_date
     , start_timestamp_utc
     , session_id_adj
     , user_id
     --
     , unique_list_impressions_wo_wishlist
     , unique_list_clicks
     , unique_list_addtocarts
     , unique_list_addtowishlists
     , unique_list_transactions
     --
     , unique_list_impressions_stories_wo_wishlist
     , unique_list_clicks_stories
     , unique_list_addtocarts_stories
     , unique_list_addtowishlists_stories
     , unique_list_transactions_stories
     , unique_list_impressions_category_wo_wishlist
     , unique_list_clicks_category
     , unique_list_addtocarts_category
     , unique_list_addtowishlists_category
     , unique_list_transactions_category
     , unique_list_impressions_designer_wo_wishlist
     , unique_list_clicks_designer
     , unique_list_addtocarts_designer
     , unique_list_addtowishlists_designer
     , unique_list_transactions_designer
     , count_open_sizeselector
     , count_select_sizeselector
     --
     , count_orders
     , amt_nmv_before_return
     , count_addtocarts
     , amt_pc_2_reported_anticipated as amt_pc_2_anticipated
     , qty_items_sold
     , amt_nmv_anticipated
     , amt_pc_1_reported_anticipated as amt_pc_1_anticipated
     , amt_discount
     , amt_gmv_at_rrp
     , cast((amt_nmv_before_return) - (amt_nmv_anticipated) as double) as amt_nmv_returns_anticipation
     , amt_purchasing_costs_net_before_return
     
     , total_sales_price_top20positions_viewitemlist
     , unique_list_itemid_impessions_top20
     , total_sales_price_addtocarts
     , count_addtocarts_w_sp
     
     ---home metrics
 
     , count_homefeed_element_views
     , count_homefeed_element_clicks
     
     , with_home_to_stories_click
     , with_home_to_category_click
     , with_home_to_search_click
     , with_home_to_designer_click
     , with_home_to_search_screen_click
     , with_homeonly
     , count_home_views
     , count_productclicks_home
     
     -- filters - normalise these to session level because there is a way to bypass the click filter event at the moment
     , cast(sum(case when count_click_filter_size > 0 then 1 end) over (partition by session_id_adj) as double) as count_click_filter_size
     , cast(sum(case when count_apply_filter_size > 0 then 1 end) over (partition by session_id_adj) as double) as count_apply_filter_size
     --
     , unique_list_impressions_search_wo_wishlist
     , unique_list_clicks_search
     , unique_list_addtocarts_search
     , unique_list_addtowishlists_search
     , unique_list_transactions_search

     , count_productviews
     , unique_itemid_view
from {{ ref("fct_user_session") }}
where event_date = date( {{ date_43 }} )
or event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)

, dim_user_session as (
select event_date
     , session_id_adj
     , case when regexp_like(application_environment,'(?i)app_i') then 'app_ios' else application_environment end as application_environment
     , case when regexp_like(lower(application_environment),'(?i)web') and lower(device_category) != 'smart tv' then concat('WEB_',lower(device_category)) 
            when regexp_like(lower(application_environment),'(?i)app_i') then lower(application_environment)
            when regexp_like(lower(application_environment),'(?i)app_android') then 'APP Android' 
            else 'other' 
       end as application_environment_detail
     --
     ---NCpNA
     , cohort_timestamp_utc
     , customer_activation_timestamp_utc
     , customer_registration_initiation_timestamp_utc
     , date_diff('day', date(customer_activation_timestamp_utc), date(cohort_timestamp_utc)) as days_between_activation_to_cohort
     --
from {{ ref("dim_user_session") }}
where event_date = date( {{ date_43 }} )
or event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


select fct.event_date
     , fct.start_timestamp_utc
     , fct.session_id_adj
     , fct.user_id
     , dim.application_environment
     , dim.application_environment_detail
     --
     , fct.unique_list_impressions_wo_wishlist
     , fct.unique_list_clicks
     , fct.unique_list_addtocarts
     , fct.unique_list_addtowishlists
     , fct.unique_list_transactions
     --
     , fct.unique_list_impressions_stories_wo_wishlist
     , fct.unique_list_clicks_stories
     , fct.unique_list_addtocarts_stories
     , fct.unique_list_addtowishlists_stories
     , fct.unique_list_transactions_stories
     , fct.unique_list_impressions_category_wo_wishlist
     , fct.unique_list_clicks_category
     , fct.unique_list_addtocarts_category
     , fct.unique_list_addtowishlists_category
     , fct.unique_list_transactions_category
     , fct.unique_list_impressions_designer_wo_wishlist
     , fct.unique_list_clicks_designer
     , fct.unique_list_addtocarts_designer
     , fct.unique_list_addtowishlists_designer
     , fct.unique_list_transactions_designer

     , fct.count_open_sizeselector
     , fct.count_select_sizeselector
     --
     , fct.count_orders
     , fct.amt_nmv_before_return
     , fct.count_addtocarts
     , fct.amt_pc_2_anticipated
     , fct.qty_items_sold
     , fct.amt_nmv_anticipated
     , fct.amt_pc_1_anticipated
     , fct.amt_discount
     , fct.amt_gmv_at_rrp
     , fct.amt_nmv_returns_anticipation
     , fct.amt_purchasing_costs_net_before_return
     
     , fct.total_sales_price_top20positions_viewitemlist
     , fct.unique_list_itemid_impessions_top20
     , fct.total_sales_price_addtocarts
     , fct.count_addtocarts_w_sp
     
     ---home metrics
 
     , fct.count_homefeed_element_views
     , fct.count_homefeed_element_clicks
     
     , fct.with_home_to_stories_click
     , fct.with_home_to_category_click
     , fct.with_home_to_search_click
     , fct.with_home_to_designer_click
     , fct.with_home_to_search_screen_click
     , fct.with_homeonly
     , fct.count_home_views
     , fct.count_productclicks_home
     
     ---NCpNA
     , dim.cohort_timestamp_utc
     , dim.customer_activation_timestamp_utc
     , dim.customer_registration_initiation_timestamp_utc
     , dim.days_between_activation_to_cohort
     
     -- filters
     , fct.count_click_filter_size
     , fct.count_apply_filter_size
--search metrics
     , unique_list_impressions_search_wo_wishlist
     , unique_list_clicks_search
     , unique_list_addtocarts_search
     , unique_list_addtowishlists_search
     , unique_list_transactions_search
--PDP view metrics
     , count_productviews
     , unique_itemid_view
     
from fct_user_session fct
inner join dim_user_session dim on fct.event_date = dim.event_date and fct.session_id_adj = dim.session_id_adj