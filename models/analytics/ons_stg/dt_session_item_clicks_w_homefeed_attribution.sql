{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level5","home"],
    )
}}


-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}


with select_item_base as (
select *
  , CASE WHEN LOWER(item_list_name) LIKE '%/designers/%' THEN item_list_name_3 END AS DESIGNER_ID
  from  {{ ref('dt_session_item_clicks_enriched') }} a  
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )

)
-- Fix the designer list so we can map it 
,select_item_mapped as (
select a.*
, CASE WHEN LOWER(item_list_name) LIKE '%/designers/%' THEN 
     CONCAT(item_list_name_1, '/', item_list_name_2, '/', b.designer_name) 
ELSE item_list_name END AS item_list_name_vf
from select_item_base a 
left join iceberg.dat_core.dim_designer b
 on lower(a.designer_id)=lower(cast(b.designer_id as varchar))
) 
--getting the productclicks from home staging events attribution table along with the home dimensions
, homefeed_clicks as (
select 
element_type
, event_date
, session_id
, user_id
, creative_name
, promotion_id
, location_id
, first_click_timestamp
, productclick_firstevent
, item_id
, item_list_name
, lower(creative_name) in (select distinct lower(homefeed_elements) from bigquery.rd_playground.is_homefeed_element)
or lower(creative_name) like '%campaign carousel%'
or lower(promotion_id) like 'campaign_%' 
or lower(promotion_id) like '%product slider%' 
or lower(promotion_id) in (select distinct lower(homefeed_elements) from bigquery.rd_playground.is_homefeed_element)
or lower(creative_name) like '%/topseller/%'
as is_feed_element
,case 
        when lower(creative_name) like '%herocampaignssub%' then 'HeroCampaignsSub'
        when lower(creative_name) like '%promotioncampaignssub%' then 'PromotionCampaignsSub'
        when lower(creative_name) like '%seasonaldiscountscampaignssub%' then 'SeasonalDiscountsCampaignsSub'
        when lower(creative_name) like '%designercampaignssub%' then 'DesignerCampaignsSub'
        when lower(creative_name) like '%topsellercampaignssub%' then 'TopsellerCampaignsSub'
        when lower(creative_name) like '%inspocampaignssub%' then 'InspoCampaignsSub'
        when lower(creative_name) like '%pricedropcampaignssub%' or lower(creative_name) like '%pricedropscampaignssub%' then 'PriceDropCampaignsSub'
        when lower(creative_name) like '%newcampaignssub%' then 'NewCampaignsSub'
        when lower(creative_name) like '%categorycampaignssub%' then 'CategoryCampaignsSub'
        when lower(creative_name) like '%luxurycampaign%' then 'LuxuryCampaigns'
        when lower(creative_name) like '%herocampaign%' then 'HeroCampaigns'
        when lower(creative_name) like '%promotioncampaign%' then 'PromotionCampaigns'
        when lower(creative_name) like '%seasonaldiscountscampaign%' then 'SeasonalDiscountsCampaigns'
        when lower(creative_name) like '%designercampaign%' then 'DesignerCampaigns'
        when lower(creative_name) like '%topsellercampaign%' then 'TopsellerCampaigns'
        when lower(creative_name) like '%inspocampaign%' then 'InspoCampaigns'
        when lower(creative_name) like '%pricedropcampaign%' or lower(creative_name) like '%pricedropscampaign%' then 'PriceDropCampaigns'
        when lower(creative_name) like '%newcampaign%' then 'NewCampaigns'
        when lower(creative_name) like '%categorycampaign%' then 'CategoryCampaigns'
        when lower(creative_name) like '%toppickscampaign%' then 'TopPicksCampaigns'
        when lower(creative_name) like '%designericon%' then 'DesignerQuickLinks'
        when lower(creative_name) like '%categoryicon%' then 'CategoryIcons'
        when lower(creative_name) in ('webshophomepagebanner','appimagebanner') then 'HomepageBanner'
        when lower(creative_name) in ('diamond article seeall','diamond article slider') then 'DiamondArticleSlider'
        when lower(creative_name) like '%/topseller/%'  or lower(creative_name) = 'topsellerseeall' then 'TopsellerProductSlider'
        when lower(creative_name) like '%continue browsing%'  or lower(creative_name) = 'continuebrowsingseeall' then 'ContinueBrowsingSlider'
        when lower(creative_name) like 'favouritedesignerseeall' or lower(creative_name) like 'favourite%designer%new%in' then 'FavoriteDesignerSlider - NewIn'
        when lower(creative_name) like 'wl low stock' or lower(creative_name) like 'wl price drop' or lower(creative_name) like 'wl promotion' then 'Wishlist - Hot Article'
        when lower(creative_name) like '%campaign%' or lower(promotion_id) like 'campaign_%' then 'Campaigns'
        else creative_name 
        end as homefeed_element
from  {{ ref('dt_homefeed_events_attribution') }} dhea 
where (event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
and cast(productclick_firstevent as timestamp) >= cast(first_click_timestamp as timestamp)
and cast(productclick_firstevent as timestamp) is not null
and campaign_clicked>0

group by 1,2,3,4,5,6,7,8,9,10,11
)
--getting the product clicks from homefeed stories and home page banner mapped to the select item base
, homefeed_campaign_productcliks as (
select
a.event_name
, a.event_date
, a.session_id
, a.session_id_adj
, a.user_id
, a.event_timestamp_utc
, a.item_id
, a.product_id
, a.product_color_code
, a.item_list_name
, a.item_list_id
, a.item_list_index
, a.item_list_gender
, a.item_list_is_luxury
, a.active_filter
, a.active_filter_flag
, a.page_screen
, a.search_source
, a.item_list_name_1
, a.item_list_name_2
, a.item_list_name_3
, a.item_list_name_vf
, max(coalesce(b.creative_name, c.creative_name)) as creative_name
, max(coalesce(b.promotion_id, c.promotion_id)) as promotion_id
, min(coalesce(b.first_click_timestamp, c.first_click_timestamp)) as first_click_timestamp
, max(coalesce(b.is_feed_element, c.is_feed_element)) as is_feed_element
, max(coalesce(b.homefeed_element, c.homefeed_element)) as homefeed_element
from select_item_mapped a
left join
homefeed_clicks b
on a.event_date = b.event_date
and a.session_id = b.session_id
and ( item_list_name_3 = b.promotion_id 
and LOWER(a.item_list_name) LIKE '%campaigns%')
and a.event_timestamp_utc>=b.productclick_firstevent
and a.event_timestamp_utc>=b.first_click_timestamp
left join
homefeed_clicks c
on a.event_date = c.event_date
and a.session_id = c.session_id
and lower(a.item_list_name) like '%supercategory%'
and lower(c.promotion_id) like '%supercategory%'
and a.event_timestamp_utc>=c.productclick_firstevent
and a.event_timestamp_utc>=c.first_click_timestamp
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22
) 
--getting the product clicks from homefeed CQL and DQL and home page banner mapped to the select item base
, homfeed_cql_dql_productclicks as (
select
a.event_name
, a.event_date
, a.session_id
, a.session_id_adj
, a.user_id
, a.event_timestamp_utc
, a.item_id
, a.product_id
, a.product_color_code
, a.item_list_name
, a.item_list_id
, a.item_list_index
, a.item_list_gender
, a.item_list_is_luxury
, a.active_filter
, a.active_filter_flag
, a.page_screen
, a.search_source
, a.item_list_name_1
, a.item_list_name_2
, a.item_list_name_3
, a.item_list_name_vf
, max(coalesce(a.creative_name,b.creative_name, c.creative_name)) as creative_name
--, null as promotion_id
, max(coalesce(a.promotion_id,b.promotion_id, c.promotion_id)) as promotion_id
--, null as first_click_timestamp
, min(coalesce(a.first_click_timestamp,b.first_click_timestamp, c.first_click_timestamp)) as first_click_timestamp
, max(coalesce(a.is_feed_element,b.is_feed_element, c.is_feed_element)) as is_feed_element
, max(coalesce(a.homefeed_element,b.homefeed_element, c.homefeed_element)) as homefeed_element
from 
homefeed_campaign_productcliks a
left join
homefeed_clicks b
on a.event_date = b.event_date
and a.session_id = b.session_id
and a.event_timestamp_utc>=b.productclick_firstevent
and a.event_timestamp_utc>=b.first_click_timestamp
AND LOWER(b.creative_name) LIKE '%categoryicons%'
and lower(a.item_list_name) =lower(b.item_list_name)
left join
homefeed_clicks c
on a.event_date = c.event_date
and a.session_id = c.session_id
and a.event_timestamp_utc>=c.productclick_firstevent
and a.event_timestamp_utc>=c.first_click_timestamp
AND (lower(c.creative_name) like '%designerslider%' or lower(c.creative_name) like '%designericon%')
and lower(a.item_list_name_vf) =lower(c.item_list_name)
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22
)
--getting the product clicks from homefeed product sliders and home page banner mapped to the select item base
, homefeed_product_slider_productclicks as (
select distinct
a.event_name
, a.event_date
, a.session_id
, a.session_id_adj
, a.user_id
, a.event_timestamp_utc
, a.item_id
, a.product_id
, a.product_color_code
, a.item_list_name
, a.item_list_id
, a.item_list_index
, a.item_list_gender
, a.item_list_is_luxury
, a.active_filter
, a.active_filter_flag
, a.page_screen
, a.search_source
, a.item_list_name_1
, a.item_list_name_2
, a.item_list_name_3
, a.item_list_name_vf
, coalesce(a.creative_name,b.creative_name) as creative_name
, coalesce(a.promotion_id,b.promotion_id) as promotion_id
, coalesce(a.first_click_timestamp,b.first_click_timestamp) as first_click_timestamp
, coalesce(a.is_feed_element,b.is_feed_element) as is_feed_element
, coalesce(a.homefeed_element,b.homefeed_element) as homefeed_element
from 
homfeed_cql_dql_productclicks a
left join
homefeed_clicks b
on a.event_date = b.event_date
and a.session_id = b.session_id
and b.element_type ='sliders'
and lower(a.item_list_name) = lower(b.item_list_name)
and a.item_id = b.item_id
and a.event_timestamp_utc>=b.productclick_firstevent
and a.event_timestamp_utc>=b.first_click_timestamp
)

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , * 
from homefeed_product_slider_productclicks
