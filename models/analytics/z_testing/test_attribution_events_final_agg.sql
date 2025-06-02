
{% set start_date = "'2025-05-30'"  %}
{% set end_date   = "'2025-05-30'"  %}

/*
select count(*) from (
select event_date
	 , user_id
	 , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
	 , event_name
	 , event_timestamp_utc
	 --
	 , event_traffic_campaign
	 , event_traffic_source
     , event_traffic_medium
     , event_traffic_content
	 --
     , is_direct
    --  , days_since_previous_nondirect
	 , try(cast(days_since_previous_nondirect as bigint)) as days_since_previous_nondirect
	 --
    --  , coalesce(event_traffic_campaign_attributed_w_excl, 'direct') as event_traffic_campaign_attributed_w_excl
	--  , coalesce(event_traffic_source_attributed_w_excl,   'direct') as event_traffic_source_attributed_w_excl
    --  , coalesce(event_traffic_medium_attributed_w_excl,   'direct') as event_traffic_medium_attributed_w_excl
    --  , coalesce(event_traffic_content_attributed_w_excl,  'direct') as event_traffic_content_attributed_w_excl
	 , event_traffic_campaign_attributed_w_excl
	 , event_traffic_source_attributed_w_excl
	 , event_traffic_medium_attributed_w_excl
	 , event_traffic_content_attributed_w_excl
	 --
	 , event_traffic_campaign_attributed_w_excl is null and
	   event_traffic_source_attributed_w_excl 	is null and
	   event_traffic_medium_attributed_w_excl	is null and
	   event_traffic_content_attributed_w_excl 	is null
	   as is_direct_attributed_w_excl
	 --
    --  , days_since_previous_nondirect_or_excl
	 , try(cast(days_since_previous_nondirect_or_excl as bigint)) as days_since_previous_nondirect_or_excl
	 --
     , cast(sum(count_addtocarts) as double) as count_addtocarts
     , cast(sum(count_addtowishlists) as double) as count_addtowishlists
     , cast(sum(count_productclicks) as double) as count_productclicks
     , coalesce( sum(count_addtocarts) ,0) + coalesce( sum(count_addtowishlists) ,0) as count_addto_events
	 --
from {{ ref('dt_attribution_events_final') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and user_id is not null
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17
)
-- 1,237,560
*/

/*
-- select count(*) from (
select user_id
	 , session_id
	 , event_date
	 , event_timestamp_utc
	 , event_name
	 , application_environment
	 , event_traffic_source
	 , event_traffic_campaign
     , event_traffic_medium
     , is_direct
     , days_since_previous_nondirect
     , hours_since_previous_nondirect
     , event_traffic_source_attributed
     , event_traffic_campaign_attributed
     , event_traffic_medium_attributed
     , days_since_previous_nondirect_or_excl
     , hours_since_previous_nondirect_or_excl
     , event_traffic_source_attributed_w_excl
     , event_traffic_campaign_attributed_w_excl
     , event_traffic_medium_attributed_w_excl
     , count_addtocarts
     , count_addtowishlists
     , count_productclicks
     , coalesce(count_addtocarts,0) + coalesce(count_addtowishlists,0) as count_addto_events
from {{ ref('dt_attribution_events_final') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and user_id is not null
-- )
-- 1,413,696
*/


-- A4A60A6579C14C01A9E820072CC53B851748636960
-- 93313DFD0A7942098424CF989F0E29981748608707

/*
select event_date
     , user_id
     , sum(count_addtocarts) as count_addtocarts
     , sum(count_addtowishlists) as count_addtowishlists
     , sum(count_productclicks) as count_productclicks
     , sum(count_addto_events) as count_addto_events
from (
select event_date
	 , user_id
	 , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
	 , event_name
	 , event_timestamp_utc
	 --
	 , event_traffic_campaign
	 , event_traffic_source
     , event_traffic_medium
     , event_traffic_content
	 --
     , is_direct
	 , try(cast(days_since_previous_nondirect as bigint)) as days_since_previous_nondirect
	 --
	 , event_traffic_campaign_attributed_w_excl
	 , event_traffic_source_attributed_w_excl
	 , event_traffic_medium_attributed_w_excl
	 , event_traffic_content_attributed_w_excl
	 --
	 , event_traffic_campaign_attributed_w_excl is null and
	   event_traffic_source_attributed_w_excl 	is null and
	   event_traffic_medium_attributed_w_excl	is null and
	   event_traffic_content_attributed_w_excl 	is null
	   as is_direct_attributed_w_excl
	 --
	 , try(cast(days_since_previous_nondirect_or_excl as bigint)) as days_since_previous_nondirect_or_excl
	 --
     , cast(sum(count_addtocarts) as double) as count_addtocarts
     , cast(sum(count_addtowishlists) as double) as count_addtowishlists
     , cast(sum(count_productclicks) as double) as count_productclicks
     , coalesce( sum(count_addtocarts) ,0) + coalesce( sum(count_addtowishlists) ,0) as count_addto_events
	 --
from {{ ref('dt_attribution_events_final') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and user_id is not null
and session_id in ('A4A60A6579C14C01A9E820072CC53B851748636960','93313DFD0A7942098424CF989F0E29981748608707')
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17
) group by 1,2,3
order by 1,2,3
*/

/*
select event_date
     , user_id
     , session_id
     , sum(count_addtocarts) as count_addtocarts
     , sum(count_addtowishlists) as count_addtowishlists
     , sum(count_productclicks) as count_productclicks
     , sum(count_addto_events) as count_addto_events
from (
select user_id
	 , session_id
	 , event_date
	 , event_timestamp_utc
	 , event_name
	 , application_environment
	 , event_traffic_source
	 , event_traffic_campaign
     , event_traffic_medium
     , is_direct
     , days_since_previous_nondirect
     , hours_since_previous_nondirect
     , event_traffic_source_attributed
     , event_traffic_campaign_attributed
     , event_traffic_medium_attributed
     , days_since_previous_nondirect_or_excl
     , hours_since_previous_nondirect_or_excl
     , event_traffic_source_attributed_w_excl
     , event_traffic_campaign_attributed_w_excl
     , event_traffic_medium_attributed_w_excl
     , count_addtocarts
     , count_addtowishlists
     , count_productclicks
     , coalesce(count_addtocarts,0) + coalesce(count_addtowishlists,0) as count_addto_events
from {{ ref('dt_attribution_events_final') }}
-- from {{ ref('dt_ga_attribution_events_final') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and user_id is not null
and session_id in ('A4A60A6579C14C01A9E820072CC53B851748636960','93313DFD0A7942098424CF989F0E29981748608707')
)
group by 1,2,3
order by 1,2,3
*/



/*
select event_date
     , session_id
     , event_name
     , count(*) as events
from iceberg.ons_analytics_raw.ga_events
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and session_id = '93313DFD0A7942098424CF989F0E29981748608707'
and event_name in ('add_to_cart','add_to_wishlist','select_item')
group by 1,2,3
order by 1,2,3
*/

/*
select *
from {{ ref('dt_attribution_events_clean') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and session_id = '93313DFD0A7942098424CF989F0E29981748608707'
*/




select event_date
     , session_id
     , page_screen as session_landing_page
from {{ ref('ga_events_page_screen_views') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and page_screen_rank_asc = 1
and session_id = '93313DFD0A7942098424CF989F0E29981748608707'
group by 1,2,3