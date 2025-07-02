

select traffic_origin
     , sum(visits_loggedin_events) as visits_loggedin_events
from {{ ref('view_visits_based_traffic') }} view_visits_based_traffic
--
left join
     {{ ref('dim_traffic_clustering') }} dim_traffic_clustering
on coalesce(view_visits_based_traffic.event_traffic_campaign,'') = coalesce(dim_traffic_clustering.traffic_campaign,'')
and coalesce(view_visits_based_traffic.event_traffic_source,'') = coalesce(dim_traffic_clustering.traffic_source,'')
and coalesce(view_visits_based_traffic.event_traffic_medium,'') = coalesce(dim_traffic_clustering.traffic_medium,'')
--  
where view_visits_based_traffic.event_date = date'2025-06-02'
and view_visits_based_traffic.traffic_parameter_type = 'attributed'
-- and view_visits_based_traffic.event_traffic_campaign is null
-- and view_visits_based_traffic.event_traffic_source is null
-- and view_visits_based_traffic.event_traffic_medium is null
-- and view_visits_based_traffic.event_traffic_content is null
--
group by 1
order by 1




/*
select is_direct
from {{ ref('dt_attribution_events_final') }}
where event_traffic_campaign_attributed is null
and event_traffic_source_attributed is null
and event_traffic_medium_attributed is null
and event_traffic_content_attributed is null
group by 1
*/