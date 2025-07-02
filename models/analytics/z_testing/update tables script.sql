
--------

{% set start_date = "'2025-06-02'" %}
{% set end_date = "'2025-06-02'" %}


UPDATE {{ ref('dt_attribution_events_final') }}
SET 
    event_traffic_campaign_attributed = (select distinct 'direct' as event_traffic_campaign_attributed
                                         from {{ ref('dt_attribution_events_final') }} b
                                         where b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
                                         and {{ ref('dt_attribution_events_final') }}.event_date = b.event_date
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_campaign_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_source_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_medium_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_content_attributed is null
                                        ),
    event_traffic_source_attributed = (select distinct 'direct' as event_traffic_source_attributed
                                         from {{ ref('dt_attribution_events_final') }} b
                                         where b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
                                         and {{ ref('dt_attribution_events_final') }}.event_date = b.event_date
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_campaign_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_source_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_medium_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_content_attributed is null
                                        ),
    event_traffic_medium_attributed = (select distinct 'direct' as event_traffic_medium_attributed
                                         from {{ ref('dt_attribution_events_final') }} b
                                         where b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
                                         and {{ ref('dt_attribution_events_final') }}.event_date = b.event_date
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_campaign_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_source_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_medium_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_content_attributed is null
                                        ),
    event_traffic_content_attributed = (select distinct 'direct' as event_traffic_content_attributed
                                         from {{ ref('dt_attribution_events_final') }} b
                                         where b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
                                         and {{ ref('dt_attribution_events_final') }}.event_date = b.event_date
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_campaign_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_source_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_medium_attributed is null
                                         and {{ ref('dt_attribution_events_final') }}.event_traffic_content_attributed is null
                                        )
where {{ ref('dt_attribution_events_final') }}.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and {{ ref('dt_attribution_events_final') }}.event_traffic_campaign_attributed is null
and {{ ref('dt_attribution_events_final') }}.event_traffic_source_attributed is null
and {{ ref('dt_attribution_events_final') }}.event_traffic_medium_attributed is null
and {{ ref('dt_attribution_events_final') }}.event_traffic_content_attributed is null


--------------


UPDATE "iceberg"."ons_analytics_stg"."dt_attribution_events_final"
SET 
    event_traffic_campaign_attributed = (select distinct 'direct' as event_traffic_campaign_attributed
                                         from "iceberg"."ons_analytics_stg"."dt_attribution_events_final" b
                                         where "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_date = b.event_date
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_campaign_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_source_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_medium_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_content_attributed is null
                                        ),
    event_traffic_source_attributed = (select distinct 'direct' as event_traffic_source_attributed
                                         from "iceberg"."ons_analytics_stg"."dt_attribution_events_final" b
                                         where "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_date = b.event_date
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_campaign_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_source_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_medium_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_content_attributed is null
                                        ),
    event_traffic_medium_attributed = (select distinct 'direct' as event_traffic_medium_attributed
                                         from "iceberg"."ons_analytics_stg"."dt_attribution_events_final" b
                                         where "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_date = b.event_date
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_campaign_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_source_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_medium_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_content_attributed is null
                                        ),
    event_traffic_content_attributed = (select distinct 'direct' as event_traffic_content_attributed
                                         from "iceberg"."ons_analytics_stg"."dt_attribution_events_final" b
                                         where "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_date = b.event_date
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_campaign_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_source_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_medium_attributed is null
                                         and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_content_attributed is null
                                        )
where "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_campaign_attributed is null
and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_source_attributed is null
and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_medium_attributed is null
and "iceberg"."ons_analytics_stg"."dt_attribution_events_final".event_traffic_content_attributed is null