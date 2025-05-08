{{
    config(
      materialized='incremental',
      unique_key='order_timestamp',
      properties={"partitioning": "ARRAY['order_timestamp']"},
      incremental_strategy='delete+insert',
      tags=["starburst","attribution","level4","bq"],
	  on_schema_change='append_new_columns',
    )
}}

SELECT
      order_code
      , cast(order_date as date) as order_timestamp
      , session_id
      , cast(event_date as date) as event_timestamp

      --, days_before_transaction
      , attribution_window_7d
      , attribution_window_14d

      , event_traffic_campaign_attr_excl_src_7d
      , event_traffic_source_attr_excl_src_7d
      , event_traffic_medium_attr_excl_src_7d

      , case
          when event_traffic_source_attr_excl_src_7d = 'special-campaign'
          then lower(replace(substring(event_traffic_campaign_attr_excl_src_7d,4,strpos(event_traffic_campaign_attr_excl_src_7d,':',4)-4),':','_'))
          when event_traffic_source_attr_excl_src_7d in ('newsletter-daily','newsletter-bi-weekly','journey')
           then lower(replace(substring(event_traffic_campaign_attr_excl_src_7d,4,strpos(event_traffic_campaign_attr_excl_src_7d,':',2)+1),':','_'))
          end as message_send_date_key_7d
        , upper(substring(event_traffic_campaign_attr_excl_src_7d,1,2)) as customer_country_7d


      , event_traffic_campaign_attr_excl_src_14d
      , event_traffic_source_attr_excl_src_14d
      , event_traffic_medium_attr_excl_src_14d

      , case
          when event_traffic_source_attr_excl_src_14d = 'special-campaign'
          then lower(replace(substring(event_traffic_campaign_attr_excl_src_14d,4,strpos(event_traffic_campaign_attr_excl_src_14d,':',4)-4),':','_'))
          when event_traffic_source_attr_excl_src_14d in ('newsletter-daily','newsletter-bi-weekly','journey')
          then lower(replace(substring(event_traffic_campaign_attr_excl_src_14d,4,strpos(event_traffic_campaign_attr_excl_src_14d,':',2)+1),':','_'))
          end as message_send_date_key_14d
        , upper(substring(event_traffic_campaign_attr_excl_src_14d,1,2)) as customer_country_14d


      , sum(amt_nmv_anticipated_attributed_last_sum_7d) as amt_nmv_anticipated_attributed_lastclick_7d
      , sum(amt_nmv_anticipated_attributed_sum_sessionvalue_v2_7d) as amt_nmv_anticipated_attributed_sessionvalue_7d
      , sum(amt_pc_2_anticipated_attributed_last_sum_7d) as amt_pc2_anticipated_attributed_lastclick_7d
      , sum(amt_pc_2_anticipated_attributed_sessionvalue_v2_7d) as amt_pc2_anticipated_attributed_sessionvalue_7d
      , sum(order_quantity_attributed_last_sum_7d) as orders_attributed_lastclick_7d
      , sum(order_quantity_attributed_sum_sessionvalue_v2_7d) as orders_attributed_sessionvalue_7d
      , sum(order_items_attributed_last_7d) as items_attributed_lastclick_7d
      , sum(order_items_attributed_sessionvalue_v2_7d) as items_attributed_sessionvalue_7d

      , sum(amt_nmv_anticipated_attributed_last_sum_14d) as amt_nmv_anticipated_attributed_lastclick_14d
      , sum(amt_nmv_anticipated_attributed_sum_sessionvalue_v2_14d) as amt_nmv_anticipated_attributed_sessionvalue_14d
      , sum(amt_pc_2_anticipated_attributed_last_sum_14d) as amt_pc2_anticipated_attributed_lastclick_14d
      , sum(amt_pc_2_anticipated_attributed_sessionvalue_v2_14d) as amt_pc2_anticipated_attributed_sessionvalue_14d
      , sum(order_quantity_attributed_last_sum_14d)  as orders_attributed_lastclick_14d
      , sum(order_quantity_attributed_sum_sessionvalue_v2_14d)  as orders_attributed_sessionvalue_14d
      , sum(order_items_attributed_last_14d) as items_attributed_lastclick_14d
      , sum(order_items_attributed_sessionvalue_v2_14d) as items_attributed_sessionvalue_14d

    FROM {{ ref('fct_traffic_attribution_legacy') }}--iceberg.ons_analytics_mrt.fct_traffic_attribution_legacy
    where
    {% if is_incremental() %}
	order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
    {% else %}
    order_date between date('2024-02-12') and {{var("end_dt_1")}} -- in case it's not increamental it will only take data from 02.12.2024
    {% endif %}
    GROUP BY 1,2,3,4,5,6,7,8 ,9,10,11,12,13,14