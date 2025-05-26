/*
select event_traffic_campaign
     , regexp_replace(event_traffic_campaign,'(?i)%(25)*3a',':') as event_traffic_campaign_fixed
     , count(*) as count_events
from iceberg.ons_analytics_raw.ga_events
where event_traffic_campaign is not null
and event_date >= date'2025-05-01'
-- and event_date between date'2024-05-01' and date'2024-05-31'
and regexp_like(event_traffic_campaign,'%')
group by 1,2
order by 1
*/




select 'ga4' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
	 , event_timestamp_local
	 , event_timestamp_utc
     , event_name
     , session_id
     , user_pseudo_id
     , user_id
     , payment_type
     , transaction_id
     , value_local
     , screen_name_full
     , screen_name_clean
     , page_full
     , page_clean
     , page_screen
     , item_list_name
     , item_list_id
	 , item_list_index
	 , is_luxury
     , gender
     , case when item_id in ('(not set)','','(none)') then null else item_id end as item_id
     , case when promotion_id in ('(not set)','','(none)') then null else promotion_id end as promotion_id
     , case when creative_name in ('(not set)','','(none)') then null else creative_name end as creative_name
     , case when event_traffic_source in ('(not set)','','(none)') then null else event_traffic_source end as event_traffic_source
     , case when event_traffic_medium in ('(not set)','','(none)') then null else event_traffic_medium end as event_traffic_medium
     , regexp_replace(event_traffic_campaign,'(?i)%(25)*3a', ':') as event_traffic_campaign
     , location_id
     , filter_group
     , page_load
     , search_results
     , search_term
     , search_source
     , checkout_express
     , checkout_coupon
     , filter_value
     , click_type
     , element
     , navigation_tree
     , selected_size
     , designer_click_option
	 , cart_qty
	 , favourite_designer
     , method
     , error_message
     , sorting_group
     , apply_sorting
     , active_filter
     , invitation_campaign
     , experiment_id
     , variation_id
     , voucher_category
     , voucher_type
     , voucher_value
     , registration_id
     , acq_anonymous_id
     , cart_type
     , game_type
     , game_prize_won
     , quantity
     , invitation_code
     , timer_hash
     , section_position
     , size_type
     , active_product_image
	 -- keep the raw content parameter for reference
     , event_traffic_content_raw
     -- fix know typos in the content parameter - the macro 'transform_traffic_content' is defined in /macros/transform_traffic_content.sql
     , concat(
              case when split_part(event_traffic_content_raw,':',1) like '%g-g-f%'      	then replace( split_part(event_traffic_content_raw,':',1) , 'g-g-f'     , 'g-f'  )
              	   when split_part(event_traffic_content_raw,':',1) like '%e-headline%' 	then replace( split_part(event_traffic_content_raw,':',1) , 'e-headline', 'e-hl' )
              	   when regexp_like( split_part(event_traffic_content_raw,':',1) ,'img\d+') then replace( split_part(event_traffic_content_raw,':',1) , 'img'       , 'img_' )
              	   when split_part(event_traffic_content_raw,':',1) like '%p-'          	then replace( split_part(event_traffic_content_raw,':',1) , 'p-'        , 'p-%'  )
                   else split_part(event_traffic_content_raw,':',1)
              end

              , ':' ,

              case when split_part(event_traffic_content_raw,':',2) like '%g-g-f%'      	then replace( split_part(event_traffic_content_raw,':',2) , 'g-g-f'     , 'g-f'  )
              	   when split_part(event_traffic_content_raw,':',2) like '%e-headline%' 	then replace( split_part(event_traffic_content_raw,':',2) , 'e-headline', 'e-hl' )
              	   when regexp_like( split_part(event_traffic_content_raw,':',2) ,'img\d+') then replace( split_part(event_traffic_content_raw,':',2) , 'img'       , 'img_' )
              	   when split_part(event_traffic_content_raw,':',2) like '%p-'          	then replace( split_part(event_traffic_content_raw,':',2) , 'p-'        , 'p-%'  )
                   else split_part(event_traffic_content_raw,':',2)
              end

              , ':' ,
             
              case when split_part(event_traffic_content_raw,':',3) like '%g-g-f%'      	then replace( split_part(event_traffic_content_raw,':',3) , 'g-g-f'     , 'g-f'  )
             	   when split_part(event_traffic_content_raw,':',3) like '%e-headline%' 	then replace( split_part(event_traffic_content_raw,':',3) , 'e-headline', 'e-hl' )
             	   when regexp_like( split_part(event_traffic_content_raw,':',3) ,'img\d+') then replace( split_part(event_traffic_content_raw,':',3) , 'img'       , 'img_' )
             	   when split_part(event_traffic_content_raw,':',3) like '%p-'          	then replace( split_part(event_traffic_content_raw,':',3) , 'p-'        , 'p-%'  )
                   else split_part(event_traffic_content_raw,':',3)
              end

              , ':' ,
             
              case when split_part(event_traffic_content_raw,':',4) like '%g-g-f%'      	then replace( split_part(event_traffic_content_raw,':',4) , 'g-g-f'     , 'g-f'  )
             	   when split_part(event_traffic_content_raw,':',4) like '%e-headline%' 	then replace( split_part(event_traffic_content_raw,':',4) , 'e-headline', 'e-hl' )
             	   when regexp_like( split_part(event_traffic_content_raw,':',4) ,'img\d+') then replace( split_part(event_traffic_content_raw,':',4) , 'img'       , 'img_' )
             	   when split_part(event_traffic_content_raw,':',4) like '%p-'          	then replace( split_part(event_traffic_content_raw,':',4) , 'p-'        , 'p-%'  )
                   else split_part(event_traffic_content_raw,':',4)
              end
            
             , ':' ,

              case when split_part(event_traffic_content_raw,':',5) like '%g-g-f%'      	then replace( split_part(event_traffic_content_raw,':',5) , 'g-g-f'     , 'g-f'  )
              	   when split_part(event_traffic_content_raw,':',5) like '%e-headline%' 	then replace( split_part(event_traffic_content_raw,':',5) , 'e-headline', 'e-hl' )
              	   when regexp_like( split_part(event_traffic_content_raw,':',5) ,'img\d+') then replace( split_part(event_traffic_content_raw,':',5) , 'img'       , 'img_' )
              	   when split_part(event_traffic_content_raw,':',5) like '%p-'          	then replace( split_part(event_traffic_content_raw,':',5) , 'p-'        , 'p-%'  )
                   else split_part(event_traffic_content_raw,':',5)
              end

            ) as event_traffic_content

from iceberg.ons_analytics_raw.ga_events
where event_date = date'2025-05-22'