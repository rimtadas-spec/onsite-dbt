{{
    config(
	  schema='ons_analytics_sandbox',
      materialized='table',
      unique_key='ord',
      tags=["test"],
	  on_schema_change='append_new_columns'
    )
}}



with test as (
-- reported
select 1 as ord, 'c-nav:s-fir:e-link_1:g-g-f:p-0' as event_traffic_content
union all
select 2 as ord, 'c-vir:s-fir:e-headline:g-f:p-21' as event_traffic_content
union all
select 3 as ord, 'c-rec:s-fir:e-img4:g-f:p-8' as event_traffic_content
union all
select 4 as ord, 'c-rec:s-fir:e-img5:g-f:p-8' as event_traffic_content
union all
select 5 as ord, 'c-rec:s-fir:e-img6:g-f:p-8' as event_traffic_content
union all
select 6 as ord, ':s-fir:e-icon:g-f:p-' as event_traffic_content
union all
-- additional test cases
select 7 as ord, 'c-nav:s-fir:e-link_1:g-f:p-0' as event_traffic_content -- same -- shouldn't change
union all
select 8 as ord, 'c-rec:s-fir:e-img5:g-g-f:p-8' as event_traffic_content -- two typos together - both should be
)




select ord
     , event_traffic_content as event_traffic_content_raw
     --
	 , split_part(event_traffic_content,':',1) as  event_traffic_content_1
	 , split_part(event_traffic_content,':',2) as  event_traffic_content_2
	 , split_part(event_traffic_content,':',3) as  event_traffic_content_3
	 , split_part(event_traffic_content,':',4) as  event_traffic_content_4
	 , split_part(event_traffic_content,':',5) as  event_traffic_content_5
     --
     , {{ transform_traffic_content( "split_part(event_traffic_content,':',1)" ) }} as  event_traffic_content_1_fixed
     , {{ transform_traffic_content( "split_part(event_traffic_content,':',2)" ) }} as  event_traffic_content_2_fixed
     , {{ transform_traffic_content( "split_part(event_traffic_content,':',3)" ) }} as  event_traffic_content_3_fixed
     , {{ transform_traffic_content( "split_part(event_traffic_content,':',4)" ) }} as  event_traffic_content_4_fixed
     , {{ transform_traffic_content( "split_part(event_traffic_content,':',5)" ) }} as  event_traffic_content_5_fixed
     --
     , concat(
             {{ transform_traffic_content( "split_part(event_traffic_content,':',1)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(event_traffic_content,':',2)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(event_traffic_content,':',3)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(event_traffic_content,':',4)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(event_traffic_content,':',5)" ) }}
            ) as event_traffic_content_fixed
from test
