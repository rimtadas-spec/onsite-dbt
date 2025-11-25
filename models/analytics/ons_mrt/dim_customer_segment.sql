{{
    config(
      materialized='table',
      unique_key=['hyb_customer_id','customer_segment','dbt_valid_from'],
      tags=["starburst","level0"],
    )
}}

with final as (
select hyb_customer_id, segment_24_01 as customer_segment, date_24_01 as dbt_valid_from, date_24_02 as dbt_valid_to
from {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} --"iceberg"."dat_data_science_mrt"."fct_customer_segmentation_2024"
where segment_24_01 is not null
union all
select hyb_customer_id, segment_24_02 as customer_segment, date_24_02 as dbt_valid_from, date_24_03 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_02 is not null
union all
select hyb_customer_id, segment_24_03 as customer_segment, date_24_03 as dbt_valid_from, date_24_04 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_03 is not null
union all
select hyb_customer_id, segment_24_04 as customer_segment, date_24_04 as dbt_valid_from, date_24_05 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_04 is not null
union all
select hyb_customer_id, segment_24_05 as customer_segment, date_24_05 as dbt_valid_from, date_24_06 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_05 is not null
union all
select hyb_customer_id, segment_24_06 as customer_segment, date_24_06 as dbt_valid_from, date_24_07 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_06 is not null
union all
select hyb_customer_id, segment_24_07 as customer_segment, date_24_07 as dbt_valid_from, date_24_08 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_07 is not null
union all
select hyb_customer_id, segment_24_08 as customer_segment, date_24_08 as dbt_valid_from, date_24_09 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_08 is not null
union all
select hyb_customer_id, segment_24_09 as customer_segment, date_24_09 as dbt_valid_from, date_24_08 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_09 is not null
union all
select hyb_customer_id, segment_24_10 as customer_segment, date_24_10 as dbt_valid_from, date_24_11 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_10 is not null
union all
select hyb_customer_id, segment_24_11 as customer_segment, date_24_11 as dbt_valid_from, date_24_12 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }} 
where segment_24_11 is not null
union all
select a.hyb_customer_id, segment_24_12 as customer_segment, date_24_12 as dbt_valid_from, date_25_01 as dbt_valid_to
from  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2024') }}  a
left join  {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2025') }}  b
on a.hyb_customer_id = b.hyb_customer_id
where a.segment_24_12 is not null
union all
select hyb_customer_id, segment_25_01 as customer_segment, date_25_01 as dbt_valid_from, date_25_02 as dbt_valid_to
from {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2025') }}
where segment_25_01 is not null
union all
select hyb_customer_id, segment_25_02 as customer_segment, date_25_02 as dbt_valid_from, date_25_03 as dbt_valid_to
from {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2025') }}
where segment_25_02 is not null
union all
select hyb_customer_id, segment_25_03 as customer_segment, date_25_03 as dbt_valid_from, date_25_04 as dbt_valid_to
from {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2025') }}
where segment_25_03 is not null
union all
select hyb_customer_id, segment_25_04 as customer_segment, date_25_04 as dbt_valid_from, date_25_05 as dbt_valid_to
from {{ source('dat_data_science_mrt', 'fct_customer_segmentation_2025') }}
where segment_25_04 is not null
union all
select hyb_customer_id, case when customer_segment in ('SUPER_F', 'Super F') then 'Super F' else customer_segment end, date(dbt_valid_from) as dbt_valid_from, coalesce(date(dbt_valid_to),date'9999-12-31')
from {{ source('dat_demand_mrt', 'fct_customer_segmentation_snapshot') }} --iceberg.dat_demand_mrt.fct_customer_segmentation_snapshot
group by 1,2,3,4
) --- select * from final where hyb_customer_id  in ('90572250-818432', '236268688-710678', '236821876-005570', '227784513-207013')
,ranked_segments AS (
    SELECT 
        hyb_customer_id,
        customer_segment,
        dbt_valid_from,
        dbt_valid_to,
        ROW_NUMBER() OVER (PARTITION BY hyb_customer_id ORDER BY dbt_valid_from) AS rn1,
        ROW_NUMBER() OVER (PARTITION BY hyb_customer_id, customer_segment ORDER BY dbt_valid_from) AS rn2
    FROM 
        final
)
,grouped_segments AS (
    SELECT 
        hyb_customer_id,
        customer_segment,
        MIN(dbt_valid_from) AS dbt_valid_from,
        MAX(dbt_valid_to) AS dbt_valid_to
    FROM
        ranked_segments
    GROUP BY 
        hyb_customer_id,
        customer_segment,
        (rn1 - rn2)  -- This acts as a group indicator for continuous segments
)

 select 
 cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
 , a.hyb_customer_id
 , ga_customer_id
 , customer_segment
 , dbt_valid_from
 , dbt_valid_to
  from grouped_segments a
 left join {{ source('dat_core', 'dim_customer') }} b --iceberg.dat_core.dim_customer b
 on a.hyb_customer_id = b.hyb_customer_id
 --where a.hyb_customer_id  in ('90572250-818432', '236268688-710678', '236821876-005570', '227784513-207013')
 order by hyb_customer_id, dbt_valid_from