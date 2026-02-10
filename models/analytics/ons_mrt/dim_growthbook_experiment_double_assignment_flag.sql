{{
    config(
      materialized='table',
      unique_key=['start_date','user_id','experiment_id'],
      properties={"partitioning": "ARRAY['start_date', 'experiment_id']"},
      tags=["starburst","level9"],
    )
}}



-- extract experiment assignments per user
with assignments as (
select user_id
  	, experiment_id
  	, variation_id
     , min(date(start_timestamp_utc)) as start_date
from {{ ref('dim_growthbook_experiment_assignment') }}
--where experiment_id like '%ue%'
group by 1,2,3
)



-- identify duplicates (if applicable)
, dup_variation as (
select user_id
     , experiment_id
     , count(distinct variation_id) as no_of_variations
from assignments
group by 1,2
)

-- flag users with duplicate assignments per experiment

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , start_date
     , a.user_id
     , a.experiment_id
     , a.variation_id
     , b.no_of_variations > 1 as double_assignment
from assignments a
left join
     dup_variation b
on a.user_id = b.user_id
and a.experiment_id = b.experiment_id
