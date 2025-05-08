{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","many"],
    )
}}



with ga_sessions_data as (
select event_date
     , session_id
     , user_id
     , case when regexp_like(application_environment, 'app_i') then 'app_ios' else application_environment end as application_environment
     , device_category
     -- normalise the app versions for ios and android - web and app_noplatform as forced to null
     , case when regexp_like(application_environment,'app_i|app_a') then application_version else null end as application_version
     , case when regexp_like(application_environment,'app_i|app_a') 
            then concat(cast(application_version_major as varchar), lpad(cast(application_version_minor as varchar),3,'0'), lpad(cast(application_version_patch as varchar),2,'0'))
            else null
       end as application_version_num
     -- normalise the os versions for ios and android - web and app_noplatform as forced to null
     , case when regexp_like(application_environment,'app_i|app_a') 
            then concat(cast(operating_system_version_major as varchar), '.', cast(operating_system_version_minor as varchar), '.', cast(operating_system_version_patch as varchar))
            else null
       end as operating_system_version
     , case when regexp_like(application_environment,'app_i|app_a') 
            then concat(cast(operating_system_version_major as varchar), lpad(cast(operating_system_version_minor as varchar),3,'0'), lpad(cast(operating_system_version_patch as varchar),2,'0'))
            else null
       end as operating_system_version_num
     --
from {{ ref('dim_ga_sessions') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-01-01') and {{var("end_dt_1")}}
{% endif %}
--
)


, fct_order as (
select distinct
       order_date
     , session_id
     , count(distinct order_code) as count_orders
     , sum(amt_nmv_before_return) as amt_nmv_before_return
     , sum(qty_items_ordered) as qty_items_ordered
     , sum(amt_pc_2_operative_anticipated) as amt_pc_2_anticipated
from {{ ref('fct_order') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    order_date between date('2024-01-01') and {{var("end_dt_1")}}
{% endif %}
--
group by 1,2
)


select distinct
       a.event_date
     , a.user_id
     , a.application_environment
     , a.device_category
     , a.application_version
     , cast(a.application_version_num as bigint) as application_version_num
     , a.operating_system_version
     , cast(a.operating_system_version_num as bigint) as operating_system_version_num
     --
     , cast(count(distinct a.session_id) as double) as count_sessions
     , cast(sum(b.count_orders) as double) as count_orders
     , cast(sum(b.amt_nmv_before_return) as double) as amt_nmv_before_return
     , cast(sum(b.qty_items_ordered) as double) as qty_items_ordered
     , cast(sum(b.amt_pc_2_anticipated) as double) as amt_pc_2_anticipated
from ga_sessions_data a
left join fct_order b on a.event_date = b.order_date and a.session_id = b.session_id
group by 1,2,3,4,5,6,7,8