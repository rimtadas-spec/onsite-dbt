{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3"],
    )
}}


select distinct
	   event_date
     , product_id
     , sap_style_id_with_cv_fallback
     , product_color_code
	 , application_country
	 , application_environment
	 , device_category
	 , user_club
	 , item_list_name
	 , item_list_is_luxury
	 , relevant_for_sizeselector
	 , with_size_recommender_profile
	 , with_active_filter
	 , with_active_size_filter
	 , size_availability_rate_group
	 , cast(count(distinct session_id) as double) as unique_item_views
	 , cast(count(distinct case when count_open_sizeselector >0 then session_id end) as double) as unique_sizeselector_opens
	 , cast(count(distinct case when count_select_sizeselector >0 then session_id end) as double) as unique_sizeselector_selects
	 , cast(count(distinct case when count_addtocarts >0 then session_id end) as double) as unique_addtocarts
from {{ ref('dt_osf') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
--
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15