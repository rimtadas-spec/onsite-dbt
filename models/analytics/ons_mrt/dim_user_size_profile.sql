{{
    config(
      materialized='table',
      unique_key=['message_date', 'user_id'],
      properties={"partitioning": "ARRAY['message_date']"},
      tags=["starburst","level0","once","many"],
    )
}}

select distinct
	   date(a.message_time) as message_date
	 , b.ga_customer_id as user_id
	 , max(cast(json_format(cast(a.women_shoe_size as json)) as varchar) != '[]') as women_shoe_size
	 , max(cast(json_format(cast(a.women_overall as json)) as varchar) != '[]') as women_overall
	 , max(cast(json_format(cast(a.women_width as json)) as varchar) != '[]') as women_width
	 , max(cast(json_format(cast(a.women_length as json)) as varchar) != '[]') as women_length
	 , max(cast(json_format(cast(a.men_shoe_size as json)) as varchar) != '[]') as men_shoe_size
	 , max(cast(json_format(cast(a.men_overall as json)) as varchar) != '[]') as men_overall
	 , max(cast(json_format(cast(a.men_width as json)) as varchar) != '[]') as men_width
	 , max(cast(json_format(cast(a.men_length as json)) as varchar) != '[]') as men_length
from {{ source('dat_kafka_stg', 'stg_webshop_recommendation_customersizeprofileretrieved') }} a
left join 
     {{ source('dat_core', 'dim_customer') }} b 
on a.account_id = b.hyb_customer_id
group by 1,2