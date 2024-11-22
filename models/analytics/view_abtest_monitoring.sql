{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      cluster_by=["abtestgroup"],
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","level1"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}



-- extract first exposure date per user per test id
with first_exposure_date as (
select distinct
       user_id
     , abtest_id
     , min(event_date) as first_exposure
from bigquery.ga4_reporting.ga4_abtest_monitoring
where abtest_treatment is not null
group by 1,2
)


-- extract the ab test data and append first exposure date
, abtest_data as (
select a.session_id_adj
     , a.event_date
     , cast(a.start_timestamp at time zone 'UTC' as timestamp(6)) as start_timestamp
     , cast(a.last_timestamp at time zone 'UTC' as timestamp(6)) as last_timestamp
     , a.user_id
     , a.abtestgroup
     , a.abtest_id
     , a.abtest_treatment
     , a.application_country
     , a.application_environment
     , a.application_version
     , a.application_version_num
     , a.device_category
     , b.first_exposure
     , a.user_club
     , a.days_since_registration
     , a.qty_home
     , a.qty_home_to_campaign_pl
     , a.cnt_campaignclick
     , a.qty_homefeedclick
     , a.cnt_addtocart
     , a.cnt_addtowishlist
     , a.cnt_productclick
     , a.qty_view_cart
     , a.qty_view_shipping
     , a.qty_view_billing
     , a.qty_view_payment
     , a.qty_view_summary
     , a.qty_click_purchase
     , a.qty_purchase
     , a.qty_checkout_express
     , a.qty_recommendation_visit
     , a.qty_invitation_sent
     , a.qty_impression_plp
     , a.qty_click_plp
     , a.qty_a2c_plp
     , a.qty_a2w_plp
     , a.qty_transaction_plp
     , a.qty_impression_plp_campaign
     , a.qty_click_plp_campaign
     , a.qty_a2c_plp_campaign
     , a.qty_a2w_plp_campaign
     , a.qty_transaction_plp_campaign
     , a.qty_impression_plp_category
     , a.qty_click_plp_category
     , a.qty_a2c_plp_category
     , a.qty_a2w_plp_category
     , a.qty_transaction_plp_category
     , a.qty_impression_plp_designer
     , a.qty_click_plp_designer
     , a.qty_a2c_plp_designer
     , a.qty_a2w_plp_designer
     , a.qty_transaction_plp_designer
     , a.qty_impression_plp_search
     , a.qty_click_plp_search
     , a.qty_a2c_plp_search
     , a.qty_a2w_plp_search
     , a.qty_transaction_plp_search
     , a.qty_impression_ymal_pdp
     , a.qty_click_ymal_pdp
     , a.qty_a2c_ymal_pdp
     , a.qty_a2w_ymal_pdp
     , a.qty_transaction_ymal_pdp
     , a.qty_impression_match_pdp
     , a.qty_click_match_pdp
     , a.qty_a2c_match_pdp
     , a.qty_a2w_match_pdp
     , a.qty_transaction_match_pdp
     , a.qty_open_sizeselector
     , a.qty_select_sizeselector
from {{ source('ga4_reporting', 'ga4_abtest_monitoring') }} a
left join first_exposure_date b on a.user_id = b.user_id and a.abtest_id = b.abtest_id
where abtest_treatment is not null 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	and event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% endif %}
)



-- -- ######### FIX UE48 DATA #########

-- -- fix data for ue48 test 3 (test 1 and test 2 dont need adjustment)
-- , ue48_data as (
-- select * 
-- from (
--       select session_id_adj
--            , event_date
--            , cast(start_timestamp at time zone 'UTC' as timestamp(6)) as start_timestamp
--            , cast(last_timestamp at time zone 'UTC' as timestamp(6)) as last_timestamp
--            , user_id
--            , abtestgroup
--         --    , abtest_id
--            -- reassign the users who have been assigned to a group while neither of the three tests was active
--            , coalesce(
--                       (case when first_exposure between date'2024-07-15' and date'2024-08-01' or 
--                                  first_exposure between date'2024-08-05' and date'2024-10-13' or
--                                  first_exposure > date'2024-10-21'
--                             then 'uexx'                              
--                        end),
--                       abtest_id
--                      ) as abtest_id
--            , abtest_treatment
--            , application_country
--            , application_environment
--            , application_version
--            , application_version_num
--            , device_category
--            , first_exposure
--            , user_club
--            , days_since_registration
--            , qty_home
--            , qty_home_to_campaign_pl
--            , cnt_campaignclick
--            , qty_homefeedclick
--            , cnt_addtocart
--            , cnt_addtowishlist
--            , cnt_productclick
--            , qty_view_cart
--            , qty_view_shipping
--            , qty_view_billing
--            , qty_view_payment
--            , qty_view_summary
--            , qty_click_purchase
--            , qty_purchase
--            , qty_checkout_express
--            , qty_recommendation_visit
--            , qty_invitation_sent
--            , qty_impression_plp
--            , qty_click_plp
--            , qty_a2c_plp
--            , qty_a2w_plp
--            , qty_transaction_plp
--            , qty_impression_plp_campaign
--            , qty_click_plp_campaign
--            , qty_a2c_plp_campaign
--            , qty_a2w_plp_campaign
--            , qty_transaction_plp_campaign
--            , qty_impression_plp_category
--            , qty_click_plp_category
--            , qty_a2c_plp_category
--            , qty_a2w_plp_category
--            , qty_transaction_plp_category
--            , qty_impression_plp_designer
--            , qty_click_plp_designer
--            , qty_a2c_plp_designer
--            , qty_a2w_plp_designer
--            , qty_transaction_plp_designer
--            , qty_impression_plp_search
--            , qty_click_plp_search
--            , qty_a2c_plp_search
--            , qty_a2w_plp_search
--            , qty_transaction_plp_search
--            , qty_impression_ymal_pdp
--            , qty_click_ymal_pdp
--            , qty_a2c_ymal_pdp
--            , qty_a2w_ymal_pdp
--            , qty_transaction_ymal_pdp
--            , qty_impression_match_pdp
--            , qty_click_match_pdp
--            , qty_a2c_match_pdp
--            , qty_a2w_match_pdp
--            , qty_transaction_match_pdp
--            , qty_open_sizeselector
--            , qty_select_sizeselector
--       from abtest_data
--       where abtest_id = 'ue48' -- only ue48 data
--       and application_environment = 'app_ios'
--       and device_category = 'mobile'
--      ) 
--      where abtest_id = 'ue48' -- re-filter data after the reassign
-- )


-- -- calculate the user count per group for test 3
-- , ue48_test3_user_count as (
-- select distinct
--        abtest_id
--      , count(distinct case when abtest_treatment = '0' then user_id end) as users_0
--      , count(distinct case when abtest_treatment = '1' then user_id end) as users_1
-- from ue48_data
-- where event_date between date'2024-10-14' and date'2024-10-20' -- test 3
-- group by 1
-- )


-- -- calculate what percentage the control is from the treatment and randomly reduce the size of the treatment group by that percentage
-- , ue48_test3_target_users as (
-- select *
-- from (
--       select distinct
--              a.user_id
--            , a.abtestgroup
--            -- , b.users_0
--            -- , b.users_1
--             -- calculate the share the control group is from the treatment group
--         --    , cast(b.users_0 as double) / cast(b.users_1 as double) * 100 as share
--            -- calculate the randomisation parameter ceeded in the user_id and therefore repeatable
--         --    , case when a.abtestgroup = 'ue48_0' then mod(abs(from_big_endian_64(xxhash64(cast(user_id as varbinary)))), 100) end as rand_param
--         --
--             -- flag random rows to drop from treatment group to equalize the distribution
--            , case when a.abtestgroup = 'ue48_1' and 
--                        mod(abs(from_big_endian_64(xxhash64(cast(user_id as varbinary)))), 100) > (cast(b.users_0 as double) / cast(b.users_1 as double) * 100) 
--                   then 1 else 0 end as to_drop
--       from ue48_data a
--       left join ue48_test3_user_count b on a.abtest_id = b.abtest_id
--       where a.event_date between date'2024-10-14' and date'2024-10-20' -- test 3
--      )
-- where to_drop = 0 
-- )


-- -- cleaned test data
-- , abtest_data_clean as (
-- select * from abtest_data where abtest_id != 'ue48' -- all other tests
-- union all
-- select * from ue48_data where event_date between date'2024-07-12' and date'2024-07-14' or event_date between date'2024-08-02' and date'2024-08-04' -- tests 1 and 2
-- union all
-- (select a.*
--  from ue48_data a
--  inner join ue48_test3_target_users b on a.user_id = b.user_id
--  where a.event_date between date'2024-10-14' and date'2024-10-20' -- test 3
-- )
-- )

-- ######### END OF FIX UE48 DATA #########



-- extract inviter data with the date of creation
, inviter_data as (
select distinct
       a.inviter_hyb_customer_id
     , b.ga_customer_id as inviter_ga_customer_id
     , date(a.customer_created_webshop) as invitee_created
from {{ source('dat_core', 'dim_customer') }} a
left join
     {{ source('dat_core', 'dim_customer') }} b 
on a.inviter_hyb_customer_id = b.hyb_customer_id
)


-- get the transactions from ga
, transactions_ga as (
select distinct 
       transaction_id 
from {{ ref('ga_transactions') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-01-01') and {{var("end_dt_1")}} -- in case it's not increamental it will only take data from 01.01.2024
{% endif %}
)


-- get the transactions from iceberg
, transaction_data as (
select b.ga_customer_id
     , a.order_code
     , cast ( at_timezone ( with_timezone (a.order_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6))  as order_timestamp
     , a.order_date
     , amt_pc_2
     , amt_nmv
     , amt_gmv
     , amt_nmv_before_return
     , pr.AMT_PC_2_PREDICTION as amt_pc_2_anticipated
     , pr.AMT_NMV_PREDICTION as amt_nmv_anticipated
     , qty_items_sold
     , qty_items_ordered
     , qty_items_returned
from {{ source('dat_core', 'fct_order') }} a
left join 
     {{ source('dat_core', 'dim_customer') }} b 
on a.customer_id = b.customer_id
--
left join {{ source('dat_core', 'fct_order_return_prediction') }} pr
on a.order_code = pr.order_code
--
inner join transactions_ga ga on a.order_code = ga.transaction_id -- filter out orders that have not been tracked
--
where a.is_webshop
and not a.is_cancelled
and not a.is_return_only
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	and a.order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    and a.order_date between date('2024-01-01') and {{var("end_dt_1")}} -- in case it's not increamental it will only take data from 01.01.2024
{% endif %}
)


-- append all iceberg data to the ab test data
, abtest_data_rich as (
select distinct
       a.session_id_adj
     , a.event_date
     , a.start_timestamp
     , a.last_timestamp
     , a.user_id
     , count(distinct inv.inviter_ga_customer_id) as inviter
     , count(distinct tr.order_code) as cnt_orders
     , sum(tr.amt_nmv_before_return) as amt_nmv_before_return
     , sum(tr.amt_pc_2_anticipated) as amt_pc_2_anticipated
     , sum(tr.amt_nmv_anticipated) as amt_nmv_anticipated
     , sum(tr.amt_pc_2) as amt_pc_2
     , sum(tr.amt_nmv) as amt_nmv
     , sum(tr.amt_gmv) as amt_gmv
     , sum(tr.qty_items_sold) as qty_items_sold
     , sum(tr.qty_items_ordered) as qty_items_ordered
     , sum(tr.qty_items_returned) as qty_items_returned
from abtest_data a
left join inviter_data inv on a.user_id = inv.inviter_ga_customer_id and a.event_date <= inv.invitee_created
left join transaction_data tr on a.user_id = tr.ga_customer_id and tr.order_timestamp between a.start_timestamp and a.last_timestamp
group by 1,2,3,4,5
)


, new_customer as (
select ga_customer_id
     , cast(min(date(cohort_timestamp))as timestamp(6)) as cohort_timestamp
from {{ source('dat_core', 'fct_customer_first_cohort') }}
where cohort_timestamp is not null
and ga_customer_id is not null
and is_webshop
group by 1
)


, new_account as (
select ga_customer_id
     , customer_activation_timestamp as customer_activation_timestamp
     , is_activated_account
     , case when customer_subchannel_mapped = 'viral' then 'viral'
            when customer_subchannel_mapped in ('influencer', 'podcast')  then 'influencer'
            when customer_subchannel_mapped in ('facebook', 'instagram', 'snapchat', 'tiktok', 'pinterest') then 'paid_social'
            when customer_subchannel_mapped in ('affiliate', 'newsletter', 'print', 'parcelinserts') then 'partnership'
            else 'other'
       end as customer_marketing_channel
from {{ source('dat_core', 'dim_customer') }}
where customer_activation_timestamp is not null
and ga_customer_id is not null
group by 1,2,3,4
)


select a.session_id_adj
     , a.event_date
     , a.start_timestamp
     , a.last_timestamp
     , a.user_id
     , a.abtestgroup
     , a.abtest_id
     , a.abtest_treatment
     , a.application_country
     , a.application_environment
     , a.application_version
     , cast(a.application_version_num as bigint) as application_version_num
     , a.device_category
     , a.first_exposure
     , a.user_club
     , cast(a.days_since_registration as bigint) as days_since_registration 
     , cast(a.qty_home as double) as qty_home
     , cast(a.qty_home_to_campaign_pl as double) as qty_home_to_campaign_pl
     , cast(a.cnt_campaignclick as double) as cnt_campaignclick
     , cast(a.qty_homefeedclick as double) as qty_homefeedclick
     , cast(a.cnt_addtocart as double) as cnt_addtocart
     , cast(a.cnt_addtowishlist as double) as cnt_addtowishlist
     , cast(a.cnt_productclick as double) as cnt_productclick
     , cast(a.qty_view_cart as double) as qty_view_cart
     , cast(a.qty_view_shipping as double) as qty_view_shipping
     , cast(a.qty_view_billing as double) as qty_view_billing
     , cast(a.qty_view_payment as double) as qty_view_payment
     , cast(a.qty_view_summary as double) as qty_view_summary
     , cast(a.qty_click_purchase as double) as qty_click_purchase
     , cast(a.qty_purchase as double) as qty_purchase
     , cast(a.qty_checkout_express as double) as qty_checkout_express
     , cast(a.qty_recommendation_visit as double) as qty_recommendation_visit
     , cast(a.qty_invitation_sent as double) as qty_invitation_sent
     , cast(a.qty_impression_plp as double) as qty_impression_plp
     , cast(a.qty_click_plp as double) as qty_click_plp
     , cast(a.qty_a2c_plp as double) as qty_a2c_plp
     , cast(a.qty_a2w_plp as double) as qty_a2w_plp
     , cast(a.qty_transaction_plp as double) as qty_transaction_plp
     , cast(a.qty_impression_plp_campaign as double) as qty_impression_plp_campaign
     , cast(a.qty_click_plp_campaign as double) as qty_click_plp_campaign
     , cast(a.qty_a2c_plp_campaign as double) as qty_a2c_plp_campaign
     , cast(a.qty_a2w_plp_campaign as double) as qty_a2w_plp_campaign
     , cast(a.qty_transaction_plp_campaign as double) as qty_transaction_plp_campaign
     , cast(a.qty_impression_plp_category as double) as qty_impression_plp_category
     , cast(a.qty_click_plp_category as double) as qty_click_plp_category
     , cast(a.qty_a2c_plp_category as double) as qty_a2c_plp_category
     , cast(a.qty_a2w_plp_category as double) as qty_a2w_plp_category
     , cast(a.qty_transaction_plp_category as double) as qty_transaction_plp_category
     , cast(a.qty_impression_plp_designer as double) as qty_impression_plp_designer
     , cast(a.qty_click_plp_designer as double) as qty_click_plp_designer
     , cast(a.qty_a2c_plp_designer as double) as qty_a2c_plp_designer
     , cast(a.qty_a2w_plp_designer as double) as qty_a2w_plp_designer
     , cast(a.qty_transaction_plp_designer as double) as qty_transaction_plp_designer
     , cast(a.qty_impression_plp_search as double) as qty_impression_plp_search
     , cast(a.qty_click_plp_search as double) as qty_click_plp_search
     , cast(a.qty_a2c_plp_search as double) as qty_a2c_plp_search
     , cast(a.qty_a2w_plp_search as double) as qty_a2w_plp_search
     , cast(a.qty_transaction_plp_search as double) as qty_transaction_plp_search
     , cast(a.qty_impression_ymal_pdp as double) as qty_impression_ymal_pdp
     , cast(a.qty_click_ymal_pdp as double) as qty_click_ymal_pdp
     , cast(a.qty_a2c_ymal_pdp as double) as qty_a2c_ymal_pdp
     , cast(a.qty_a2w_ymal_pdp as double) as qty_a2w_ymal_pdp
     , cast(a.qty_transaction_ymal_pdp as double) as qty_transaction_ymal_pdp
     , cast(a.qty_impression_match_pdp as double) as qty_impression_match_pdp
     , cast(a.qty_click_match_pdp as double) as qty_click_match_pdp
     , cast(a.qty_a2c_match_pdp as double) as qty_a2c_match_pdp
     , cast(a.qty_a2w_match_pdp as double) as qty_a2w_match_pdp
     , cast(a.qty_transaction_match_pdp as double) as qty_transaction_match_pdp
     , cast(a.qty_open_sizeselector as double) as qty_open_sizeselector
     , cast(a.qty_select_sizeselector as double) as qty_select_sizeselector
     , cast(b.inviter as double) as inviter
     , cast(b.cnt_orders as double) as cnt_orders
     , cast(b.amt_nmv_before_return as double) as amt_nmv_before_return
     , cast(b.amt_pc_2_anticipated as double) as amt_pc_2_anticipated
     , cast(b.amt_nmv_anticipated as double) as amt_nmv_anticipated
     , cast(b.amt_pc_2 as double) as amt_pc_2
     , cast(b.amt_nmv as double) as amt_nmv
     , cast(b.amt_gmv as double) as amt_gmv
     , cast(b.qty_items_sold as double) as qty_items_sold
     , cast(b.qty_items_ordered as double) as qty_items_ordered
     , cast(b.qty_items_returned as double) as qty_items_returned
     , c.cohort_timestamp
     , date_trunc('minute', d.customer_activation_timestamp) between date_trunc('minute',a.start_timestamp) and date_trunc('minute',a.last_timestamp) as activation_session
     , d.is_activated_account
     , date(d.customer_activation_timestamp) as customer_activation_timestamp
     , d.customer_marketing_channel
     --
     , 'ga4' as ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from abtest_data a
left join abtest_data_rich b on a.event_date = b.event_date and a.session_id_adj = b.session_id_adj
left join new_customer c on a.user_id = c.ga_customer_id
left join new_account d on a.user_id = d.ga_customer_id