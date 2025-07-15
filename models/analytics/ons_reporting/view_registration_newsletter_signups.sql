{{
    config(
      materialized='table',
      tags=["starburst","level0","many"],
    )
}}

WITH
    --
    -- get all newsletter change data, get the next entry for the user and set that to the valid to
    -- only care about the daily subscriptions
    newsletterchanges AS
    (
            select
            webshop_customer_id as hybris_id
            , cast(_timestamp as date) as valid_from
            , lead(cast(_timestamp as date)) OVER (PARTITION BY webshop_customer_id ORDER BY _timestamp) AS valid_to
            , newsletter_subscription
            , case when newsletter_subscription = 'DAILY' then true else false end as is_daily_subscribed
            from {{ source('dat_kafka_stg', 'stg_webshop_newslettersubscriptionchanges_v2') }}
    )
    -- if there is no lead entry, set the valid to date to something far away;
    -- only keep rows when the user was daily subscribed
    ,newsletterchanges_filtered as (
        select *
        , coalesce(valid_to, cast('2999-01-01' as date)) as valid_to_adjusted
        from newsletterchanges
        where is_daily_subscribed and valid_from >= cast('2022-01-01' as date)
    )

    ,user_base as (
        SELECT c.hyb_customer_id
        , cast(c.customer_created_webshop as date) as customer_created_webshop_date
        , c.customer_country_code
        , c.customer_subchannel_mapped
        , date_add('day', 7, cast(c.customer_created_webshop as date)) as customer_date_day7
        , date_add('day', 30, cast(c.customer_created_webshop as date)) as customer_date_day30
        , date_add('day', 90, cast(c.customer_created_webshop as date)) as customer_date_day90
        FROM {{ source('dat_core', 'dim_customer') }} c
        where c.customer_created_webshop >= cast('2022-01-01' as date)
    )

    ,merged as (
        select a.hyb_customer_id
        , a.customer_created_webshop_date
        , a.customer_country_code
        , a.customer_subchannel_mapped
        , count(distinct n0.hybris_id) as newsletter_day0
        , count(distinct n7.hybris_id) as newsletter_day7
        , count(distinct n30.hybris_id) as newsletter_day30
        , count(distinct n90.hybris_id) as newsletter_day90

        from user_base a
        left join newsletterchanges_filtered n0 on a.hyb_customer_id = n0.hybris_id and  customer_created_webshop_date between n0.valid_from and n0.valid_to_adjusted
        left join newsletterchanges_filtered n7 on a.hyb_customer_id = n7.hybris_id and  customer_date_day7 between n7.valid_from and n7.valid_to_adjusted
        left join newsletterchanges_filtered n30 on a.hyb_customer_id = n30.hybris_id and  customer_date_day30 between n30.valid_from and n30.valid_to_adjusted
        left join newsletterchanges_filtered n90 on a.hyb_customer_id = n90.hybris_id and  customer_date_day90 between n90.valid_from and n90.valid_to_adjusted
        group by a.hyb_customer_id, a.customer_created_webshop_date, a.customer_country_code, a.customer_subchannel_mapped
    )
, final_metrics as (

    SELECT
    lower(customer_country_code) as customer_country_code
    , lower(customer_subchannel_mapped) as customer_subchannel_mapped
    , customer_created_webshop_date
    , cast(count(distinct hyb_customer_id) as int) AS users
    , cast(sum(newsletter_day0) as int) AS newsletter_day0
    , cast(sum(newsletter_day7) as int) AS newsletter_day7
    , cast(sum(newsletter_day30) as int) AS newsletter_day30
    , cast(sum(newsletter_day90) as int) AS newsletter_day90
    FROM merged
    GROUP BY 1,2,3
  )
    select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
    , *
    , cast(date_diff('day', customer_created_webshop_date, current_date) as int) as webshop_created_days_since_today
    from final_metrics