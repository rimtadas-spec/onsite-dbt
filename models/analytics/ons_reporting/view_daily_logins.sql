{{
    config(
      unique_key='login_year',
      tags=["starburst","level0","many"],
    )
}}

-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
--{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}

with
logins as
(       SELECT
        hyb_customer_id
        , login_date
        , count(*) as logins
        FROM {{ source('dat_core', 'fct_customer_login') }}
        where
        year(login_date) >= year(date( {{ end_date }} ))
        group by 1 ,2
)
,logins_user as (
    select
    hyb_customer_id
    , login_date
    , extract(year from login_date) as login_year
    , extract(month from login_date) as login_month
    , extract(week from login_date) as login_week 
    , extract(quarter from login_date) as login_quarter
    , date_trunc('week', login_date) as login_weektrunc
    , date_trunc('week', lead(login_date) over (partition by hyb_customer_id order by login_date)) as next_login_weektrunc
    , logins
    from logins
)
--
,logins_user_rk as (
select a.*
, row_number() over (partition by hyb_customer_id, login_year order by login_date) as rk_year
, row_number() over (partition by hyb_customer_id, login_year, login_month order by login_date) as rk_month
, row_number() over (partition by hyb_customer_id, login_year, login_week order by login_date) as rk_week
, row_number() over (partition by hyb_customer_id, login_year, login_week order by login_date desc) as rk_week_desc
, row_number() over (partition by hyb_customer_id, login_year, login_quarter order by login_date) as rk_quarter
, date_diff('week', login_weektrunc, next_login_weektrunc) as fullweek_to_nextlogin
from logins_user a
)
--   select * from logins_user_rk
--   order by hyb_customer_id, login_date
--   limit 1000
,logins_user_rk_userinfo as
(
    select a.*
    , case
        when b.customer_subchannel_mapped ='viral' then 'viral'
        when b.customer_subchannel_mapped in ('facebook', 'instagram') then 'paid social'
        else 'other' end as customer_subchannel_mapped
    , b.customer_country_code,b.customer_germany_classification
    , extract(year from b.customer_created_webshop) as registration_year
    , date_trunc('month',cast(b.customer_created_webshop as date)) as registration_month
    , c.cohort_year
    , c.cohort_quarter
    , d.luxury_shopper_type
        from logins_user_rk a
        left join {{ source('dat_core', 'dim_customer') }} b on a.hyb_customer_id = b.hyb_customer_id
        left join {{ source('dat_core', 'fct_customer_first_cohort') }} c on a.hyb_customer_id = c.hyb_customer_id
        left join {{ source('dat_core', 'dim_customer_luxury') }} d on b.customer_id = d.customer_id
)
--select count(*) from (
,merged as (
select login_date as report_date
, login_year
, login_month
, login_week
, login_quarter
, case when cohort_year<2014 then 2014 else cohort_year end as cohort_year_enhanced
, case when registration_year<2014 then 2014 else registration_year end as registration_year_enhanced
, case when registration_year<2020 then cast('2020-01-01' as date) else registration_month end as registration_month_enhanced
, customer_subchannel_mapped
, customer_country_code
,customer_germany_classification
, luxury_shopper_type
, count(distinct hyb_customer_id) as logins_daily
, sum(case when rk_year = 1 then 1 end) as logins_ytd
, sum(case when rk_month = 1 then 1 end) as logins_mtd
, sum(case when rk_week = 1 then 1 end) as logins_wtd
, sum(case when rk_quarter = 1 then 1 end) as logins_qtd
, sum(case when rk_week_desc = 1 and fullweek_to_nextlogin=1 then 1 end) as logins_wtd_returning
--count(distinct case when rk_year = 1 then hyb_customer_id end) as logins_ytd,
--count(distinct case when rk_month = 1 then hyb_customer_id end) as logins_mtd,
--count(distinct case when rk_week = 1 then hyb_customer_id end) as logins_wtd,
--count(distinct case when rk_quarter = 1 then hyb_customer_id end) as logins_qtd
from logins_user_rk_userinfo
group by 1,2,3,4,5,6,7,8,9,10,11,12
--order by 1
)
,merged_rolling as (
select *
, sum(logins_ytd) over (partition by cohort_year_enhanced, registration_year_enhanced, customer_subchannel_mapped, customer_country_code, customer_germany_classification, registration_month_enhanced, login_year, luxury_shopper_type
                order by REPORT_DATE asc) as login_ytd_cumulative
, sum(logins_mtd) over (partition by cohort_year_enhanced, registration_year_enhanced, customer_subchannel_mapped, customer_country_code, customer_germany_classification, registration_month_enhanced, login_year , login_month, luxury_shopper_type
                order by REPORT_DATE asc) as login_mtd_cumulative
, sum(logins_wtd) over (partition by cohort_year_enhanced, registration_year_enhanced, customer_subchannel_mapped, customer_country_code, customer_germany_classification, registration_month_enhanced, login_year , login_week, luxury_shopper_type
                order by REPORT_DATE asc) as login_wtd_cumulative
, sum(logins_qtd) over (partition by cohort_year_enhanced, registration_year_enhanced, customer_subchannel_mapped, customer_country_code, customer_germany_classification, registration_month_enhanced, login_year, login_quarter, luxury_shopper_type
                order by REPORT_DATE asc) as login_qtd_cumulative
from merged
)
select
(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
 , report_date
 , login_year
 , login_month
 , login_week
 , login_quarter
 , cohort_year_enhanced
 , registration_year_enhanced
 , registration_month_enhanced
 , customer_subchannel_mapped
 , customer_country_code
 , customer_germany_classification
 , logins_daily
 , logins_ytd
 , logins_mtd
 , logins_wtd
 , logins_qtd
 , logins_wtd_returning
 , login_ytd_cumulative
 , login_mtd_cumulative
 , login_wtd_cumulative
 , login_qtd_cumulative
 , luxury_shopper_type
from merged_rolling