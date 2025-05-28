{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst", "level2"],
    )
}}

-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -7 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
{% set start_date_46 = "date_add('day', " ~ -46 ~ ", date(" ~ start_date ~ ") )" %}


WITH (partitioning = ARRAY['activation_date']) AS
with sign_up_completed as (
    select distinct
    event_date
    , user_id
    , registration_id
    from {{ ref('ga_events') }} a

    where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    and event_name = 'sign_up_completed'
    --and registration_id = '1ccf9521689a76abb1792bbcbc85f93aa9074bc7de312f9c879c438e339fde12'
)
--select count(*), count(distinct user_id), count(distinct registration_id) from sign_up_completed

, registration_successfull as (
    select event_date
    , session_id
    , invitation_campaign
    , registration_id
    , SPLIT_PART(REGEXP_EXTRACT(page_full, '(?i)[&?]site_source_name=([^&]+)'), '=', 2) as registration_meta_platform
    from {{ ref('ga_events') }} a

    where event_date between date( {{ start_date_46 }} ) and date( {{ end_date }} )
    and event_name = 'successful_user_registration' 
)
, mapping_registration_to_activation as (
    select a.event_date as activation_date
    , a.user_id
    , a.registration_id
    , b.event_date as registration_date
    , b.session_id
    , b.invitation_campaign as registration_invitation_campaign
    , b.registration_meta_platform
    from 
    sign_up_completed a
    inner join 
    registration_successfull b
    on a.registration_id = b.registration_id
    and b.event_date between a.event_date - INTERVAL '46' DAY and a.event_date

) --select * from mapping_registration_to_activation

, registration_dimensions as (
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
    , a.activation_date
    , a.user_id
    , a.registration_date
    , a.registration_invitation_campaign
    , a.registration_meta_platform
    , operating_system as registration_operating_system
from mapping_registration_to_activation a
left join
{{ ref('dim_ga_sessions') }} b
on a.registration_date = b.event_date
and a.session_id = b.session_id   
and b.event_date between date( {{ start_date_46 }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7
)
select * from registration_dimensions