{{
    config(
      unique_key='activation_date',
      properties={"partitioning": "ARRAY['activation_date']"},
      tags=["starburst","level2"],
    )
}}



-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date   = var("end_dt_1") %}

{% set start_date_46 = "date_add('day', " ~ -46 ~ ", date(" ~ start_date ~ ") )" %}



-- extract all registrations - both sso and email
with registration_successfull as (
select distinct
	  event_date as activation_date
	, user_id
	, registration_id
	, event_date as registration_date
	, session_id
	, registration_invitation_campaign
	, registration_meta_platform
from {{ ref('ga_successful_user_registration') }}
where event_date between date( {{ start_date_46 }} ) and date( {{ end_date }} )
)


-- extract all activations from tracking
-- usually we user sign_up_completed to identify activations - this event doesn't work since mid July, so we've changed to set_password_form
-- as the data was quite volatile sinec end June, this script take effect since 23.06.25. All data prior this date is generated using the legacy script below.
-- once the sign_up_completed event is fixed in tracking, we can revert back to using it
, activations_tracking as (
select distinct
       event_date
     , user_id
     , registration_id
-- from {{ ref('ga_sign_up_completed') }} -- use this table for data on or before 2025-06-22
from {{ ref('ga_set_password_form') }} -- use this table for date on or after 2025-06-23
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- extract all activations from backend
-- these are used for the clean up of the sso registrations
-- there is currently a bug and users can trigger the successful_user_registration events multiple times with different registration_id values
, activations_backend as (
select date(customer_activation_timestamp) as activation_date
     , ga_customer_id
from {{ source('dat_core', 'dim_customer') }}
where date(customer_activation_timestamp) between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- filter sso registraion flow - only need last two days 
, sso_registrations as (
select activation_date
	, user_id
	, registration_id
	, registration_date
	, session_id
	, registration_invitation_campaign
	, registration_meta_platform
from registration_successfull
where user_id is not null
and registration_date >= date( {{ start_date }} ) -- for sso registration_date == activation_date
)


-- filter sso registraion flow
, sso_registrations_filtered as (
select a.*
from sso_registrations a
inner join
     activations_backend b
on a.activation_date = b.activation_date
and a.user_id = b.ga_customer_id
)


-- filter out the old(email) registration flow
, email_registrations as (
select * from registration_successfull where user_id is null and registration_id is not null
)


-- map the activations to the email registrations
, mapping_registration_to_activation as (
select a.event_date as activation_date
     , a.user_id
     , a.registration_id
     , b.registration_date
     , b.session_id
     , b.registration_invitation_campaign
     , b.registration_meta_platform
from activations_tracking a
inner join 
     email_registrations b
on a.registration_id = b.registration_id
and b.registration_date between a.event_date - interval '46' day and a.event_date
)


-- collate sso and email registration flows
, activations_base as (
select *, 'sso' as registration_flow from sso_registrations_filtered
union all
select *, 'email' as registration_flow from mapping_registration_to_activation
)


-- add operation system dimension to the activation data
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.activation_date
     , a.user_id
     , a.registration_date
     , a.registration_invitation_campaign
     , a.registration_meta_platform
     , a.registration_flow
     , b.operating_system as registration_operating_system
from activations_base a
left join
     {{ ref('dim_ga_sessions') }} b
on a.registration_date = b.event_date
and a.session_id = b.session_id   
and b.event_date between date( {{ start_date_46 }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8





---------------------------------------
---------------------------------------

-- THIS IS THE LEGACY SCTIPT
/*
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
*/