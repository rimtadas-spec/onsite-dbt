{{
    config(
      materialized='table',
      unique_key='activation_date',
      properties={"partitioning": "ARRAY['activation_date']"},
      tags=["starburst","level3"],
    )
}}


-- The registration and activation data has some issues we need to take into account when we model it
-- Some Examples:
-- users with multiple activation dates for the same registration date -- user_id = '79c1105d781af94a3e21c10b3ef7b535eef0c38b4eeba1570a2675c6b2c7c35f'
-- users with multiple registration dates
-- users with multiple registration flows for the same reg_id and in the same session_id -- session_id = '1497411619.17569298371763584693'
-- users with multiple registration flows for the same reg_id, in difference session_id but on the same date -- users_id = '69cdacb49b4d640abd1daecb3feb5a425ff8b2ca47b2c9344cbe6c4e9a69a62f'

-- the model is setum as a 'table' materialize as sometimes the registration/activation events are in consecutive days and sometimes, they are not



-- set script variables - it's a table model, so we just need the start date here
{% set start_date = "'2025-01-01'" %}

{% set start_date_46 = "date_add('day', " ~ -46 ~ ", date(" ~ start_date ~ ") )" %}



-- 1. EXTRACT TRACKING AND BACKEND ACTIVATIONS 
-- extract all activations from tracking
with activations_tracking as (
select event_date
     , user_id
     , registration_id
from {{ ref('dt_activation_events') }}
where event_date >= date( {{ start_date }} )
group by 1,2,3
)

-- extract all activations from backend
-- these are used for the clean up of the registrations/activations for both email and sso flows
-- there is currently a bug and users can trigger the successful_user_registration events multiple times with different registration_id values
, activations_backend as (
select date(customer_activation_timestamp) as activation_date
     , ga_customer_id
from {{ source('dat_core', 'dim_customer') }}
where date(customer_activation_timestamp) >= date( {{ start_date }} )
)


-- 2. EXTRACT REGISTRATIONS
-- normalise the data, so that we only get a single value for the important dimensions per event_date, session_id, registration_id
-- when there are dimplicate dimension we take the first one hronoligacally
, registrations as (
select distinct
	   event_date as activation_date
	 , event_date as registration_date
	 , session_id
	 , first_value(event_timestamp_utc) over w1 as event_timestamp_utc
	 , registration_id
	 , first_value(user_id) over w1 as user_id
	 , first_value(registration_invitation_campaign) over w1 as registration_invitation_campaign
	 , first_value(registration_meta_platform) over w1 as registration_meta_platform
from {{ ref('dt_registration_events') }}
where event_date >= date( {{ start_date_46 }} )
window w1 as (partition by event_date, session_id, registration_id order by event_timestamp_utc)
)


-- 3. PREPARE sso REGISTRATION/ACTIVATION FLOW
-- isolate sso registration flow
, sso_registrations as (
select distinct
	   activation_date
	 , user_id
	 , first_value(registration_id) over w1 as registration_id
	 , registration_date
	 , first_value(session_id) over w1 as session_id
	 , first_value(registration_invitation_campaign) over w1 as registration_invitation_campaign
	 , first_value(registration_meta_platform) over w1 as registration_meta_platform
from registrations
where user_id is not null
window w1 as (partition by activation_date, user_id order by event_timestamp_utc)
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


-- 4. PREPARE EMAIL REGISTRATION FLOW
-- isolate the email registration flow
, email_registrations as (
select distinct
	   registration_date
	 , session_id
	 , first_value(registration_id) over w1 as registration_id
	 , first_value(registration_invitation_campaign) over w1 as registration_invitation_campaign
	 , first_value(registration_meta_platform) over w1 as registration_meta_platform
from registrations
where user_id is null and registration_id is not null
window w1 as (partition by registration_date, session_id order by event_timestamp_utc)
)

-- map the activations to the email registrations
, email_activations as (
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

-- filter the email registration flow
, email_activations_filtered as (
select distinct
	   a.*
from email_activations a
inner join
     activations_backend c
on a.activation_date = c.activation_date
and a.user_id = c.ga_customer_id
)


-- 5. COMBINE THE SSO AND EMAIL REGISTRATION/ACTIVATION FLOWS
, activations_base as (
select *, 'sso' as registration_flow from sso_registrations_filtered
union all
select *, 'email' as registration_flow from email_activations_filtered
)


-- 6. PREPARE FINAL TABLE STRUCTURE
-- extract session dimensions
, dim_ga_sessions as (
select event_date
	 , session_id
	 , operating_system
	 , start_timestamp_utc
from {{ ref('dim_ga_sessions') }}
where event_date >= date( {{ start_date }} )
)

-- append the session dimensions to the registration/activation date
-- perform final dedup
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , activation_date
     , user_id
     , registration_date
     , registration_invitation_campaign
     , registration_meta_platform
     , registration_flow
     , registration_operating_system
from (
      select a.*
           , b.operating_system as registration_operating_system
           , b.start_timestamp_utc
           -- calculate the first registration session start per user
           -- this allows us to deduplicate the cases when users may have successfully registered/activated via email but have also triggered sso registration
           , min(b.start_timestamp_utc) over (partition by user_id order by start_timestamp_utc) as first_reg_session_timestamp_utc
      from activations_base a
      left join
           dim_ga_sessions b
      on a.registration_date = b.event_date
      and a.session_id = b.session_id  
     )
where start_timestamp_utc = first_reg_session_timestamp_utc





---------------------------------------
---------------------------------------

-- THIS IS THE LEGACY SCTIPT V2
/*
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
from {{ ref('dt_registration_events') }}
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
from {{ ref('dt_activation_events') }}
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
*/




---------------------------------------
---------------------------------------

-- THIS IS THE LEGACY SCTIPT V1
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