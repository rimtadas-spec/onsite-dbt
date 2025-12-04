

-----
-- HERE SOME NUMBERS AND DATA CHECKS RELATED TO STORY WA-2350
-- https://jira.bestsecrettec.com/browse/WA-2350
--
-- THE OUTPUT OF THE STORY IS ADDED TO THE DBT MODEL AS AN UPDATED SCRIPT BUT THE TWO ARE INDEPENDENT OF ONE ANOTHER
--


-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}


{% set start_date = "'2025-12-01'" %}
{% set end_date   = "'2025-12-01'" %}

{% set start_date_46 = "date_add('day', " ~ -46 ~ ", date(" ~ start_date ~ ") )" %}


-- 1.
-- check sign_up_events development over time
/*
select event_date
     , event_name
     , user_id is not null as with_user_id
     , registration_id is not null as with_reg_id
     , count(*) as count_events
     , count(distinct session_id) as count_sessions
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name in ('sign_up_completed','set_password_form','successful_user_registration')
group by 1,2,3,4
order by 1,2,3,4
*/
--- no events since mid july (~15.07.)
-- now we have a new event which is called sign_up - this is defined as the start of the sso registration


-- 2.
-- check how sessions with successful registration events look
/*
with registration_successful as (
select distinct
       event_date
     , session_id
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'successful_user_registration' 
)

, tracking as (
select *
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)

select a.*
from tracking a
inner join registration_successful b on a.event_date = b.event_date and a.session_id = b.session_id
order by a.event_date, a.session_id, a.event_timestamp_utc
*/

-- the SSO successful_user_registration has a user_id
-- eg. session_id = '100018494.17646214001764677311' // event_date = '2025-12-02'

-- 3.
-- how many events don't have an id? these will be the old flow potentially
/*
select event_date
     , event_name
     , user_id is not null as with_user_id
     , count(*) as count_events
     , count(distinct session_id) as count_sessions
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'successful_user_registration'
group by 1,2,3
order by 1,2,3
*/
-- ~20% of the successful registrations don't have an user_id and need to be matched with the activation event


-- 4.
-- is there another event that has the registration_id paramenter but is a part of the activation flow
-- set_password_form - has the registration_id and is defined as - When a user enters the set password overlay during the registration process. (replacing UA event 'logs in for the first time')
-- so take this even and see if the session has a user_id at any point - if so, then the activation went through - if not then not activated


--what prportion of the set_password_events have user_id and what proportion have registraton_id
/*
select event_date
     , event_name
     , registration_id is not null as with_reg_id
     , user_id is not null as with_user_id
     , count(*) as count_events
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'set_password_form'
group by 1,2,3,4
order by 1,2,3,4
*/
-- 100% have user_id // ~40% have reg_id

-- how many sessions with registration don't have the sign_up event?
/*
select event_date
     , count_registrations > 0 as with_registraion
     , count_signups > 0 as with_signup
     , count(distinct session_id) as count_sessions
from (
select event_date
     , session_id
     , count(case when event_name = 'successful_user_registration' then event_timestamp_utc end) as count_registrations
     , count(case when event_name = 'sign_up' then event_timestamp_utc end) as count_signups
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name in ('successful_user_registration','sign_up')
group by 1,2
)
group by 1,2,3
order by 1,2,3
*/
/*
with password_form as (
select distinct
       event_date
     , session_id
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
-- and event_name = 'sign_up_completed'
and event_name = 'set_password_form'
and registration_id is null
)

, tracking as (
select *
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)

select a.*
from tracking a
inner join password_form b on a.event_date = b.event_date and a.session_id = b.session_id
order by a.event_date, a.session_id, a.event_timestamp_utc
*/



with registration_successfull as (
select event_date as activation_date -- for sso it's the same - for old flow it's overwritten with the activations
     , user_id
     , registration_id
     , event_date as registration_date
     , session_id
     , invitation_campaign as registration_invitation_campaign
     , case when split_part(regexp_extract(page_full, '(?i)[&?]site_source_name=([^&]+)'), '=', 2) in ('ig','fb') then split_part(regexp_extract(page_full, '(?i)[&?]site_source_name=([^&]+)'), '=', 2)
            else 'other'
       end as registration_meta_platform
from {{ ref('ga_events') }}
where event_date between date( {{ start_date_46 }} ) and date( {{ end_date }} )
and event_name = 'successful_user_registration' 
)

, activations as (
select distinct
       event_date
     , user_id
     , registration_id
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'set_password_form'
and registration_id is not null
)

-- filter out the old, email registration flow
, email_registrations as (
select * from registration_successfull where user_id is null and registration_id is not null
)


, mapping_registration_to_activation as (
select a.event_date as activation_date
     , a.user_id
     , a.registration_id
     , b.registration_date
     , b.session_id
     , b.registration_invitation_campaign
     , b.registration_meta_platform
from activations a
inner join 
     email_registrations b
on a.registration_id = b.registration_id
and b.registration_date between a.event_date - interval '46' day and a.event_date
)

-- colate sso and email registration flows
, activations_base as (
select *
     , 'sso' as registration_flow
from registration_successfull 
where user_id is not null
and registration_date >= date( {{ start_date }} ) -- for sso registration_date == activation_date

union all

select *
     , 'email' as registration_flow
from mapping_registration_to_activation
)


-- select activation_date
--      , registration_flow
--      , count(distinct session_id) as count_sessions
--      , count(distinct user_id) as count_users
-- from activations_base
-- group by 1,2
-- order by 1,2


-- select activation_date
--      , registration_date
--      , registration_flow
--      , count(distinct session_id) as count_sessions
-- from activations_base
-- group by 1,2,3
-- order by 1,2,3


select distinct registration_flow, registration_meta_platform from activations_base order by 1