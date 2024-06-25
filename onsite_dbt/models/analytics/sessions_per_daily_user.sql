{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
      tags=["ga4"]
    )
}}

with session_data as (
    select distinct
           session_id_adj,
           min(event_date) as event_date,
           max(user_id) as user_id
    from {{ source('bigquery', 'ga4_sessions_dim') }}
    where 1 = 1
    {% if is_incremental() %}
        and event_date >= date_add('day', -2, current_date)
    {% endif %}
      and session_id is not null
    group by 1
)

select distinct
       event_date,
       user_id,
       count(distinct session_id_adj) as cnt_sessions
from session_data
group by 1, 2