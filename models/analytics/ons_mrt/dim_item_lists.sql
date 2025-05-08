
{{
    config(
      materialized='table',
      unique_key=['item_list_name'],
      tags=["starburst","level3","once"],
    )
}}


with impression_lists as (
select distinct
       item_list_name
     , item_list_name_1
     , item_list_name_2
     , item_list_name_3
from {{ ref('ga_events_view_item_list') }}
)


, click_lists as (
select distinct
       item_list_name
     , item_list_name_1
     , item_list_name_2
     , item_list_name_3
from {{ ref('ga_events_select_item') }}
)


, list_base as (
select * from impression_lists
union distinct
select * from click_lists
)


select *
     , case when item_list_name is null then 'undefined'
            -- known PLPs
            when item_list_name_2 = 'campaigns' then 'stories list'
            when item_list_name_2 = 'designers' then 'designer list'
            when item_list_name_2 in ('search results','no search results') then 'search list'
            -- category PLPs
            when coalesce(item_list_name_2, item_list_name_1) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then 'category list'
            --
            -- you might also like (with similar products)
            when regexp_like(item_list_name,'you might also like|similar') then 'you might also like'
            -- your recently viewed items
            when regexp_like(item_list_name,'your recently viewed items|last viewed products|lvp') then 'your recently viewed items'
            -- matching products
            when lower(item_list_name) = 'matching products' then item_list_name
            -- favourite desinger
            when regexp_like(item_list_name,'favourite designer') then 'favourite designer'
            -- standard desinger
            when regexp_like(item_list_name,'standard designer') then 'standard designer'
            -- wishlist
            when regexp_like(item_list_name,'wishlist') then 'wishlist'
            -- top seller & topseller
            when regexp_like(item_list_name,'top seller|topseller') then 'topseller'
            -- other - lists such as 'magazine' or 'product ad'
            else 'other'
       end as item_list_group
from list_base