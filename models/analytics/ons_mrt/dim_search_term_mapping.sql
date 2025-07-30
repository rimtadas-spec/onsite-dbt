{{
    config(
      materialized='table',
      unique_key=['search_term'],
      tags=["starburst","level7","many"],
    )
}}

    with
      -- Extract all designers
        designers as (
        select distinct
               lower(designer_name) as product_designer
             , is_luxury
        from {{ source('dat_core', 'dim_designer') }}
        )
        -- Get all search terms
      , search_terms as
        (
        SELECT
        trim(replace(item_list_name_3,'+',' ')) as search_term
        , count(*) as search_term_count
        from {{ ref('view_item_list_metrics') }} 
        where item_list_name like '%search result%'
        group by 1
        )
      -- Here we map the search term versus the designer
      , search_terms_mapped as
        (
          select a.* 
          , b.product_designer
          , b.is_luxury
          , strpos(a.search_term,b.product_designer ) as first_match_pos
          , strpos(a.search_term,b.product_designer )  + length(b.product_designer) as first_match_pos
          , substr(a.search_term, strpos(a.search_term,b.product_designer )-1,1) as char_before_match
          , substr(a.search_term, strpos(a.search_term,b.product_designer )  + length(b.product_designer),1) as char_after_match
          from search_terms a
          left join designers b on  strpos(a.search_term,b.product_designer )>0
        )
        --
         , search_terms_mapped_filtered as
         (
          select
          search_term
          , search_term_count
          , max(product_designer) as product_designer
          , max(is_luxury) as is_luxury
          --,regexp_position(char_before_match, '[a-zA-Z0-9]'),
          --regexp_position(char_after_match, '[a-zA-Z0-9]')
          from search_terms_mapped
          -- only keep if not letter before/after
          where regexp_position(char_before_match, '[a-zA-Z0-9]') =-1 and regexp_position(char_after_match, '[a-zA-Z0-9]') = -1
          group by 1 ,2
        )
      --
        select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
        , search_term
        , product_designer as search_term_product_designer
        , is_luxury
        , product_designer is not null as is_designer
        from search_terms_mapped_filtered