{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level4","once"],
    )
}}

-- #####################################################################################################################
-- # 
-- #                            SCRIPT TO DEFINE GA4 AB TEST MONITORING TABLE
-- # 
-- # 
-- # Output:   iceberg.ons_analytics_reporting.dt_user_events_ds_projects
-- # 
-- # Version:
-- # - 1.0  - Brand new build in Starburst
-- # 
-- # Table Dependencies:
-- #    - iceberg.ons_analytics_stg.dim_ga_sessions
-- #    - iceberg.ons_analytics_raw.ga_events        
-- #    - iceberg.ons_analytics_raw.ga_events_select_item
-- #
-- ######################################################################################################################
-- # 
-- # -- data since 01.10.2023:
-- #        -- apply_filter is alright
-- #               -- available for the whole period of the table
-- #        -- open_size_selector is alright
-- #               -- ios and web since Jun 23 - so the whole period of the table
-- #               -- android since 8.10.23 - so also the whole period of the table
-- #               -- open_size_selector was excluded after 28.02.24. in the `ga4.osf_events` table. It's not included at all in the `ga4.ga4_user_events_ds_projects` table
-- #        -- select_size_from_selector is alright
-- #               -- ios and web since Jun 23 - so the whole period of the table
-- #               -- android since 8.10.23 - so also the whole period of the table
-- #        -- add_to_wishlist is alright
-- #               -- available on all platforms
-- #               -- iphone had a dups issue - trustworthy after ~9.7.23 or so - the whole period of the table
-- #        -- add_to_cart is alright
-- #               -- available on all platforms - the whole period of the table
-- #               -- web had a drop between 7.7 and 25.7.23 - the whole period of the table
-- #        -- select_item is alright
-- #               -- available for the whole period of the table
-- # 
-- # -- selected_size:
-- #        -- available for the size selector for the whole period of the table
-- #        -- available for add_to_wishlist from ~13.12.2023
-- #        -- NOT currently available for add_to_cart
-- # -- appliction_country:
-- #        -- upper case
-- #        -- when missing -> 'undefined' (as written)
-- #
-- ######################################################################################################################
