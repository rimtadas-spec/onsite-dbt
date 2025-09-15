{{
    config(
      unique_key='added_to_wishlist_date',
      tags=["starburst","level0","many"],
    )
}}

-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set end_date   = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
   
   with
    -- Start with all wishlist adds
      wishlist_adds as (
        select w.*
             , p.product_id
        from  {{ source('dat_core', 'fct_customer_wishlist') }} w
        left join iceberg.dat_core.dim_product_item p on w.product_color_variant_id  = p.product_color_variant_id
        where added_to_wishlist_date  >= (date( {{ end_date }} ))
        and operation = 'WEB_ADDED'
      )
      -- Now we also want to flag if the wishlist add resulted in a purchase later on
      -- So we join from the orders table
      , wishlist_add_w_order as (
        select w.hyb_customer_id, w.product_color_variant_id, w.product_id, added_to_wishlist_date, added_to_wishlist_timestamp ,
        min(o.order_date) as min_order_date,
        min(o.order_timestamp) as min_order_timestamp
        from wishlist_adds w
        left join -- subquery to get all ordered items
             (
             select  b.hyb_customer_id , a.product_id, a.product_variant_id , p.product_color_variant_id,  order_date , order_timestamp
             from iceberg.dat_core.fct_order_item a
             left join {{ source('dat_core', 'dim_customer') }} b on a.customer_id =b.customer_id
             left join {{ source('dat_core', 'dim_product_item') }}  p on a.product_variant_id = p.product_variant_id
             where order_date  >= (date( {{ end_date }} ))
             ) o
        on w.hyb_customer_id = o.hyb_customer_id
        and w.product_color_variant_id = o.product_color_variant_id
        and w.added_to_wishlist_timestamp <= o.order_timestamp -- order needs to be after wishlist add
        group by w.hyb_customer_id, w.product_color_variant_id, w.product_id, added_to_wishlist_date, added_to_wishlist_timestamp
      )
      -- Final aggregation , with metrics if the wishlist add converted into different day buckets
      select max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc,
      added_to_wishlist_date ,
      product_id,
      product_color_variant_id,
      count(*) as wishlist_adds,
      sum(case when date_diff('day', added_to_wishlist_date ,min_order_date)=0 then 1 end) as converted_day0,
      sum(case when date_diff('day', added_to_wishlist_date ,min_order_date)<=2 then 1 end) as converted_day3,
      sum(case when date_diff('day', added_to_wishlist_date ,min_order_date)<=7 then 1 end) as converted_day7,
      sum(case when date_diff('day', added_to_wishlist_date ,min_order_date)<=14 then 1 end) as converted_day14
      from
      wishlist_add_w_order
      group by 2,3,4
