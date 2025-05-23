{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
	    on_schema_change='append_new_columns',
      tags=["level4"],
    )
}}


SELECT  report_date, time_span, applicationEnvironment, 
with_app, with_web, applicationCountry, 
case 
  when date_diff(report_date,userRegistrationDate, day) between 0 and 6 then 'a) 0-6 days'
  when date_diff(report_date,userRegistrationDate, day) between 7 and 28 then 'b) 7-28 days'
  when date_diff(report_date,userRegistrationDate, day) >28 then 'c) >= 29 days'
end as    days_since_registration,
userRegistrationChannel,
userRegistrationSource_acquisition,

coalesce(cnt_productclick, 0) >0 as with_productclick, 
coalesce(cnt_productview, 0) >0 as with_productview, 
coalesce(cnt_productview, 0) >=3 as with_3_or_more_productview, 

coalesce(cnt_campaignclick, 0) >0 as with_campaignclick, 
coalesce(cnt_PL_Campaign, 0) >0 
  or coalesce(cnt_PL_category, 0) >0 
  or coalesce(cnt_PL_search, 0) >0 
  or coalesce(cnt_PL_design, 0) >0 
as with_plp_visit, 

coalesce(cnt_addtocart, 0) >0 as with_a2c, 
coalesce(cnt_addtowishlist, 0) >0 as with_a2w, 

coalesce(qty_view_cart, 0) >0 as with_view_cart, 
coalesce(cnt_transactions, 0) >0 as with_transaction, 

coalesce(qty_view_shipping, 0) >0 as with_checkout_shipping, 
coalesce(qty_view_summary, 0) >0 as with_checkout_summary, 

coalesce(cnt_pagescreen_views, 0) <=1 as is_bouncer,

date_diff(b.next_transaction_date,a.report_date, day) as days_to_next_transaction,

sum(cnt_productclick) productclick, 
sum(cnt_campaignclick) campaignclick, 
sum(cnt_addtocart) addtocart, 
sum(cnt_productclick) cnt_productclick, 

count(distinct user_id) as users, 

sum(cnt_productview) productviews, 

count(distinct case when cnt_productview > 0 then user_id end) as users_w_productview, 
count(distinct case when cnt_campaignclick > 0 then user_id end) as users_w_campaignclick, 
count(distinct case when cnt_addtocart > 0 then user_id end) as users_w_a2c, 
count(distinct case when cnt_transactions > 0 then user_id end) as users_w_transaction, 

count(distinct case when qty_recommendation_visit > 0 then user_id end) as users_w_recommendationpage, 
count(distinct case when qty_invitation_sent > 0 then user_id end) as users_w_invitationsent, 

count(distinct case when cnt_PL_Campaign > 0 then user_id end) as users_w_PL_campaign, 
count(distinct case when cnt_PL_category > 0 then user_id end) as users_w_PL_category, 
count(distinct case when cnt_PL_search > 0 then user_id end) as users_w_PL_search, 
count(distinct case when cnt_PL_design > 0 then user_id end) as users_w_PL_designer, 

count(distinct case when qty_PL_Campaign_to_PDP > 0 then user_id end) as users_w_PL_campaign_to_PDP, 
count(distinct case when qty_PL_category_to_PDP > 0 then user_id end) as users_w_PL_category_to_PDP, 
count(distinct case when qty_PL_search_to_PDP > 0 then user_id end) as users_w_PL_search_to_PDP, 
count(distinct case when qty_PL_design_to_PDP > 0 then user_id end) as users_w_PL_design_to_PDP, 

sum(cnt_PL_Campaign) as PL_campaign_views, 
sum(cnt_PL_category) as PL_category_views, 
sum(cnt_PL_search) as PL_search_views, 
sum(cnt_PL_design) as PL_designer_views, 


-- Home metrics
count(distinct case when qty_home >0 then user_id end) as users_w_home, 
count(distinct case when qty_home_to_campaign_PL >0 then user_id end) as users_w_home_to_PL_Campaign, 
count(distinct case when qty_home_to_category_PL >0 then user_id end) as users_w_home_to_PL_category, 
count(distinct case when qty_home_to_search_PL >0 then user_id end) as users_w_home_to_PL_search, 
count(distinct case when qty_home_to_designer_PL >0 then user_id end) as users_w_home_to_PL_designer ,

count(distinct case when cnt_productview >=3 then user_id end) as users_w_3_or_more_productviews , 

sum(cnt_addtowishlist) as addtowishlist, 
count(distinct case when cnt_addtowishlist > 0 then user_id end) as users_w_a2w, 
count(distinct case when cnt_addtowishlist > 0 or cnt_addtocart>0 then user_id end) as users_w_a2w_or_a2c, 

count(distinct case when cnt_PL_Campaign > 0 or cnt_PL_category>0 or cnt_PL_search>0 or cnt_PL_design>0 then user_id end) as users_w_PL, 
count(distinct case when qty_PL_Campaign_to_PDP > 0 or qty_PL_category_to_PDP>0 or qty_PL_search_to_PDP>0 or qty_PL_design_to_PDP>0 then user_id end) as users_w_PL_to_pdp, 

count(distinct case when qty_view_shipping > 0 then user_id end) as users_w_view_shipping, 
count(distinct case when qty_view_summary > 0 then user_id end) as users_w_view_summary, 
count(distinct case when qty_click_purchase > 0 then user_id end) as users_w_click_purchase ,

sum(cnt_pagescreen_views) as pagescreen_views,

sum(pdp_impressions) as pdp_impressions, 
sum(pdp_impressions_campaign) as pdp_impressions_campaign, 
sum(pdp_impressions_category) as pdp_impressions_category, 
sum(pdp_impressions_search) as pdp_impressions_search, 
sum(pdp_impressions_design) as pdp_impressions_design, 

sum(cnt_sessions) as sessions,

count(distinct case when qty_home >0 and qty_homeonly = qty_home then user_id end) as users_homebouncer, 
count(distinct case when qty_home >0 and qty_homefeedclick>0 then user_id end) as users_w_homefeedclick, 

sum(cnt_productclick_campaigns) as productclicks_campaign, 
sum(cnt_productclick_designers) as productclicks_designers, 
sum(cnt_productclick_search) as productclick_search, 
sum(cnt_productclick_category) as productclick_category, 

count(distinct case when qty_add_favourite_designer >0 then user_id end) as users_w_added_favourite_designer, 
count(distinct case when qty_remove_favourite_designer >0 then user_id end) as users_w_removed_favourite_designer,

userClub, 

count(distinct case when qty_home >0 and qty_homefeedclick>0 and date_diff(b.next_homefeedclick_date,report_date, day)<=7  then user_id end) as users_w_homefeedclick_retained_7d ,
count(distinct case when cnt_campaignclick >0 and date_diff(b.next_campaignclick_date,report_date, day)<=7  then user_id end) as users_w_campaignclick_retained_7d 
    
FROM `bestsecret-analytics.ga4.ga4_users` a 
WHERE report_date between start_dt-6 and end_dt 
and user_id is not null
group by 
1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,
userClub
