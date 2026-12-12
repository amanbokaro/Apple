options obs=100; /* cap input rows for the captured run */

/* small stand-ins for the five CSV files the script imports */
data transaction_dat;
  length acct_id content_id $16;
  input acct_id $ content_id $ create_dt price device_id $;
  datalines;
a1 c1 20170105 0.99 d1
a1 c1 20170205 0.99 d1
a1 c1 20170305 0.99 d1
a2 c1 20170110 0.99 d2
a2 c1 20170410 0.99 d2
a2 c2 20170115 1.99 d2
a3 c2 20170120 1.99 d1
a3 c3 20170220 4.99 d1
a3 c3 20170320 4.99 d1
a4 c4 20170501 9.99 d3
a4 c1 20170601 0.99 d3
a1 c2 20170705 1.99 d1
;
run;
data account_dat;
  length acct_id $16 payment_type $10;
  input acct_id $ create_dt payment_type $;
  datalines;
a1 20161201 card
a2 20170101 card
a3 20170115 gift
a4 20170420 paypal
;
run;
data category_ref;
  length category_name $12;
  input category_id category_name $;
  datalines;
1 games
2 music
3 utilities
;
run;
data app_dat;
  length content_id $16 app_name $20;
  input content_id $ category_id app_name $;
  datalines;
p1 1 puzzle_pro
p2 2 tune_box
p3 3 scan_it
;
run;
data in_app_dat;
  length content_id $16 parent_app_content_id $16 type $14 device_id $4;
  input content_id $ parent_app_content_id $ type $ device_id $;
  datalines;
c1 p1 subscription d1
c2 p1 consumable d1
c3 p2 subscription d1
c4 p3 consumable d3
;
run;
