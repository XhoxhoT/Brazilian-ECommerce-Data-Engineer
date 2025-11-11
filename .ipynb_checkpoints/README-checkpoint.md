This is the Brazilian ECommerce datasets provided by Olist.

Dataset consists of the following csv:

1. Customers dataset
2. Geolocation dataset
3. Order Item dataset
4. Order Payments dataset.
5. Order Reviews dataset
6. Orders dataset
7. Product dataset
8. Seller dataset
9. Product Category dataset


According to medallion architecture I created one notebook for each layer. 
In addition i created another notebook for general operations and reusability.

Utils  notebook -> This notebook has the following methods:
1. loadCSV args filePath return dataframe
2. loadDeltaTables args filePath return dataframe
3. addDerivedColumns args dataframe, timestampCol, columnName returns a dataframe with additional columns related to year, month, day of the timestampCol specified in argument.
4. createFilePath args basePath, folderName returns absolute path.
5. save_as_delta args dataframe, partition_cols (if applicable), writeMode
6. Static paths : Raw, Bronz, Silver, Gold 
7. Clean_dataframe_nulls_duplicates args dataframe, subset_for_nulls, subset_for_duplicates return dataframe

------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

01_bronze_ingestion -> This notebook consists of the following operations :

1. load raw data using loadCSV function in Utils notebook
2. Add derived columns for Order_items (for shipping_limit_date col) dataset and Orders  (for order_purchase_timestamp) dataset using addDerivedColumns function.
3. Saving delta tables in Bronz layer using save_as_delta function.

-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

02_silver_transformation -> This notebook consists of the following operations :

1. loadDeltaTables from bronz path
2. Clean dataframes using clean_dataframe_nulls_duplicates function
3. Aggregate payments to get payment_count per order.
4. Join dataframes to create enriched tables : 
    a. df_enriched_products(df_products, df_product_categoryNameTransalte) how = left
    b. df_enriched_orders (df_orders, df_payment_agg, df_orderReviews, df_enriched_products) how = left
    c. df_enriched_customers (df_customers, df_geolocation) how = left
    d. df_enriched_sellers (df_sellers, df_geolocation)

5. Derive calculated columns for df_enriched_orders:
    a. total_price = price + freight_value
    b. profit_margin = price - freight_value
    d. deliver_time_days = datediff(order_delivered_customer_date, order_purchase_timestamp)

6. save_as_delta following dataframes:

    a. df_enriched_sellers
    b. df_enriched_customers
    c. df_enriched_orders

------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

03_gold_analytics -> This notebook consists of the following operations:

1. loadDeltaTables saved in silver layer
2. df_cumulative_sales
    a. window function partition by customer_id and order by order_purchase_timestamp
    b. From df_orderEnriched dataframe will add new column (cumulativce_sales) which is the sum of total_price over the window function
    c. Test by selecting rows and observing results : customer_id -> 00b2b9682f5c2a1f7

3. df_orders_with_rolling_avg 
    a. Define a rolling window: last 3 orders per category ordered by purchase date.
    b. from df_orderEnriched will add new column (rolling_avg_delivery_time which is the avg of delivery_time_days over window function)
    c. Test by selecting rows and observing results: product_ category_name -> agro_industry_

4. Total sales per product category

5. df_order_counts_state
    a. df_orders_with_state group by customer_state, count (order_id)

6. Save_as_delta
    a. df_cumulative_sales
    b. df_orders_with_rolling_avg
    c. df_avg_deliveryTime
    d. df_order_counts_state
    e. df_sales_per_category

7. Register dataframes as temp views in spark to query them.
    a. sales_per_category view
    b. avg_delivery_per_seller
    c. order_per_state

total_sales_query : SELECT 
    product_category_name,
    total_sales
FROM sales_per_category
ORDER BY total_sales DESC

avg_delivery_query : SELECT 
    seller_id,
    ROUND(avg_delivery_time, 2) AS avg_delivery_time
FROM avg_delivery_per_seller
ORDER BY avg_delivery_time ASC
"""
orders_by_state_query = """
SELECT 
    customer_state,
    order_count
FROM orders_per_state
ORDER BY order_count DESC
"""

8. Using matplotlib library for visualization
    a. orders_by_state_df.plot(kind="bar", x="customer_state", y="order_count", figsize=(10,5))
    b. df_top_sellers.plot(kind="bar", x="seller_id", y="avg_delivery_time", figsize=(10,5))
    c. df_total_sales_perCategory.plot(kind="bar", x="product_category_name", y="total_sales", figsize=(10,5))




