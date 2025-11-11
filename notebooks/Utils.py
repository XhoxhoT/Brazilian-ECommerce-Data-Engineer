#!/usr/bin/env python
# coding: utf-8

# In[1]:


# creating a function that loads csv files based on their paths
def loadCSV(spark, filePath):
    return spark.read.csv(filePath, sep=',', inferSchema=True, header=True)


# In[ ]:


def loadDeltaTables(spark, filePath):
    return spark.read.format("delta").load(filePath)


# In[1]:


from pyspark.sql.functions import *
def addDerivedColumns(dataframe, timestampCol, columnName):

    dataframe = dataframe.withColumn(f"year_{columnName}", year(timestampCol)) \
                             .withColumn(f"month_{columnName}", month(timestampCol)) \
                             .withColumn(f"day_{columnName}", dayofmonth(timestampCol))
    return dataframe


# In[3]:


def createFilePath(basePath, folderName):
    return basePath + folderName


# In[4]:


from typing import Union, List
from pyspark.sql import DataFrame

def save_as_delta(df: DataFrame, file_path: str, partition_cols: Union[str, List[str], None] = None, mode: str = "overwrite"):
    """
    Saves a Spark DataFrame as a Delta table to the given file path.

    Args:
        df (DataFrame): Spark DataFrame to save.
        file_path (str): Destination file path for Delta table.
        partition_cols (str | List[str] | None): One or more partition columns.
        mode (str): Write mode ('overwrite', 'append', etc.), default is 'overwrite'.
    """
    writer = df.write.format("delta").mode(mode)

    if partition_cols:
        if isinstance(partition_cols, str):
            writer = writer.partitionBy(partition_cols)
        elif isinstance(partition_cols, list):
            writer = writer.partitionBy(*partition_cols)
        else:
            raise TypeError("partition_cols must be str, list, or None")

    writer.save(file_path)
    print(f"✅ DataFrame saved as Delta at: {file_path}")
    if partition_cols:
        print(f"🔹 Partitioned by: {partition_cols}")


# In[ ]:


# Gold path
baseGoldPath = "C:/Users/U472520/Desktop/Data Engineering Exercise 2025 Nov/Project/delta/gold/"
gold_cumulativeSalesPerCustomer = "gold_CumulativeSalesPerCustomers"
gold_rollingAvgDeliveryTimePerProductCategory = "gold_rollingAvgDeliveryTimePerProduct"
gold_totalSalesPerProductCategory = "gold_totalSalesPerProductCategory"
gold_avgDeliveryTimePerSeller = "gold_avgDeliveryTimePerSeller"
gold_orderCountsPerCustomerState = "gold_orderCountPerCustomerState"


# In[ ]:


# Bronz path
baseBronzPath = "C:/Users/U472520/Desktop/Data Engineering Exercise 2025 Nov/Project/delta/bronze/"
customerBronzFile = "bronz_customers"
geolocationBronzFile = "bronz_geolocation"
orderItemsBronzFile = "bronz_orderItems"
orderPaymentsBronzFile = "bronz_orderPayments";
orderReviewsBronzFile = "bronz_orderReview"
orderBronzFile = "bronz_order"
productBronzFile = "bronz_product"
sellerBronzFile = "bronz_seller"
productCategoryNameTranslateBronzFile = "bronz_productCategoryNameTranslate"


# In[ ]:


 # silver path

baseSilverPath = "C:/Users/U472520/Desktop/Data Engineering Exercise 2025 Nov/Project/delta/silver/"
enrichedCustomerSilverFile = "silver_customersEnriched"
enrichedProductSilverFile = "silver_productEnriched"
enrichedSellerSilverFile = "silver_sellerEnriched"
enrichedOrderSilverFile = "silver_orderEnriched"


# In[ ]:


# Raw data path
basePath = 'C:/Users/U472520/Desktop/Data Engineering Exercise 2025 Nov/Project/rawdata/'
customersFilePath = basePath + 'olist_customers_dataset.csv'
geolocationFilePath = basePath + 'olist_geolocation_dataset.csv'
orderItemsFilePath = basePath + 'olist_order_items_dataset.csv'
orderPaymentsFilePath = basePath + 'olist_order_payments_dataset.csv'
orderReviewsFilePath = basePath + 'olist_order_reviews_dataset.csv'
ordersFilePath = basePath + 'olist_orders_dataset.csv'
productsFilePath = basePath + 'olist_products_dataset.csv'
sellersFilePath = basePath + 'olist_sellers_dataset.csv'
productCategoryNameFilePath = basePath + 'product_category_name_translation.csv'


# In[ ]:


def clean_dataframe_Nulls_Duplicates(df, subset_for_nulls=None, subset_for_duplicates=None):

    # Drop nulls — apply subset if provided
    if subset_for_nulls:
        df = df.dropna(subset=subset_for_nulls)
    else:
        df = df.dropna()

    # Drop duplicates — apply subset if provided
    if subset_for_duplicates:
        df = df.dropDuplicates(subset=subset_for_duplicates)
    else:
        df = df.dropDuplicates()

    return df

