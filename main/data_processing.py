# Databricks notebook source
# MAGIC %pip install openpyxl

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import re
import pandas as pd

# COMMAND ----------

# invalid chars found in column names of schema
def clean_columns(df):
    for c in df.columns:
        df = df.withColumnRenamed(c, re.sub(r"[^0-9a-zA-Z_]", "_", c.strip()))
    return df

# COMMAND ----------

# 1. Create raw tables for each source dataset


# file not accessable from local workspace path due to 403 permission error - requesting for keys to access encrypted files. Hence, file was uploaded to volume

# Optimization - convert to csv before loading, since pandas loads into driver
pdf = pd.read_excel("/Volumes/workspace/default/data/Customer.xlsx", dtype=str)
raw_customers = spark.createDataFrame(pdf)
raw_customers = clean_columns(raw_customers)
raw_customers.write.mode("overwrite").saveAsTable("raw_customers")

raw_products = spark.read.csv(
    "/Workspace/Users/yashvims98@gmail.com/SalesDataProcessing/resources/Products.csv",
    header=True,
    inferSchema=True,
)
raw_products = clean_columns(raw_products)
raw_products.write.mode("overwrite").saveAsTable("raw_products")

raw_orders = spark.read.option("multiLine", "true").json(
    "/Workspace/Users/yashvims98@gmail.com/SalesDataProcessing/resources/Orders.json"
)
raw_orders = clean_columns(raw_orders)
raw_orders.write.mode("overwrite").saveAsTable("raw_orders")

# COMMAND ----------

# 2. Create an enriched table for customers and products
customers = (
    spark.table("raw_customers")
    .dropDuplicates(["Customer_ID"])
    .withColumn(
        "Customer_Name", F.regexp_replace("Customer_Name", r"[^A-Za-z\s'\-]", "")
    )
)
customers.write.mode("overwrite").saveAsTable("customers")
# display(spark.table("customers"))

# COMMAND ----------

products = spark.table("raw_products").dropDuplicates(["Product_ID"])
products.write.mode("overwrite").saveAsTable("products")
# display(spark.table("products"))

# COMMAND ----------

# 3. Create an enriched table which has
# order information 
# Profit rounded to 2 decimal places
# Customer name and country
# Product category and sub category

orders = (
    spark.table("raw_orders")
    .join(customers.select("Customer_ID", "Customer_Name", "Country"),
          on="Customer_ID", how="left")
    .join(products.select("Product_ID", "Category", "Sub_Category"),
          on="Product_ID", how="left")
    .withColumn("Profit", F.round("Profit", 2))
)
orders.write.mode("overwrite").saveAsTable("orders")
display(spark.table("orders"))

# COMMAND ----------

# 4. Create an aggregate table that shows profit by 
# Year
# Product Category
# Product Sub Category
# Customer

profit_agg = (
    spark.table("orders")
    .withColumn("Year", F.year(F.to_date("Order_Date", "d/M/yyyy")))
    .groupBy("Year", "Category", "Sub_Category", "Customer_ID", "Customer_Name")
    .agg(F.round(F.sum("Profit"),2).alias("Total_Profit"))
)

profit_agg.write.mode("overwrite").saveAsTable("profit_agg")
# display(spark.table("profit_agg"))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 5. Using SQL output the following aggregates
# MAGIC -- Profit by Year
# MAGIC -- Profit by Year + Product Category
# MAGIC -- Profit by Customer
# MAGIC -- Profit by Customer + Year
# MAGIC
# MAGIC SELECT ROUND(SUM(Total_Profit),2) as Profit, Year FROM profit_agg GROUP BY Year ORDER BY Year;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ROUND(SUM(Total_Profit),2) as Profit, Year, Category FROM profit_agg GROUP BY Year, Category ORDER BY Year, Category;
# MAGIC
# MAGIC -- SELECT Product_ID FROM orders WHERE Product_ID NOT IN (SELECT Product_ID FROM products) 
# MAGIC -- Because some products dont have an valid Id they are coming under null category
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ROUND(SUM(Total_Profit),2) as Profit, Customer_ID FROM profit_agg GROUP BY Customer_ID ORDER BY Profit;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ROUND(SUM(Total_Profit),2) as Profit, Customer_ID, Year FROM profit_agg GROUP BY Customer_ID, Year ORDER BY Customer_ID, Year;