import re

import pyspark.sql.functions as F
import pytest
from pyspark.sql import SparkSession

TABLES = [
    "raw_customers",
    "raw_products",
    "raw_orders",
    "customers",
    "products",
    "orders",
    "profit_agg",
]


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.getOrCreate()


# Step 1: raw tables


@pytest.mark.parametrize("table", TABLES)
def test_table_exists_and_is_not_empty(spark, table):
    assert spark.table(table).count() > 0


@pytest.mark.parametrize("table", TABLES)
def test_column_names_have_no_invalid_characters(spark, table):
    bad = [
        c for c in spark.table(table).columns if not re.fullmatch(r"[0-9A-Za-z_]+", c)
    ]
    assert bad == []


# Step 2: enriched customers and products


def test_customers_have_unique_ids(spark):
    customers = spark.table("customers")
    assert customers.count() == customers.select("Customer_ID").distinct().count()


def test_products_have_unique_ids(spark):
    products = spark.table("products")
    assert products.count() == products.select("Product_ID").distinct().count()


# Step 3: enriched orders


def test_orders_have_enrichment_columns(spark):
    expected = {
        "Order_ID",
        "Profit",
        "Customer_Name",
        "Country",
        "Category",
        "Sub_Category",
    }
    assert expected <= set(spark.table("orders").columns)


def test_orders_profit_is_rounded_to_two_decimals(spark):
    not_rounded = spark.table("orders").filter(F.col("Profit") != F.round("Profit", 2))
    assert not_rounded.count() == 0


# Step 4: aggregate table


def test_profit_agg_total_matches_orders_total(spark):
    orders_total = spark.table("orders").agg(F.sum("Profit")).first()[0]
    agg_total = spark.table("profit_agg").agg(F.sum("Total_Profit")).first()[0]
    assert agg_total == pytest.approx(orders_total, abs=0.01)


    
