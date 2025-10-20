import pytest
from pyspark.sql import SparkSession
from pyspark.sql import Row

from main import get_product_category_pairs

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[*]").appName("tests").getOrCreate()


def test_get_product_category_pairs(spark):
    products = spark.createDataFrame([
        (1, "Laptop"),
        (2, "Shirt"),
        (3, "Pen")
    ], ["id", "name"])

    categories = spark.createDataFrame([
        (1, "Electronics"),
        (2, "Clothing"),
    ], ["id", "name"])

    product_categories = spark.createDataFrame([
        (1, 1),
        (2, 2)
    ], ["product_id", "category_id"])

    result_df = get_product_category_pairs(products, categories, product_categories)

    result = sorted(result_df.collect(), key=lambda r: r["product_name"])

    expected = sorted([
        Row(product_name="Laptop", category_name="Electronics"),
        Row(product_name="Shirt", category_name="Clothing"),
        Row(product_name="Pen", category_name=None)
    ], key=lambda r: r["product_name"])

    assert result == expected


def test_empty_relations(spark):
    products = spark.createDataFrame([
        (1, "Table"),
        (2, "Chair")
    ], ["id", "name"])

    categories = spark.createDataFrame([], "id INT, name STRING")
    product_categories = spark.createDataFrame([], "product_id INT, category_id INT")

    result_df = get_product_category_pairs(products, categories, product_categories)
    result = sorted(result_df.collect(), key=lambda r: r["product_name"])

    expected = sorted([
        Row(product_name="Table", category_name=None),
        Row(product_name="Chair", category_name=None)
    ], key=lambda r: r["product_name"])

    assert result == expected
