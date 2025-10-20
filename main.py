from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def get_product_category_pairs(products: DataFrame, categories: DataFrame, product_categories: DataFrame) -> DataFrame:
    joined = products.join(
        product_categories,
        products.id == product_categories.product_id,
        how="left"
    )

    result = joined.join(
        categories,
        joined.category_id == categories.id,
        how="left"
    )

    return result.select(
        products["name"].alias("product_name"),
        categories["name"].alias("category_name")
    )
