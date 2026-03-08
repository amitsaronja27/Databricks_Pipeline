from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark import pipelines as dp

#Products expectations
products_rules = {
    "rule_1" : "product_id is NOT NULL",
    "rule_2" : "price >= 0"
}

#ingesting products

@dp.table(name="product_stg")
@dp.expect_all(products_rules)
def products_stg():
  df = spark.readStream.table("dltamit.source.products")
  return df