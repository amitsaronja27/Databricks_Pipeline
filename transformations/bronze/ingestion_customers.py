from pyspark import pipelines as dp

#Customers expectations
customers_rules = {
    "rule_1" : "customer_id is NOT NULL",
    "rule_2" : "customer_name IS NOT NULL"
}

#ingesting customers

@dp.table(name="customers_stg")
@dp.expect_all(customers_rules)
def customers_stg():
  df = spark.readStream.table("dltamit.source.customers")
  return df