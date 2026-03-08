from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark import pipelines as dp

#sales_expectations 
sales_rules = {
    "rule_1" : "sales_id is not null"
}
#Empty Streaming Tables
dp.create_streaming_table(
    name = "sales_stg",
    expect_all_or_drop=sales_rules
)

@dp.append_flow(target="sales_stg")
def east_sales():
    df = spark.readStream.table("dltamit.source.sales_east")
    return df

@dp.append_flow(target="sales_stg")
def west_sales():
    df = spark.readStream.table("dltamit.source.sales_west")
    return df