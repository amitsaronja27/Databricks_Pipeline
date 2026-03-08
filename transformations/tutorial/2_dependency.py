# #Creating an end to end pipeline

# from pyspark.sql.functions import *
# from pyspark.sql.types import *
# from pyspark import pipelines as dp

# #staging area
# @dp.table(
#     name = "staging_orders"
# )
# def first_time_table():
#     df = spark.readStream.table("dltamit.source.orders")
#     return df

# #Creating transformed Area
# @dp.table(
#     name = "transformed_orders"
# )
# def transformed_orders():
#     df = spark.readStream.table("staging_orders")
#     df = df.withColumn("order_status", lower(col("order_status")))
#     return df
# #Creating Aggregated Area
# @dlt.table(
#     name = "aggregated_orders"
# )
# def aggregated_orders():
#     df = spark.readStream.table("transformed_orders")
#     df = df.groupBy("order_status").count()
#     return df