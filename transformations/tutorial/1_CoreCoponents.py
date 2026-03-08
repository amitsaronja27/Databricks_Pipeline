# from pyspark import pipelines as dp
# from pyspark.sql import functions as F

# #create readstream table
# @dp.table(
# )
# def first_time_table():
#     df = spark.readStream.table("dltamit.source.orders")
#     return df

# #create materialised table
# @dp.table(
#     name = "first_mat_view"
# )
# def first_mat_view():
#     df = spark.read.table("dltamit.source.orders")
#     return df

# #Create batch view
# @dp.view(
#     name = "first_batch_view"
# )
# def first_view():
#     df = spark.read.table("dltamit.source.orders")
#     return df

# #Create streaming view
# @dp.view(
#     name = "first_stream_view"
# )
# def first_stream_view():
#     df = spark.readStream.table("dltamit.source.orders")
#     return df
