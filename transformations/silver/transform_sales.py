from pyspark import pipelines as dp
from pyspark.sql.functions import col

#Transforming Sales Data
@dp.view(
  name = "sales_enr_view"
)
def sales_stg_trns():
  df = spark.readStream.table("sales_stg")
  df = df.withColumn("total_amount", col("quantity") * col("amount"))
  return df

#Creating Destination Silver Table
dp.create_streaming_table(
    name = "sales_enriched"
)

dp.create_auto_cdc_flow(
     target = "sales_enriched",
  source = "sales_enr_view",
  keys = ["sales_id"],
  sequence_by = "sale_timestamp",
  ignore_null_updates = False,
  apply_as_deletes = None,
  apply_as_truncates = None,
  column_list = None,
  except_column_list = None,
  stored_as_scd_type = 1,
  track_history_column_list = None,
  track_history_except_column_list = None,
  name = None,
  once = False
)

#We not only create a streaming table , but we need to create a view as well...Why??
#Because we need to capture only new data and not the entire table
#This is because we are using Auto CDC and Auto CDC only captures new data
#If we use the streaming table as is, we will capture the entire table and not just the new data
#and also for creating some transformations 
