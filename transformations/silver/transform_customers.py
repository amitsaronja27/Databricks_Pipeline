from pyspark import pipelines as dp
from pyspark import *
from pyspark.sql.types import IntegerType
from pyspark.sql.functions import col, upper

#Transforming Customers Data
@dp.view(
  name = "customers_enr_view"
)
def customers_stg_trns():
  df = spark.readStream.table("customers_stg")
  df = df.withColumn("customer_name",upper(col("customer_name")))
  return df

#Creating Destination Silver Table
dp.create_streaming_table(
    name = "customers_enriched"
)

dp.create_auto_cdc_flow(
     target = "customers_enriched",
  source = "customers_enr_view",
  keys = ["customer_id"],
  sequence_by = "last_updated",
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
