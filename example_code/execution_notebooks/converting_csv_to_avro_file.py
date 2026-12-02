# Databricks notebook source
import pandas as pd

# COMMAND ----------

csv_df = pd.read_csv("/Volumes/ganesh_sandbox/file_folder/raw_mcp_folder/People_data.csv")
csv_spark_df = spark.createDataFrame(csv_df)

# csv_df.display()

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StringType

str_cols = ["Email","Name", "Birthdate","PhoneNumber","City","State","Country", "SSN"]

standardized_datatype_df = csv_spark_df.select(*[col(c).cast(StringType()).alias(c) for c in str_cols],"ZipCode")

csv_pandas_df = standardized_datatype_df.toPandas()

# COMMAND ----------

person_data_schema = {
    'doc': 'people_data',
    'name': 'people_data',
    'namespace': 'sandbox',
    'type': 'record',
    'fields': [
        {'name': 'Email', 'type': 'string'},
       {'name': 'Name', 'type': 'string'},
       {'name': 'Birthdate', 'type': 'string'},
       {'name': 'PhoneNumber', 'type': 'string'},
       {'name': 'City', 'type': 'string'},
       {'name': 'State', 'type': 'string'},
       {'name': 'Country', 'type': 'string'},
       {'name': 'SSN', 'type': 'string'},
       {'name': 'ZipCode', 'type': 'int'}
       ]
}

# COMMAND ----------

pip install fastavro

# COMMAND ----------

from fastavro import reader,parse_schema, writer
avro_file_path = "/Volumes/ganesh_sandbox/file_folder/raw_mcp_folder/People_data.avro"
avro_schema = parse_schema(person_data_schema)
personal_data_records = csv_pandas_df.to_dict('records')

# COMMAND ----------

with open('avro_file', 'wb') as person_data:
    writer(person_data, avro_schema, personal_data_records)

# COMMAND ----------

# import os
# avro_df = (spark
#            .read
#            .format("avro")
#            .load(f"file:/Workspace/Users/ganesh.narayanan@dhcs.ca.gov/dhcs_bht_master_client_profile/execution_notebooks/avro_file")
#            )
# avro_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Testing if we are able to read avro files. 
# MAGIC #### Note using script below only one avro file can be read, not multiple

# COMMAND ----------

avro_df = (spark
           .read
           .format("csv")
           .load("/Volumes/ganesh_sandbox/file_folder/raw_mcp_folder/person_data/")
           )
