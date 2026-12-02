# Databricks notebook source
"""
Script_name:brnz_streaming_microbatch_ingestion_vital_statistics.py
Workstream_name:Vital Statistics--can be adapted by any team for batch ingesting files. In this particular example, Text files are read from a raw/lndg folder, written as Delta table. 
Created by:Ganesh Narayanan
Created Date:12/26/2025
Modified by:
Modified Date:
Purpose:Text files are available in S3 or Volumes for ingestion. 
Output: Creates  Delta Tables as per user requirements and inputs. A prior step involves using Helper function to 
"""

# COMMAND ----------

# MAGIC %run ../config/env

# COMMAND ----------

# MAGIC %run ../config/master_client_profile_dynamic_config

# COMMAND ----------

# MAGIC %run ../config/master_client_profile_static_config

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### importing packages

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import col, substring, length, lit
from pyspark.sql.functions import current_timestamp, unix_timestamp, to_date, unix_timestamp, split, to_date, substring,length,desc,concat_ws,expr,date_add, current_date, input_file_name
from pyspark.sql.types import DateType, StructType, StructField, StringType, IntegerType,LongType,FloatType,DoubleType,BooleanType,DecimalType,ArrayType, NullType, BinaryType
from functools import reduce
from pyspark.sql import DataFrame
import pandas as pd
import json

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Establishing desired input file format (text in the example) and output file format (Delta)

# COMMAND ----------

input_file_format = mcp_static_config["file_types"][5]
output_file_format = mcp_static_config["file_types"][6]
input_file_format

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Establishing landing, checkpoint (needed for structured streaming), and archival bucket
# MAGIC #### Archival bucket will not be used for streaming ingestion

# COMMAND ----------

lndg_bucket = mcp_dynamic_config_dict["base_lndg_path"]+"VSTATS/"
chkpt_bucket = mcp_dynamic_config_dict["base_chkpt_path"]+"VSTATS/"
schema_track_bucket = mcp_dynamic_config_dict["base_schema_path"] +"VSTATS/"


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### At the time of execution, add the parameter "target table" as parameter, and uncomment "target_table = dbutils...."

# COMMAND ----------

target_catalog = mcp_dynamic_config_dict["catalog"]+env+"."
target_schema = mcp_dynamic_config_dict["brnz_schema"]
target_table = dbutils.widgets.text("target_table","vital_statistics","Parameter Description")
target_table_value = dbutils.widgets.get("target_table")


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### The following cell creates a widget which can be accessed. Prior to the code moved to CI/CD, comment out the cell. Add the parameters to the YAML instead. 

# COMMAND ----------

# job_id = dbutils.widgets.text("job_id","1000032","Parameter Description")
# run_id= dbutils.widgets.text("run_id","1000082","Parameter Description")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### The following cell fetches the value of job_id and run_id from either widgets or Job parameters

# COMMAND ----------

job_id = dbutils.widgets.get("job_id")
run_id = dbutils.widgets.get("run_id")

# COMMAND ----------

class flat_file_loader:
    def __init__(self,
                 spark,
                 lndg_path,
                 chkpt_path,
                 target_catalog,
                 target_schema,
                 target_table_value):
        self.spark = spark
        self.lndg_path = lndg_path
        self.chkpt_path = chkpt_path
        self.target_catalog = target_catalog
        self.target_schema = target_schema
        self.target_table_value = target_table_value
        self.target_full_path = f"{self.target_catalog}.{self.target_schema}.{self.target_table_value}"


    def read_write_stream_from_s3(self):
        """
        Main class method. Takes in the files from landing zone, stream reads the file, processes the dataframe and writes to a target table
        """
        try:
            print("1. following files are being read from landing bucket {}".format(self.lndg_path))
            stream_df = (self.spark
                         .readStream
                         .format("cloudFiles")
                         .option("cloudFiles.format", "text")
                         .option("cloudFiles.schemaLocation", self.chkpt_path)
                         .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                         .option("cloudFiles.maxFilesPerTrigger", 100000)
                         .option("cloudFiles.inferColumnTypes", "true")
                         .option("rescuedDataColumn", "_rescued_data")
                         .option("header", "true")
                         .load(self.lndg_path))
            print("2.  The file has been successfully read from the landing bucket {}".format(self.lndg_path))
            print("3.  Audit columns are about to be written to the dataframe")
            print("4. Stream read dataframe along with audit columns are being written into Delta Table {}".format(self.target_catalog+self.target_schema+self.target_table))
            # audit_df = (stream_df
            #             .withColumn("cdl_insert_date",current_timestamp())
            #             .withColumn("cdl_insert_by",F.lit(10000))
            #             .withColumn("cdl_update_date",current_timestamp())
            #             .withColumn("cdl_update_by",F.lit(10000))
            #             .withColumn("cdl_iud_flag", lit("append"))
            #             .withColumn("cdl_insert_run_id", F.lit(10000))
            #             .withColumn("cdl_update_run_id",F.lit(10000))
            #             .withColumn("file_name", col("_metadata.file_name"))
            #             )
            print("4. Stream read dataframe along with audit columns are being written into Delta Table {}".format(self.target_catalog+self.target_schema+self.target_table))
            
        except Exception as e:
            print(f"Error reading and files from landing zone: {self.lndg_path}")   

# COMMAND ----------

if __name__ == "__main__":
    read_write_stream = flat_file_loader(spark,lndg_bucket,chkpt_bucket,target_catalog,target_schema,target_table_value)
    df = read_write_stream.read_write_stream_from_s3()

# COMMAND ----------

try:
    print("1. following files are being read from landing bucket {}".format(lndg_bucket))
    stream_df = (spark
                 .readStream
                 .format("cloudFiles")
                 .option("cloudFiles.format", "text")
                 .option("cloudFiles.maxFilesPerTrigger", 100)
                 .option("cloudFiles.inferColumnTypes", "true")
                 .option("rescuedDataColumn", "_rescued_data")
                 .option("skipRows", "1")
                 .option("header", "true")
                 .load(lndg_bucket))
    print("2.  The file has been successfully read from the landing bucket {}".format(lndg_bucket))
    print("3.  Audit columns are about to be written to the dataframe")
    audit_df = (stream_df
                .withColumn("cdl_insert_date",current_timestamp())
                .withColumn("cdl_insert_by",F.lit("10000"))
                .withColumn("cdl_update_date",current_timestamp())
                .withColumn("cdl_update_by",F.lit("10000"))
                .withColumn("cdl_iud_flag", lit("append"))
                .withColumn("cdl_insert_run_id", F.lit("10000"))
                .withColumn("cdl_update_run_id",F.lit("10000"))
                .withColumn("file_name", col("_metadata.file_name"))
                )
    print("4. Stream read dataframe along with audit columns are being written into Delta Table {}".format(target_catalog+target_schema+target_table))
    # return stream_df
    stream_write_df = (audit_df
                       .writeStream
                       .format("delta")
                       .outputMode("append")
                       .option("checkpointLocation", chkpt_bucket)
                       .trigger(availableNow=True)
                       .Table("master_client_profile_dev.bronze.vital_statistics_dummy"))
    stream_write_df
except Exception as e:
    print(f"Error reading and files from landing zone: {lndg_bucket}")   

# COMMAND ----------

# df = spark.read.text("/Volumes/ganesh_sandbox/file_folder/raw_mcp_folder/VSTATS")
audit_df.createOrReplaceTempView("vital_statistics_vw")
# display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT DISTINCT file_name FROM vital_statistics_vw
