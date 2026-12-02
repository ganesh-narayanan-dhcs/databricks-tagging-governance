# Databricks notebook source
"""
Script_name:streaming_ingestion_pattern.py
Workstream_name:General workstream--can be adapted by any team for streaming ingesting files. In this particular example, CSVs are read from a raw/lndg folder, written as Delta table. The CSV files remain in their lndg folder with guaranteed processing of exactly once by autoloader 
Created by: Ganesh Narayanan
Created Date:12/18/2025
Modified by:
Modified Date:
Purpose:General workstream--can be adapted by any team for reading flat files into delta tables (encrypted and decrypted). 
Output: Creates  Tables as per user requirements and inputs. 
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
# MAGIC #### Establishing desired input file format (CSV in the example) and output file format (Delta)

# COMMAND ----------

input_file_format = mcp_static_config["file_types"][1]
output_file_format = mcp_static_config["file_types"][6]

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Establishing landing, checkpoint (needed for structured streaming), and archival bucket
# MAGIC #### Archival bucket will not be used for streaming ingestion

# COMMAND ----------

lndg_bucket = dbutils.widgets.get("lndg_bucket")
chkpt_bucket = dbutils.widgets.get("chkpt_bucket")
schema_track_bucket = dbutils.widgets.get("schema_track_bucket")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Establishing catalog, schemas, and destination tables
# MAGIC #### These can also be passed as Job parameters, then recalled using dbutils

# COMMAND ----------

env = dbutils.widgets.get("env")

# COMMAND ----------

target_catalog = dbutils.widgets.get("target_catalog")
target_schema = dbutils.widgets.get("target_schema")
target_table = dbutils.widgets.get("target_table")


# COMMAND ----------

target_full_path = f"{target_catalog}.{target_schema}.{target_table}"

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Uncomment the line below for manual testing purpose (not as a job)

# COMMAND ----------

# job_id = 100002
# run_id = 100001

# COMMAND ----------

# MAGIC %md
# MAGIC #### while run as a job, the job_id and run_id needs to be pulled at the time of execution.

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
                 target_table,
                 target_full_path):
        self.spark = spark
        self.lndg_path = lndg_path
        self.chkpt_path = chkpt_path
        self.target_catalog = target_catalog
        self.target_schema = target_schema
        self.target_table = target_table
        self.target_full_path = target_full_path


    def read_write_stream_from_s3(self):
        """
        Main class method. Takes in the files from landing zone, stream reads the file, processes the dataframe and writes to a target table
        """
        try:
            print("1. following files are being read from landing bucket {}".format(self.lndg_path))
            stream_df = (self.spark
                         .readStream
                         .format("cloudFiles")
                         .option("cloudFiles.format", "csv")
                         .option("cloudFiles.schemaLocation", schema_track_bucket)
                         .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                         .option("cloudFiles.maxFilesPerTrigger", 100000)
                         .option("cloudFiles.inferColumnTypes", "true")
                         .option("rescuedDataColumn", "_rescued_data")
                         .option("header", "true")
                         .load(self.lndg_path))
            print("2.  The file has been successfully read from the landing bucket {}".format(self.lndg_path))
            print("3.  Audit columns are about to be written to the dataframe")
            audit_df = (stream_df
                        .withColumn("cdl_insert_date",current_timestamp())
                        .withColumn("cdl_insert_by",F.lit(job_id))
                        .withColumn("cdl_update_date",current_timestamp())
                        .withColumn("cdl_update_by",F.lit(job_id))
                        .withColumn("cdl_iud_flag", lit("append"))
                        .withColumn("cdl_insert_run_id", F.lit(run_id))
                        .withColumn("cdl_update_run_id",F.lit(run_id))
                        .withColumn("file_name", col("_metadata.file_name"))
                        )
            print("4. Stream read dataframe along with audit columns are being written into Delta Table {}".format(self.target_full_path))
            stream_write_df = (audit_df
                               .writeStream
                               .option("checkpointLocation", self.chkpt_path)
                               .outputMode("append")
                               .trigger(availableNow=True)
                               .table(self.target_full_path))
            print("5.Successfully written into Delta Table {}".format(self.target_full_path))
            return stream_write_df
        except Exception as e:
            print(f"Error reading and files from landing zone: {self.lndg_path}")   

# COMMAND ----------

if __name__ == "__main__":
    read_write_stream = flat_file_loader(spark,lndg_bucket,chkpt_bucket,target_catalog,target_schema,target_table,target_full_path)
    df = read_write_stream.read_write_stream_from_s3()
