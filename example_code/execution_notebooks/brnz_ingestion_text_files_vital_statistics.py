# Databricks notebook source
"""
Script_name:brnz_ingestion_text_files_vital_statistics.py
Workstream_name:Vital Statistics--can be adapted by any team for batch ingesting files. In this particular example, Text files are read from a raw/lndg folder, written as Delta table, and original files are moved to an archival folder. 
Created by:Ganesh Narayanan
Created Date:12/26/2025
Modified by:
Modified Date:
Purpose:Text files are available in S3 or Volumes for ingestion. 
Output: Creates  Delta Tables as per user requirements and inputs. A prior step involves using Helper function to create Delta tables with appropriate columns
"""

# COMMAND ----------

# MAGIC %run ../config/env

# COMMAND ----------

# MAGIC %run ../config/master_client_profile_static_config

# COMMAND ----------

# MAGIC %run ../config/master_client_profile_dynamic_config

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

# MAGIC %md
# MAGIC
# MAGIC #### Establishing desired input file format (text in the example) and output file format (Delta)
# MAGIC #### In Jobs or pipelines, they will be sent as variables. 

# COMMAND ----------

# input_file_format = mcp_static_config["file_types"][5]
# output_file_format = mcp_static_config["file_types"][6]

# COMMAND ----------

# dbutils.widgets.text("input_file_format","text")
# dbutils.widgets.text("output_file_format","delta")

# COMMAND ----------

input_file_format= dbutils.widgets.get("input_file_format")
output_file_format = dbutils.widgets.get("output_file_format")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Establishing landing, archival buckets
# MAGIC #### Archival bucket is needed for batch ingestion

# COMMAND ----------

lndg_bucket = mcp_dynamic_config_dict["base_lndg_path"]+"VSTATS/"
arch_bucket = mcp_dynamic_config_dict["base_arch_path"]+"VSTATS/"

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### while run as a job, fetch the jobID,runID,base_catalog,schema, table from Job parameters. So comment out the following cell with arbitrary assigned values

# COMMAND ----------

# dbutils.widgets.text('job_id', "1000032", "Job_ID")
# dbutils.widgets.text("run_id","100054","Run_ID")
# dbutils.widgets.text("base_catalog","master_client_profile_","base_catalog")
# dbutils.widgets.text("bronze.","schema","schema")
# dbutils.widgets.text("target_table","vital_statistics","target_table")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### while run as a job, fetch the jobID and runID from Job parameters. Uncomment the following cell

# COMMAND ----------

dbutils.widgets.text("bronze_schema","bronze")

# COMMAND ----------

job_id = dbutils.widgets.get("job_id")
run_id = dbutils.widgets.get("run_id")
base_catalog = dbutils.widgets.get("base_catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
target_table = dbutils.widgets.get("target_table")


# COMMAND ----------

catalog = f"{base_catalog}{env}"

# COMMAND ----------

class flat_file_delta:
    def __init__(self,
                 spark,
                 lndg_path,
                 arch_path,
                 catalog,
                 bronze_schema,
                 target_table
                 ):
        self.spark = spark
        self.lndg_path = lndg_bucket
        self.arch_path = arch_bucket
        self.catalog = catalog
        self.bronze_schema = bronze_schema
        self.target_table = target_table
        self.full_target_table = f"{self.catalog}.{self.bronze_schema}.{self.target_table}"
        

    def read_txt_file(self):
        """
        Main class method. Takes in the files from landing zone, batch reads the file, processes the dataframe and writes to two different target table (deidentified and identified)
        """
        print("2. following files are within landing bucket {}".format(self.lndg_path))

        try:
            read_df = (spark
               .read
               .format(input_file_format)
               .option("header", "true")
               .option("multiline","true")
               .load(self.lndg_path)
               )
            print("3. The file is being read from landing zone {}".format(self.lndg_path))
            return read_df
        except Exception as e:
            print("4. The following file could not be read from following landing zone".format(self.lndg_path))
            print(e)


    def add_cdl_audit_columns(self,df, job_id, run_id):
        try:
            run_id = run_id
            job_id = job_id
            print("5. Adding Audit Columns to the read Dataframe")
            return (df
                    .withColumn("cdl_insert_date",current_timestamp())
                    .withColumn("cdl_insert_by",F.lit(job_id))
                    .withColumn("cdl_update_date",current_timestamp())
                    .withColumn("cdl_update_by",F.lit(job_id))
                    .withColumn("cdl_iud_flag", lit("append"))
                    .withColumn("cdl_insert_run_id", F.lit(run_id))
                    .withColumn("cdl_update_run_id",F.lit(run_id))
                    .withColumn("file_name", col("_metadata.file_name"))
                    )
            print("6. Audit columns have been successfully added to the dataframe")
        except Exception as e:
            raise
 
    def write_target_table(self,df):
        print("7. The dataframe {} is being written as Delta table".format(df))
        try:
            (df
             .write
             .format(output_file_format)
             .option("mergeSchema", "true")
             .mode("append")
             .saveAsTable(self.full_target_table)
             )
            print("dataframe is been written to the following Delta table {}".format(self.full_target_table))
        except Exception as e:
            print("13. The following file could not be written as Delta table".format(input_file_name))
            print(e)


    def cp_src_files(self):
        try:
            return dbutils.fs.cp(self.lndg_path, self.arch_path, recurse=True)
        except Exception as e:
            print("14. The files present in {} landing bucket could not be copied".format(self.lndg_path))


    def rm_rf_src_files(self):
        try:
            for file in dbutils.fs.ls(self.lndg_path):
                dbutils.fs.rm(file[0], True)
            print("15. All files present in {} landing bucket has been removed".format(self.lndg_path))
        except Exception as e:
            print("16. Files could not be removed from landing bucket".format(self.lndg_path))

# COMMAND ----------

if __name__ == "__main__":
    read_write_delta = flat_file_delta(spark,lndg_bucket,arch_bucket,catalog,bronze_schema,target_table)
    read_df = read_write_delta.read_txt_file()
    audit_df = read_write_delta.add_cdl_audit_columns(read_df,run_id,job_id)
    read_write_delta.write_target_table(audit_df)
    copy_files = read_write_delta.cp_src_files()
    remove_files = read_write_delta.rm_rf_src_files()
