# Databricks notebook source
"""
Script_name:batch_ingestion_pattern.py
Workstream_name:General workstream--can be adapted by any team for batch ingesting files. In this particular example, CSVs are read from a raw/lndg folder, written as Delta table, subsequently, the raw file is moved into archival folder for audit and compliance purposes. 
Created by:
Created Date:12/16/2025
Modified by:
Modified Date:
Purpose:General workstream--can be adapted by any team for reading flat files into delta tables (encrypted and decrypted), subsequently loading into archival folder. 
Output: Creates  Tables as per user requirements and inputs. 
"""

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### source/target parameters from Job Parameters

# COMMAND ----------

env = dbutils.widgets.get("env")
catalog_without_env = dbutils.widgets.get("catalog_without_env")
target_catalog = catalog_without_env+env
target_schema = dbutils.widgets.get("target_schema")
slvr_schema = dbutils.widgets.get("slvr_schema")
gold_schema = dbutils.widgets.get("gold_schema")
target_table = dbutils.widgets.get("target_table")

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

input_file_format = dbutils.widgets.get("input_file_format")
output_file_format = dbutils.widgets.get("output_file_format")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Establishing landing, checkpoint (needed for structured streaming), and archival bucket

# COMMAND ----------

lndg_path = dbutils.widgets.get("base_lndg_path")
arch_path = dbutils.widgets.get("base_arch_path")
base_folder = dbutils.widgets.get("base_folder")
print(lndg_path)
print(arch_path)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### full file paths where from the files are read and to where the files are moved. 

# COMMAND ----------

# lndg_bucket = lndg_path+base_folder
# arch_bucket = arch_path+base_folder
# print(lndg_bucket)
# print(arch_bucket)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### destination targets full paths

# COMMAND ----------

full_target_table = f"{target_catalog}.{target_schema}.{target_table}"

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

# MAGIC %md
# MAGIC
# MAGIC #### file options

# COMMAND ----------

csv_options = {
    "header": "true",       
    "inferSchema": "true",  
    "delimiter": ","}

json_options = {
    "multiline": "true"}

text_options = {"wholetext":"false",
                "lineSep":"\r\n"}

# COMMAND ----------

class flat_file_delta:
    def __init__(self,
                 spark,
                 input_file_format,
                 lndg_path,
                 arch_path,
                 full_target_table
                 ):
        self.spark = spark
        self.input_file_format = input_file_format
        self.lndg_path = lndg_path
        self.arch_path = arch_path
        self.full_target_table = full_target_table
        

    def read_flat_file(self):
        """
        Main class method. Takes in the files from landing zone, batch reads the file, processes the dataframe and writes to two different target table (deidentified and identified)
        """
        print("2. following files are within landing path {}".format(self.lndg_path))

        try:
            read_df = (self.spark.read
                           .format(self.input_file_format)
                           .option("header", "true")
                           .option("multiline","true")
                           .load("/Volumes/master_client_profile_dev/file_folder/raw_mcp_folder/")
                           )      
            print("3. The file is being read from landing zone {}".format(self.lndg_path))
            return read_df
        except Exception as e:
            print(f"Error reading files from landing zone: {self.lndg_path}")


    def add_cdl_audit_columns(self,df, job_id, run_id):
        try:
            # run_id = run_id
            # job_id = job_id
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
        except Exception as e:
            raise

    def write_target_table(self,df):
        print("10. The dataframe {} is being written as Delta table".format(df))
        try:
            (df
             .write
             .format(output_file_format)
             .option("mergeSchema", "true")
             .mode("append")
             .saveAsTable(self.full_target_table)
             )
            print("Encrypted table is been written to the following Delta table {}".format(self.full_target_table))
        except Exception as e:
            print("11. The following file could not be written as Delta table".format(input_file_name))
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
    read_write_delta = flat_file_delta(spark,lndg_path,arch_path,input_file_format,full_target_table)
    read_df = read_write_delta.read_flat_file()
    audit_df = read_write_delta.add_cdl_audit_columns(read_df,run_id,job_id)
    write_table = read_write_delta.write_arget_table(audit_df)
    copy_files = read_write_delta.cp_src_files()
    remove_files = read_write_delta.rm_rf_src_files()
