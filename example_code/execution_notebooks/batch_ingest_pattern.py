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

# COMMAND ----------

lndg_bucket = mcp_dynamic_config_dict["base_lndg_path"]+"person_data/"
chkpt_bucket = mcp_dynamic_config_dict["base_chkpt_path"]+"person_data/"
arch_bucket = mcp_dynamic_config_dict["base_arch_path"]+"person_data/"

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Establishing catalog, schemas, and destination tables

# COMMAND ----------

catalog = mcp_dynamic_config_dict["catalog"]
encrypted_schema = mcp_dynamic_config_dict["brnz_encrypted_schema"]
decrypted_schema = mcp_dynamic_config_dict["brnz_decrypted_schema"]

# COMMAND ----------

encrypted_target_table = "encrypted_batch_person_data"
decrypted_target_table = "decrypted_batch_person_data"

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Uncomment the line below for manual testing purpose (not as a job)

# COMMAND ----------

job_id = 100002
run_id = 100001

# COMMAND ----------

# MAGIC %md
# MAGIC #### while run as a job, the job_id and run_id needs to be pulled at the time of execution.

# COMMAND ----------

# job_id = dbutils.widgets.get("job_id")
# run_id = dbutils.widgets.get("run_id")

# COMMAND ----------

class flat_file_delta:
    def __init__(self,
                 spark,
                 lndg_path,
                 chkpt_path,
                 arch_path,
                 catalog,
                 encrypted_schema,
                 decrypted_schema,
                 encrypted_target_table,
                 decrypted_target_table, 
                 cols_to_encrypt,
                 cols_to_decrypt,
                 encryption_udf,
                 decryption_udf
                 ):
        self.spark = spark
        self.lndg_path = lndg_bucket
        self.chkpt_path = chkpt_bucket
        self.arch_path = arch_bucket
        self.catalog = catalog
        self.encrypted_schema = encrypted_schema
        self.decrypted_schema = decrypted_schema
        self.cols_to_encrypt = cols_to_encrypt
        self.cols_to_decrypt = cols_to_decrypt
        self.encryption_udf = encryption_udf
        self.decryption_udf = decryption_udf
        self.encrypted_target_table = encrypted_target_table
        self.decrypted_target_table = decrypted_target_table
        self.encrypted_target_full_path = f"{self.catalog}{self.encrypted_schema}{self.encrypted_target_table}"
        self.decrypted_target_full_path = f"{self.catalog}{self.decrypted_schema}{self.decrypted_target_table}"

    
    def get_run_id(self):
        try:
            print("1. trying to get job ID and run ID")
            job_context = dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson()
            context = json.loads(job_context)
            job_id_obj = context.get("jobId",{})
            job_id = job_id_obj.get("jobId","manual_job") if job_id_obj else "manual_job"
            run_id_obj = job_context.get("runId",{})
            run_id = run_id_obj.get("runId","manual_run") if run_id_obj else "manual_run"
            return job_id,run_id
        except Exception as e:
            print(f"Error getting job ID and run ID: {e}")
            return "manual_job","manual_run"
        

    def read_csv_file(self):
        """
        Main class method. Takes in the files from landing zone, batch reads the file, processes the dataframe and writes to two different target table (deidentified and identified)
        """
        print("2. following files are within landing bucket {}".format(self.lndg_path))

        try:
            read_df = (self.spark.read
                           .format(input_file_format)
                           .option("header", "true")
                           .option("multiline","true")
                           .load(self.lndg_path)
                           )
            print("3. The file is being read from landing zone {}".format(self.lndg_path))
            return read_df
        except Exception as e:
            print(f"Error reading files from landing zone: {self.lndg_path}")


    def add_cdl_audit_columns(self,df, job_id, run_id):
        try:
            run_id = run_id
            job_id = job_id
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



    def encrypting_columns(self,df):
        print("4. Encrypting columns to be written to Delta table {}". format(self.encrypted_target_table))
        try:
            for column in self.cols_to_encrypt:
                df = (df
                      .withColumn("encrypted_"+column, self.encryption_udf(col(column)))
                      .drop(column)
                      )
                print("5. The following column {} has been successfully encrypted".format(column))
            return df
        except Exception as e: 
            print("6. Unable to encrypt the required columns")


    def decrypting_columns(self,df):
        print("7. decrypting columns to be written to Delta table {}". format(self.decrypted_target_table))
        try:
            for encrypt_column, decrypt_column in zip(cols_to_encrypt, cols_to_decrypt):
                print (encrypt_column, decrypt_column)
                df = (df
                      .withColumn(encrypt_column, self.decryption_udf(col(decrypt_column))
                                  )
                      .drop(decrypt_column)
                      )
                print("8. The following column {} has been successfully derived from encrypted column {}".format(encrypt_column,decrypt_column))
            return df
        except Exception as e: 
            print("9. Unable to encrypt the required columns")

    def write_encrypted_target_table(self,df):
        print("10. The dataframe {} is being written as Delta table".format(df))
        try:
            (df
             .write
             .format(output_file_format)
             .option("mergeSchema", "true")
             .mode("append")
             .saveAsTable(self.encrypted_target_full_path)
             )
            print("Encrypted table is been written to the following Delta table {}".format(self.encrypted_target_full_path))
        except Exception as e:
            print("11. The following file could not be written as Delta table".format(input_file_name))
            print(e)


    def write_decrypted_target_table(self,df):
        print("12. The dataframe {} is being written as Delta table".format(df))
        try:
            (df
             .write
             .format(output_file_format)
             .option("mergeSchema", "true")
             .mode("append")
             .saveAsTable(self.decrypted_target_full_path)
             )
            print("decrypted table is been written to the following Delta table {}".format(self.decrypted_target_full_path))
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
    read_write_delta = flat_file_delta(spark,lndg_bucket,chkpt_bucket,arch_bucket,catalog,encrypted_schema,decrypted_schema,encrypted_target_table,decrypted_target_table,cols_to_encrypt,cols_to_decrypt,encryption_udf, decryption_udf)
    read_df = read_write_delta.read_csv_file()
    audit_df = read_write_delta.add_cdl_audit_columns(read_df,run_id,job_id)
    encrypting_df = read_write_delta.encrypting_columns(audit_df)
    read_write_delta.write_encrypted_target_table(encrypting_df)
    decrypting_df = read_write_delta.decrypting_columns(encrypting_df)
    decrypted_table = read_write_delta.write_decrypted_target_table(decrypting_df)
    copy_files = read_write_delta.cp_src_files()
    remove_files = read_write_delta.rm_rf_src_files()

# COMMAND ----------

# %sql

# DROP TABLE IF EXISTS ganesh_sandbox.bronze_encrypted.encrypted_person_data;

# DROP TABLE IF EXISTS ganesh_sandbox.bronze_decrypted.decrypted_person_data
