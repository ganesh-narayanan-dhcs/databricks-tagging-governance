# Databricks notebook source
"""
Script_name:slvr_transformation_master_client_profile_vital_statistics.py
Workstream_name:Vital Statistics--Silver transformation from bronze vital statistics Delta table. 
Created by:Ganesh Narayanan
Created Date:12/26/2025
Modified by:
Modified Date:
Purpose: Pipe transformation logic (expansion from one column)
Output: Creates  Delta Table as per user requirements and inputs. 
"""

# COMMAND ----------

# MAGIC %sql 
# MAGIC SET spark.sql.ansi.enabled = false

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

brnz_cols = ["value","file_name"]
filter_col = brnz_cols[0]
rows_removal = "HD"
split_col = split(col(filter_col), r"\|")
new_columns = ["aka_cin","final_cod_dt","pre_cod_icd10_cd","imm_cod","final_cod_icd10_cd","death_dt","age_dd","age_hh","edu_highest_degree_cd","edu_highest_degree_nchs_cd",
"age_mm","death_facility_place_cd","death_in_hosp_cd","death_out_hosp_cd","father_last_name","mother_last_name","age_min",
"age_yyyy","birth_dt","dec_res_city_cd","dec_res_city_text","dec_res_cntry_cd","dec_res_cnty_city_st_nchs_cd","dec_res_cnty_nchs_cd","dec_res_cnty_nchs_final_cd",
"dec_res_cnty_province_text","dec_res_cnty_text","dec_res_st_frgn_cntry_text","dec_res_st_province_cd","dec_res_street_name",
"dec_res_street_nbr","dec_res_zip_cd_4","dec_res_zip_cd_5","first_name","gender_cd","last_name","middle_name","name_trunc_cd",
"ssn","death_cert_proc_mth","death_manner_cd"]
str_to_date_cols =["final_cod_dt","death_dt","birth_dt"]

# COMMAND ----------

# source_catalog = "master_client_profile_dev."
# source_schema = "bronze."
# source_table = "vital_statistics"
# target_catalog = "master_client_profile_dev."
# target_schema = "silver."
# target_table = "vital_statistics"

# COMMAND ----------

# dbutils.widgets.text("job_id","1000052")
# dbutils.widgets.text("run_id","1000034")
# dbutils.widgets.text("output_file_format","delta")


# COMMAND ----------

job_id = dbutils.widgets.get("job_id")
run_id = dbutils.widgets.get("run_id")
output_file_format = dbutils.widgets.get("output_file_format")

source_catalog_no_env = dbutils.widgets.get("source_catalog")
env = dbutils.widgets.get("env")
source_catalog = source_catalog_no_env + env
source_schema = dbutils.widgets.get("source_schema")
source_table = dbutils.widgets.get("source_table")

target_catalog_no_env = dbutils.widgets.get("target_catalog")
target_catalog = target_catalog_no_env + env
target_schema = dbutils.widgets.get("target_schema")
target_table = dbutils.widgets.get("target_table")
full_target_table = f"""{target_catalog}.{target_schema}.{target_table}"""
full_target_table

# COMMAND ----------

class silver_vital_statistics:
    def __init__(self,
                 spark,
                 source_catalog,
                 source_schema,
                 source_table,
                 target_catalog,
                 target_schema,
                 target_table,
                 split_col,
                 full_target_table
                 ):
        self.spark = spark
        self.source_catalog = source_catalog
        self.source_schema = source_schema
        self.source_table = source_table
        self.target_catalog = target_catalog
        self.target_schema = target_schema
        self.target_table = target_table
        self.split_col = split_col
        self.full_source_table = f"{self.source_catalog}.{self.source_schema}.{self.source_table}"

    def ingest_brnz_table(self): 
        try:
            print("1. Reading the bronze table {}".format(table))
            delta_df = (spark
                        .read
                        .table(f"{self.source_catalog}.{self.source_schema}.{self.source_table}")
                        )
            return delta_df
            print("2. Delta table {} was successfully read".format(self.full_source_table))
        except Exception as e:
            print("3. The Delta table was not able to be read {}".format(table))

    def table_cleanup(self,df):
        try:
            df = (df
                  .select(*brnz_cols)
                  .filter(~col(filter_col)
                          .startswith(rows_removal)
                          )
                  )
            return df
        except Exception as e:
            print("4. unable to clean the dataframe")


    def pipe_explode(self,df):
        try:
            for index, new_col in enumerate(new_columns):
                print("5. value column is exploded into various new columns {}".format(new_col))
                df = df.withColumn(new_col, split_col.getItem(index))
                print("6. new columns {} at index {} have been added to the dataframe".format(new_col,index))
            return df
        except Exception as e:
            print("7. Columns could not be expanded")


    def str_to_hyphen(self,df):
        try:
            for column in str_to_date_cols:
                print("8. converting string columns to date columns {}".format(column))
                df = (df
                      .withColumn(column+"_modified", F.regexp_replace(F.col(column),r"(\d{4})(\d{2})(\d{2})", r"$1-$2-$3"))
                      )
                print("9. string column {} has been successfully added with hyphens".format(column))
            return df
        except Exception as e:
            print("10. string columns could not be added with hyphens {}".format(column))


    def hyphen_to_time(self,df):
        try:
            for column in str_to_date_cols:
                print("10. converting string columns to date columns {}".format(column))
                df = (df
                      .withColumn(column+"_converted",to_date(col(column+"_modified"), "yyyy-MM-dd"))
                      .drop(column)
                      .withColumnRenamed(column+"_converted", column)
                      .drop(column+"_modified")
                      )
                print("11. string column {} has been converted to date columns".format(column))
            return df
        except Exception as e:
            print("12. string columns could not be converted to date columns {}".format(column))

    
    def add_cdl_audit_columns(self,df, job_id, run_id):
        try:
            run_id = run_id
            job_id = job_id
            print("10. Adding Audit Columns to the read Dataframe")
            return (df
                    .withColumn("cdl_insert_date",current_timestamp())
                    .withColumn("cdl_insert_by",F.lit(job_id))
                    .withColumn("cdl_update_date",current_timestamp())
                    .withColumn("cdl_update_by",F.lit(job_id))
                    .withColumn("cdl_iud_flag", lit("append"))
                    .withColumn("cdl_insert_run_id", F.lit(run_id))
                    .withColumn("cdl_update_run_id",F.lit(run_id))
                    )
            print("11. Audit columns have been successfully added to the dataframe")
        except Exception as e:
            raise
 
    def write_target_table(self,df):
        print("7. The dataframe {} is being written as Delta table".format(df))
        try:
            (df
             .write
             .format("delta")
             .option("overwriteSchema", "true")
             .mode("overwrite")
             .saveAsTable(full_target_table)
             )
            print("dataframe is been written to the following Delta table {}".format(full_target_table))
        except Exception as e:
            print("13. The following file could not be written as Delta table".format(input_file_name))
            print(e)   

# COMMAND ----------

if __name__ == "__main__":
    read_write_delta = silver_vital_statistics(spark,source_catalog,source_schema,source_table,target_catalog,target_schema,target_table,split_col,full_target_table)
    read_df = read_write_delta.ingest_brnz_table()
    clean_df = read_write_delta.table_cleanup(read_df)
    expanded_col_df = read_write_delta.pipe_explode(clean_df)
    str_to_hyphen_df = read_write_delta.str_to_hyphen(expanded_col_df)
    hyphen_to_time_df = read_write_delta.hyphen_to_time(str_to_hyphen_df)
    audit_df = read_write_delta.add_cdl_audit_columns(hyphen_to_time_df, job_id,run_id)
    write_table = read_write_delta.write_target_table(audit_df)
