# Databricks notebook source
"""
Script_name:source_to_target_mapping.py
Workstream_name:General workstream--can be adapted by any team for their needs to create source-to-target-mappings of a data table (Delta). Captures end-to-end lineage, which when combined with datatype, completes the sttm. 
Note: At a column level, this script does not provide transformation logic, but can be retrieved in Technical Lineage capability of Collibra DIP
Created by: Ganesh Narayanan, Ph.D. 
Created Date:12/16/2025
Modified by:
Modified Date:
Purpose:General workstream--can be adapted by any team for developing STTM. 
Output: Creates  Delta Tables providing STTM information. In addition, can be utilized to download the STTM as a file within a volume.  
"""

# COMMAND ----------

from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql import functions as F
time_format="%Y%m%d_%H%M%S"
current_timestamp = datetime.now().strftime(time_format)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### volune directory where STTM is written to

# COMMAND ----------

job_id = dbutils.widgets.get("job_id")
run_id = dbutils.widgets.get("run_id")
catalog_without_env = dbutils.widgets.get("catalog_without_env")
env = dbutils.widgets.get("env")
catalog = catalog_without_env+env
schema = dbutils.widgets.get("schema")
table_name = dbutils.widgets.get("table_name")
source_to_target_table = f"""{catalog}.{schema}.{table_name}"""


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### importing job parameters

# COMMAND ----------

sttm_path = f"""/Volumes/demo_catalog_prod/gold/source_to_target_mapping/"""
table_dir = sttm_path+table_name
full_file_name = table_dir+"/"+table_name+"_"+current_timestamp+".csv"

# COMMAND ----------

source_catalog = ["demo_catalog_prod","bht_datamesh_foreign_catalog"]
target_catalog = "demo_catalog_prod"
target_schema = ['bronze',"silver","gold"]
target_table = "ji_screening_hist"

# COMMAND ----------

def sttm_metadata(source_catalog, target_catalog, target_schema, target_table):
  def to_sql_in_list(values):
    return ", ".join(f"'{v}'" for v in values)

  query = f"""
    SELECT DISTINCT
    tbl_lin.source_table_catalog,
    tbl_lin.source_table_schema,
    tbl_lin.source_table_name,
    tbl_lin.target_table_catalog,
    tbl_lin.target_table_schema,
    tbl_lin.target_table_name,
    col_lin.target_column_name,
    cols.data_type
    FROM system.access.table_lineage tbl_lin
    INNER JOIN system.access.column_lineage col_lin
      ON tbl_lin.target_table_catalog = col_lin.target_table_catalog
      AND tbl_lin.target_table_schema = col_lin.target_table_schema
      AND tbl_lin.target_table_name = col_lin.target_table_name
    INNER JOIN system.information_schema.columns cols
      ON col_lin.target_table_catalog = cols.table_catalog
      AND col_lin.target_table_schema = cols.table_schema
      AND col_lin.target_table_name = cols.table_name
      AND col_lin.target_column_name = cols.column_name
    WHERE tbl_lin.source_table_catalog IN ({to_sql_in_list(source_catalog)})
      AND tbl_lin.target_table_catalog = '{target_catalog}'
      AND tbl_lin.target_table_schema IN ({to_sql_in_list(target_schema)})
      AND tbl_lin.target_table_name = '{target_table}'
    ORDER BY source_table_catalog, source_table_schema
    """

  print(query)

  metadata_df = spark.sql(query)
  return metadata_df

# COMMAND ----------

def add_cdl_audit_columns(df, job_id, run_id):
    try:
        if df.count() > 0:
            audit_df = (df
                        .withColumn("cdl_insert_date",F.current_timestamp())
                        .withColumn("cdl_insert_by",F.lit(job_id))
                        .withColumn("cdl_update_date",F.current_timestamp())
                        .withColumn("cdl_update_by",F.lit(job_id))
                        .withColumn("cdl_iud_flag", F.lit("append"))
                        .withColumn("cdl_insert_run_id", F.lit(run_id))
                        .withColumn("cdl_update_run_id",F.lit(run_id))
                        )
            return audit_df
        else:
            print("Empty source dataframe detected. Skipping audit column addition and return an empty dataframe")
            return spark.createDataFrame([], StructType([]))
    except Exception as e:
        print(e)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Writing source_to_target_mapping to Volume as CSV

# COMMAND ----------

def write_csv_to_volume(df):
    try:
        print("2. converting pyspark dataframe (audit_df) into Pandas dataframe before writing the pandas dataframe to volume")
        pandas_df = df.toPandas()
        print("3. conversion to pandas dataframe successful")
        pandas_df.to_csv(full_file_name,index=False, header=True, encoding="utf-8")
        print("4 . conversion to CSV in volumes successful")
    except Exception as e:
        print(e)


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Writing source to target mapping dataframe as Delta table (to surface it to Collibra DI)

# COMMAND ----------

def write_to_delta_table (df,target_table):
    try:
        print("5. writing the audit dataframe to delta table")
        delta_df = (audit_df
                    .write
                    .format("delta")
                    .mode("overwrite") 
                    .saveAsTable(target_table)
                    )
        print("6 . Writing to Delta table is successful")
    except Exception as e:
        print(e)



# COMMAND ----------

metadata_df = sttm_metadata(source_catalog, target_catalog, target_schema, target_table)
audit_df = add_cdl_audit_columns(metadata_df, job_id=job_id, run_id=run_id)
write_csv_to_volume(audit_df)
write_to_delta_table (audit_df,source_to_target_table)
