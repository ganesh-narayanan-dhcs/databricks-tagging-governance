# Databricks notebook source
scope = dbutils.widgets.get("scope")
driver = dbutils.widgets.get("driver")

# COMMAND ----------

from pyspark.sql.functions import current_timestamp,col,lit
from pyspark.sql import functions as F
import sys 

# COMMAND ----------

jdbc_url = dbutils.secrets.get(scope, "jdbc_url")
jdbc_user = dbutils.secrets.get(scope, "jdbc_user")
jdbc_password = dbutils.secrets.get(scope, "jdbc_password")

# COMMAND ----------

job_id = dbutils.widgets.get("job_id")
run_id = dbutils.widgets.get("run_id")
postgres_schema = dbutils.widgets.get("postgres_schema")
table_name = dbutils.widgets.get("table_name")
jdbc_driver = dbutils.widgets.get("driver")
output_file_format = dbutils.widgets.get("output_file_format")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### final destinations

# COMMAND ----------

catalog_without_env = dbutils.widgets.get("catalog_without_env")
env = dbutils.widgets.get("env")
catalog = catalog_without_env+env
target_schema = dbutils.widgets.get("target_schema")
target_tbl_name = postgres_schema+"_"+table_name
target_full_path = f"""{catalog}.{target_schema}.{target_tbl_name} """

# COMMAND ----------

# def db_connection(scope,)

# COMMAND ----------

class db_connection:
    def __init__(self,
                 spark,
                 jdbc_user,
                 jdbc_url,
                 jdbc_password,
                 jdbc_driver,
                 postgres_schema,
                 table_name,
                 target_full_path
                 ):
        self.spark = spark
        self.jdbc_url = jdbc_url
        self.jdbc_user = jdbc_user
        self.jdbc_password = jdbc_password
        self.postgres_schema = postgres_schema
        self.table_name = table_name
        self.jdbc_driver = jdbc_driver
        self.target_full_path = target_full_path
    

    def postgres_connection(self):
        """
        Main class method. Takes in the JDBC connection strings, and processes the dataframe. 
        """
        try:
            print("1. PostgreSQL connection is being made to the RDS instance")
            sql_query = f"""
            (
                SELECT * FROM {self.postgres_schema}.{self.table_name} LIMIT 1000
                ) AS postgres_tbl
                """
            database_df = (self.spark
                           .read
                           .format("jdbc")
                           .option("url", self.jdbc_url)
                           .option("dbtable", sql_query)
                           .option("user", self.jdbc_user)
                           .option("password", self.jdbc_password)
                           .option("fetchsize", "10000")
                           .load()
                           )
            print("2.  Successful connection has been made to the postgreSQL database")
            return database_df
        except Exception as e:
            print("3. Connection could not be made to the database") 
             
            

    def add_cdl_columns(self,df,run_id,job_id):
        """
        Adding CDL columns to the dataframe
        """
        try:
            print("4.  Adding audit columns to the dataframe")
            audit_df = (df
                        .withColumn("cdl_insert_date",current_timestamp())
                        .withColumn("cdl_insert_by",F.lit(job_id))
                        .withColumn("cdl_update_date",current_timestamp())
                        .withColumn("cdl_update_by",F.lit(job_id))
                        .withColumn("cdl_iud_flag", lit("append"))
                        .withColumn("cdl_insert_run_id", F.lit(run_id))
                        .withColumn("cdl_update_run_id",F.lit(run_id))
                        )
            return audit_df
        except Exception as e:
            print("5.  Audit columns could not be added to the dataframe")



    def write_db_table(self,df):
        """
        Writing the dataframe to Delta table
        """
        try:
            print("5.   Writing dataframe as delta table")
            (df
             .write
             .format(output_file_format)
             .option("mergeSchema", "true")
             .mode("overwrite")
             .saveAsTable(self.target_full_path)
             )
            print("table is been written to the following Delta table {}".format(self.target_full_path))
        except Exception as e:
            print("13. The following file could not be written as table".format(output_file_format))
            print(e)
            


        

# COMMAND ----------

if __name__ == "__main__":
    read_write_delta = db_connection(spark,jdbc_user,jdbc_url,jdbc_password,jdbc_driver,postgres_schema,table_name,target_full_path)
    read_df = read_write_delta.postgres_connection()
    audit_df = read_write_delta.add_cdl_columns(read_df,run_id,job_id)
    read_write_delta.write_db_table(audit_df)
    
