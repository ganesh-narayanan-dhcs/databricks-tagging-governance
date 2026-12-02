# Databricks notebook source
"""
Script_name:create_table_pii_classification.py
Workstream_name:General workstream--can be adapted by any team for creating managed Tables with pii/phi classifications (tagging). With slight changes in script, can be adapted for external Tables as well. 
Created by: Ganesh Narayanan, Ph.D. 
Created Date:02/14/2026
Modified by:
Modified Date:
Purpose:General workstream--can be adapted by any team for creating managed Unity Catalog (UC) Table objects- as required in all four environments (need to run separately in each environment)
Output: Creates  Tables as per user requirements and inputs. 
"""

# COMMAND ----------

import sys

# COMMAND ----------

from databricks.sdk import WorkspaceClient
w = WorkspaceClient()

# COMMAND ----------

class UCObjectCreator:
    def __init__(self,spark,catalog,schema,table):
        self.spark = spark
        self.catalog = catalog
        self.schema = schema
        self.table = table


    def create_managed_table_tags(self, table_comment,table_schema,table_tags):
        """
        Main class method. Upon tenant demands, managed table can be created with a predefined schema (columns with data types) provided they dont exist already. In addition, use this helper function for creating managed tables, not extrernal tables. Also, this function requires explicit mention of tags that need to be applied on specific columnns as dictionary. 
        https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-table-using
        """
        try:
            if self.spark.catalog.tableExists(f"{self.catalog}.{self.schema}.{self.table}"):
                for col, tag_classification in column_tags.items():
                    for key, value in tag_classification.items():
                        set_tags = f"""SET TAG ON COLUMN {self.catalog}.{self.schema}.{self.table}.{col} {key} = {value}"""
                        spark.sql(set_tags)
                        print("following tags with key {} and value {} have been succesfully to the following column {}".format(key,value,col))
            else:
                spark.sql(f"USE CATALOG {self.catalog}")
                spark.sql(f"USE SCHEMA {self.schema}")
                sql_query = f"""CREATE TABLE IF NOT EXISTS {self.catalog}.{self.schema}.{self.table} ({table_schema})"""
                spark.sql(sql_query)
                for col, tag_classification in column_tags.items():
                    for key, value in tag_classification.items():
                        set_tags = f"""SET TAG ON COLUMN {self.catalog}.{self.schema}.{self.table}.{col} {key} = {value}"""
                        spark.sql(set_tags)
                        print("following tags with key {} and value {} have been succesfully to the following column {}".format(key,value,col))
        except RuntimeError as e:
            print("Error creating a table {}".format(self.table))
            print(e) 
            sys.exit(1)


    def unset_tags(self, table_comment,table_schema,table_tags):
        """
        Main class method. Upon tenant demands, preset tags can be removed on a specific table. Databricks does not support "altering" existing tags. Instead, existing tags needs to be "unset" before "set" again. 
        """
        try:
            for col, tag_classification in table_tags.items():
                for key,value in tag_classification.items():
                    set_tags = f"""UNSET TAG ON COLUMN {self.catalog}.{self.schema}.{self.table}.{col} {key}"""
                    spark.sql(set_tags)
                    print("following tags have been succesfully removed from the following column {}".format(col))
        except RuntimeError as e:
            print("Error removing tag on column {}".format(col))
            print(e) 
            sys.exit(1)


    def masking_function (self,masking_fn):
        """
        Main class method. Upon tenant demands, masking functions can be created to mask sensitive data based on function. For example, string can be masked with (asterisks). Please note: simple asterisk cannot be used to mask non-string data types (ex: date). for those cases, appropriate functions needed to be created in this stage. 
        masking_fn is a string that is the name of the masking function-explicitly mentioned in the execution notebook. 
        """
        try:
            masking_sql_query = f"""CREATE FUNCTION IF NOT EXISTS {self.catalog}.default.{masking_fn}(value STRING)
            RETURNS STRING
            COMMENT 'ABAC utility: Completely mask string values with asterisks'
            RETURN CASE WHEN value IS NULL THEN NULL ELSE '***' END"""
            spark.sql(masking_sql_query)
            print("masking function {} has been successfully created or updated on following catalog {}".format(masking_fn, self.catalog))
        except RuntimeError as e:
            print("Error creating/updating masking function {} on catalog {}".format(masking_fn, self.catalog))
            sys.exit(1)


    def rbac_policy(self,masking_fn,policy_nm, except_users):
        """
        Main class method. Upon tenant needs, rbac policy can be enforced on selective columns (dynamic), so access to sensitive data is provided to specific user groups
        """
        try:
            policy_sql_query = f"""CREATE POLICY `{policy_nm}` ON CATALOG {self.catalog}
            COMMENT 'creating an RBAC policy to mask columns on catalog {self.catalog}'
            COLUMN MASK {self.catalog}.default.{masking_fn} TO `account users`
            EXCEPT `{except_users}`
            FOR TABLES MATCH COLUMNS hasTagValue('PHI','PHI') OR hasTagValue('PII','PII') AS m ON COLUMN m
            """
            spark.sql(policy_sql_query)
            print("rbac policy {} has been successfully created or updated on following catalog {}".format(policy_nm, self.catalog))
        except RuntimeError as e:
            print("rbac policy {} has been successfully created or updated on following catalog {}".format(policy_nm, self.catalog))
            sys.exit(1)
