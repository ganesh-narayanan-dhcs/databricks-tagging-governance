# Databricks notebook source
"""
Script_name:uc_object_creation .py
Workstream_name:General workstream--This notebook is expected to be . 
Created by:
Created Date:02/14/2026
Modified by:
Modified Date:
Purpose:General workstream--can be adapted by any team for creating managed Unity Catalog (UC) Table objects- as required in all four environments (need to run separately in each environment)
Output: . 
"""

# COMMAND ----------

spark.conf.set("spark.sql.ansi.enabled", "false")

# COMMAND ----------

# MAGIC %run ./clone_create_table_pii_classification.py

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Identifying the environment where the catalog and objects are going to be created

# COMMAND ----------

env_variable = {"dev":"dhcs-master-client-profile-dev.cloud.databricks.com",
                "sit":"dhcs-master-client-profile-sit.cloud.databricks.com",
                "staging":"dhcs-master-client-profile-staging.cloud.databricks.com",
                "prod":"dhcs-master-client-profile-prod.cloud.databricks.com"
                }
databricks_url = spark.conf.get("spark.databricks.workspaceUrl")

# COMMAND ----------

def env(databricks_url):
    env = ''
    if env_variable['dev'] in databricks_url:
        env = 'dev'
    elif env_variable['sit'] in databricks_url:
        env = 'sit'
    elif env_variable['staging'] in databricks_url:
        env = 'staging'
    elif env_variable['prod'] in databricks_url:
        env = 'prod'
    else:
        env = "unknown"
    return env

env = env(databricks_url)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Pulling job parameters

# COMMAND ----------

catalog_without_env = dbutils.widgets.get("catalog_without_env")
schema = dbutils.widgets.get("schema")
table = dbutils.widgets.get("table")
catalog = catalog_without_env+env

# COMMAND ----------

tbl_comment = "copy of vital statistics table for demonstration purposes"

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Assuming we are creating the following table with data types

# COMMAND ----------

slvr_vital_statistics_schema = """
file_name                           string,
aka_cin                             string,
final_cod_dt                        date,
pre_cod_icd10_cd                    string,
imm_cod                             string,
final_cod_icd10_cd                  string,
death_dt                            date,
age_dd                              string,
age_hh                              string,
edu_highest_degree_cd               string,
edu_highest_degree_nchs_cd          string,
age_mm                              string,
death_facility_place_cd             string,
death_in_hosp_cd                    string,
death_out_hosp_cd                   string,
father_last_name                    string,
mother_last_name                    string,
age_min                             string,
age_yyyy                            string,
birth_dt                            date,
dec_res_city_cd                     string,
dec_res_city_text                   string,
dec_res_cntry_cd                    string,
dec_res_cnty_city_st_nchs_cd        string,
dec_res_cnty_nchs_cd                string,
dec_res_cnty_nchs_final_cd          string,
dec_res_cnty_province_text          string,
dec_res_cnty_text                   string,
dec_res_st_frgn_cntry_text          string,
dec_res_st_province_cd              string,
dec_res_street_name                 string,
dec_res_street_nbr                  string,
dec_res_zip_cd_4                    string,
dec_res_zip_cd_5                    string,
first_name                          string,
gender_cd                           string,
last_name                           string,
middle_name                         string,
name_trunc_cd                       string,
ssn                                 string,
death_cert_proc_mth                 string,
death_manner_cd                     string,
cdl_insert_date                     timestamp,
cdl_insert_by                       string,
cdl_updte_date                      timestamp,
cdl_update_by                       string,
cdl_iud_flag                        string,
cdl_update_run_id                   string,
cdl_insert_run_id                   string
"""

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Adding column tags

# COMMAND ----------

column_tags = {
    "age_dd": {"PHI": "PHI"},
    "father_last_name": {"PHI": "PHI"},
    "aka_cin": {"PII": "PII"},
    "death_dt": {"PII": "PII"},
    "mother_last_name": {"PII": "PII"},
    "dec_res_city_cd": {"PII": "PII"},
    "dec_res_city_text": {"PII": "PII"},
    "dec_res_cntry_cd": {"PII": "PII"},
    "dec_res_cnty_province_text": {"PII": "PII"},
    "first_name": {"PII": "PII"},
    "gender_cd": {"PII": "PII"},
    "last_name": {"PII": "PII"},
    "middle_name": {"PII": "PII"},
    "ssn": {"PII": "PII"}
    }


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### variable names and values of masking function , policy name, and except users

# COMMAND ----------

masking_fn = "pii_phi_mask_value"
policy_nm = "pii_phi_masked_columns"
except_users = "az-mesmd-master-client-profile-data-engineer"

# COMMAND ----------

if __name__ == "__main__":
    ucObjectCreator = UCObjectCreator(spark,catalog,schema,table)
    create_tbl_with_tags = ucObjectCreator.create_managed_table_tags(tbl_comment,slvr_vital_statistics_schema,column_tags)
    create_masking_fn = ucObjectCreator.masking_function(masking_fn)
    apply_rbac_policy = ucObjectCreator.rbac_policy(masking_fn,policy_nm, except_users)
