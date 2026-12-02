# Databricks notebook source
"""
Script_name:data_3070_testing_notebook.py
Workstream_name:data_3070. This table gives access to table from raw avro ingestion (table_from_avro_file), encrypted table (deidentified_table) and decrypted/plain text table (identified_table)
Created by: Ganesh Narayanan
Created Date:12/11/2025
Modified by:
Modified Date:
Purpose: To ensure if the data in deidentified and identified tables matches with raw data from ingestion. Also to check if encryption and decryption standards are as expected
Output:  
"""

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### schema descriptions
# MAGIC
# MAGIC #### ganesh_sandbox.faker_data_deidentified indicates schema holding encrypted tables. 
# MAGIC #### ganesh_sandbox.faker_data_identified indicates schema holding decrypted tables in plaintext format. 

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Table descriptions
# MAGIC #### A. ganesh_sandbox.faker_data_deidentified.deidentified_table holds encrypted person data with tags programmatically assigned as either PII/PHI 
# MAGIC #### B. ganesh_sandbox.faker_data_identified.table_from_avro_file holds decrypted person data after ingesting from an avro file. 
# MAGIC #### C. ganesh_sandbox.faker_data_identified.identified_table is the equivalent of encrupted person data but in plain text upon decryption. 

# COMMAND ----------

spark.sql("GRANT USAGE ON CATALOG ganesh_sandbox TO `Egor.Borodavko@dhcs.ca.gov`;")
spark.sql("GRANT USAGE ON CATALOG ganesh_sandbox TO `Abhay.Shekatkar@dhcs.ca.gov`;")
spark.sql("GRANT USAGE ON CATALOG ganesh_sandbox TO `Alex.Brekken@dhcs.ca.gov`;")
spark.sql("GRANT USAGE ON CATALOG ganesh_sandbox TO `daniel.goeke@dhcs.ca.gov`;")

# COMMAND ----------

spark.sql("GRANT USAGE ON SCHEMA ganesh_sandbox.faker_data_deidentified TO `Egor.Borodavko@dhcs.ca.gov`;")
spark.sql("GRANT USAGE ON SCHEMA ganesh_sandbox.faker_data_deidentified TO `Abhay.Shekatkar@dhcs.ca.gov`;")
spark.sql("GRANT USAGE ON SCHEMA ganesh_sandbox.faker_data_deidentified TO `Alex.Brekken@dhcs.ca.gov`;")
spark.sql("GRANT USAGE ON SCHEMA ganesh_sandbox.faker_data_deidentified TO `daniel.goeke@dhcs.ca.gov`;")

# COMMAND ----------

spark.sql("GRANT USAGE ON SCHEMA ganesh_sandbox.faker_data_identified TO `Egor.Borodavko@dhcs.ca.gov`;")
spark.sql("GRANT USAGE ON SCHEMA ganesh_sandbox.faker_data_identified TO `Abhay.Shekatkar@dhcs.ca.gov`;")
spark.sql("GRANT USAGE ON SCHEMA ganesh_sandbox.faker_data_identified TO `Alex.Brekken@dhcs.ca.gov`;")
spark.sql("GRANT USAGE ON SCHEMA ganesh_sandbox.faker_data_identified TO `daniel.goeke@dhcs.ca.gov`;")

# COMMAND ----------

spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_deidentified.deidentified_table TO `Egor.Borodavko@dhcs.ca.gov`;")
spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_deidentified.deidentified_table TO `Abhay.Shekatkar@dhcs.ca.gov`;")
spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_deidentified.deidentified_table TO `Alex.Brekken@dhcs.ca.gov`;")
spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_deidentified.deidentified_table TO `daniel.goeke@dhcs.ca.gov`;")

# COMMAND ----------


spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_identified.identified_table TO `Egor.Borodavko@dhcs.ca.gov`;")
spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_identified.identified_table TO `Abhay.Shekatkar@dhcs.ca.gov`;")
spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_identified.identified_table TO `Alex.Brekken@dhcs.ca.gov`;")
spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_identified.identified_table TO `daniel.goeke@dhcs.ca.gov`;")

# COMMAND ----------


spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_identified.table_from_avro_file TO `Egor.Borodavko@dhcs.ca.gov`;")
spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_identified.table_from_avro_file TO `Abhay.Shekatkar@dhcs.ca.gov`;")
spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_identified.table_from_avro_file TO `Alex.Brekken@dhcs.ca.gov`;")
spark.sql("GRANT SELECT ON TABLE ganesh_sandbox.faker_data_identified.table_from_avro_file TO `daniel.goeke@dhcs.ca.gov`;")

# COMMAND ----------

# MAGIC %sql 
# MAGIC
# MAGIC SELECT * FROM ganesh_sandbox.faker_data_deidentified.deidentified_table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT * FROM ganesh_sandbox.faker_data_identified.table_from_avro_file

# COMMAND ----------

# MAGIC %sql 
# MAGIC
# MAGIC SELECT * FROM ganesh_sandbox.faker_data_identified.identified_table

# COMMAND ----------

# MAGIC %sql 
# MAGIC
# MAGIC SELECT 
# MAGIC de_identified.encrypted_ZipCode,
# MAGIC identified.encrypted_ZipCode,
# MAGIC identified.Birthdate,
# MAGIC identified.City,
# MAGIC identified.Country,
# MAGIC identified.Email,
# MAGIC identified.Name,
# MAGIC identified.PhoneNumber,
# MAGIC identified.SSN,
# MAGIC identified.State
# MAGIC
# MAGIC FROM 
# MAGIC ganesh_sandbox.faker_data_deidentified.deidentified_table DE_IDENTIFIED
# MAGIC INNER JOIN ganesh_sandbox.faker_data_identified.identified_table IDENTIFIED
# MAGIC ON de_identified.encrypted_ZipCode = identified.encrypted_ZipCode
