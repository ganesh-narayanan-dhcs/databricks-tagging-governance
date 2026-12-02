# Databricks notebook source
"""
Script_name:avro_batch_encrypt_decrypt.py
Workstream_name:General workstream--can be adapted by any team for creating managed Tables. With slight changes in script, can be adapted for external Tables as well. 
Created by:
Created Date:12/9/2025
Modified by:
Modified Date:
Purpose:General workstream--can be adapted by any team for creating managed Unity Catalog (UC) Table objects- as required in all four environments (need to run separately in each environment)
Output: Creates  Tables as per user requirements and inputs. 
"""

# COMMAND ----------

from cryptography.fernet import Fernet
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col
from pyspark.sql.types import StringType


key = Fernet.generate_key()
fernet_key = Fernet(key)

# COMMAND ----------

display(key)

# COMMAND ----------

avro_df = (spark
           .read
           .format("avro")
           .load("/Volumes/ganesh_sandbox/file_folder/raw_mcp_folder/avro_file")
           )

# COMMAND ----------

def encrypt_function(encryption_key_value):
    if encryption_key_value is None:
        return None
    return fernet_key.encrypt(encryption_key_value.encode()).decode()

# COMMAND ----------

def decrypt_function(decryption_key_value):
    if decryption_key_value is None:
        return None
    return fernet_key.decrypt(decryption_key_value.encode()).decode()

# COMMAND ----------

encryption_udf = udf(encrypt_function, StringType())
decryption_udf = udf(decrypt_function, StringType())

# COMMAND ----------

cols_to_encrypt = ["Email","Name","Birthdate","PhoneNumber","City","State","Country","SSN"]

# COMMAND ----------

for column in cols_to_encrypt:
    avro_df = (avro_df.withColumn("encrypted_"+column, encryption_udf(col(column)))
               .drop(column))
                         
display(avro_df)

# COMMAND ----------

avro_df = (avro_df
           .withColumnRenamed("ZipCode", "encrypted_ZipCode")
           .drop("ZipCode"))

# COMMAND ----------

avro_df.write.format("delta").mode("overwrite").saveAsTable("ganesh_sandbox.faker_data_deidentified.deidentified_table")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### decryption to identify original records

# COMMAND ----------

cols_to_decrypt = ["encrypted_Email","encrypted_Name","encrypted_Birthdate","encrypted_PhoneNumber","encrypted_City","encrypted_State","encrypted_Country","encrypted_SSN"]
cols_to_encrypt = ["Email","Name","Birthdate","PhoneNumber","City","State","Country","SSN"]

for encrypt_column, decrypt_column in zip(cols_to_encrypt, cols_to_decrypt):
    print (encrypt_column, decrypt_column)

# COMMAND ----------

for encrypt_column, decrypt_column in zip(cols_to_encrypt, cols_to_decrypt):
    avro_df = avro_df.withColumn(encrypt_column, decryption_udf(col(decrypt_column)))

display(avro_df)

# COMMAND ----------

avro_df.write.format("delta").mode("overwrite").saveAsTable("ganesh_sandbox.faker_data_identified.identified_table")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT * FROM ganesh_sandbox.faker_data_deidentified.deidentified_table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT * FROM ganesh_sandbox.faker_data_identified.identified_table
# MAGIC -- WHERE ZipCode = 10640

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
# MAGIC
# MAGIC
