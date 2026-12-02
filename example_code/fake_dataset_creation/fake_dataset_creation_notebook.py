# Databricks notebook source
!pip install faker

# COMMAND ----------

from datetime import datetime
import os

# COMMAND ----------

timestamp_string = datetime.now().strftime("%Y%m%d_%H%M%S")

# COMMAND ----------

catalog_without_env = dbutils.widgets.get("catalog_without_env")
env = dbutils.widgets.get("env")
output_dir = dbutils.widgets.get("output_dir")
file_base_name = dbutils.widgets.get("file_base_name")
output_pt = output_dir+file_base_name
file_name = f"{file_base_name}_{timestamp_string}.csv"
output_path = os.path.join(output_pt, file_name)

# COMMAND ----------

import csv
from faker import Faker
fake = Faker('en_US')

fake.name()
fake.address()
fake.job()
fake.ssn()
fake.date_of_birth(tzinfo=None, minimum_age=12, maximum_age=80)
fake.credit_card_number()

headers = ["Email","Name","Birthdate","PhoneNumber","Address","ZipCode","City","State","Country","SSN"]

records = 10000

with open(output_path, 'wt') as csvFile:
        writer = csv.DictWriter(csvFile, fieldnames=headers)
        writer.writeheader()
        for i in range(records):          
            writer.writerow({
                    "Email" :  fake.email(),
                    "Name": fake.name(),
                    "Birthdate" : fake.date_of_birth(tzinfo=None, minimum_age=12, maximum_age=80),
                    "PhoneNumber" : fake.phone_number(),
                    "Address" : fake.street_address(),
                    "ZipCode" : fake.zipcode(),
                    "City" : fake.city(),
                    "State" : fake.state(),
                    "Country" : fake.country(),
                    "SSN" : fake.ssn()
                    })
