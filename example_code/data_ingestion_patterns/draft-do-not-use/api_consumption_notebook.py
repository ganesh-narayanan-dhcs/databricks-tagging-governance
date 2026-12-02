import requests
import base64
import json
import sys

sys.path.append("../src")

import measure_helpers as helpers
import api_builder_class as api_class
from pyspark.sql import functions as F

# ==========================================
# HELPERS
# ==========================================
#------
# This builder should align with the get_response_schema function in helpers.py
#-------
def table_builder(raw_df, job_id, run_id):
    df = (
        raw_df
        .withColumn("member", F.explode_outer("members"))
        .withColumn("measure", F.explode_outer("member.measures"))
        .select(
            F.col("content"),
            F.col("periodName"),
            F.col("periodStart").alias("file_period_start"),
            F.col("runDateTime"),
            F.col("organizationCode"),
            F.col("organizationName"),
            F.col("region"),

            F.col("member.cin").alias("cin"),
            F.col("member.dob").alias("dob"),
            F.col("member.age").alias("age"),
            F.col("member.gender").alias("gender"),
            F.col("member.raceGroup").alias("raceGroup"),

            F.col("measure.measureName").alias("measureName"),
            F.col("measure.periodStart").alias("measure_period_start"),
            F.col("measure.periodEnd").alias("measure_period_end"),
            F.col("measure.denominator").alias("denominator"),
            F.col("measure.exclusion").alias("exclusion"),
            F.col("measure.numerator").alias("numerator"),
            F.col("measure.deathDate").alias("deathDate"),
            F.col("measure.measureType").alias("measureType"),
            F.col("measure.smhs").alias("smhs"),
            F.col("measure.dmcOds").alias("dmcOds")
        )
        .withColumn("cdl_insert_date", F.current_timestamp())
        .withColumn("cdl_insert_by", F.lit(job_id))
        .withColumn("cdl_update_date", F.current_timestamp())
        .withColumn("cdl_update_by", F.lit(job_id))
        .withColumn("cdl_iud_flag", F.lit("append"))
        .withColumn("cdl_insert_run_id", F.lit(run_id))
        .withColumn("cdl_update_run_id", F.lit(run_id))
    )
    return df


def write_page_payload(payload, response_schema, catalog, target_schema, target_table, output_file_format, table_mode, job_id, run_id):
    raw_df = spark.createDataFrame([payload], schema=response_schema)
    df = table_builder(raw_df, job_id, run_id)

    (
        df.write
        .format(output_file_format)
        .mode(table_mode)
        .saveAsTable(f"{catalog}.{target_schema}.{target_table}")
    )

def ingest_for_params(
        request_builder,
        response_schema,
        catalog,
        target_schema,
        target_table,
        output_file_format,
        first_page_mode,
        job_id,
        run_id,
        page_param_name
):
    first_payload = request_builder.api_fetch_page(page_param_name, 1)
    total_pages = int(first_payload["pagination"]["totalPages"])

    write_page_payload(
        payload=first_payload,
        response_schema=response_schema,
        catalog=catalog,
        target_schema=target_schema,
        target_table=target_table,
        output_file_format=output_file_format,
        table_mode=first_page_mode,
        job_id=job_id,
        run_id=run_id
    )

    print(f"Wrote page 1 of {total_pages}")

    for page in range(2, total_pages + 1):
        payload = request_builder.api_fetch_page(page_param_name, page)

        write_page_payload(
            payload=payload,
            response_schema=response_schema,
            catalog=catalog,
            target_schema=target_schema,
            target_table=target_table,
            output_file_format=output_file_format,
            table_mode="append",
            job_id=job_id,
            run_id=run_id
        )

        print(f"Wrote page {page} of {total_pages}")


# ======================================
# CONFIG
# ======================================
scope = dbutils.widgets.get("scope")
TOKEN_URL = dbutils.secrets.get(scope, "token_url")
ENDPOINT = dbutils.secrets.get(scope, "token_endpoint")

CLIENT_ID = dbutils.secrets.get(scope, "client_id")
CLIENT_SECRET = dbutils.secrets.get(scope, "client_secret")

target_table = dbutils.widgets.get("target_table")
output_file_format = dbutils.widgets.get("output_file_format")
table_mode = dbutils.widgets.get("table_mode")

job_id = dbutils.widgets.get("job_id")
run_id = dbutils.widgets.get("run_id")
data_url = dbutils.secrets.get(scope, "")
data_endpoint = dbutils.secrets.get(scope, "")
page_param_name = dbutils.widgets.get("page_param_name")
target_schema = dbutils.widgets.get("target_schema")
env = dbutils.widgets.get("env")
catalog_no_env = dbutils.widgets.get("catalog_without_env")
catalog = f"{catalog_no_env}_{env}"

auth = helpers.create_auth("basic", CLIENT_ID, CLIENT_SECRET)

token_headers = {
    "Content-Type": "application/x-www-form-urlencoded",
    "Authorization": f"Basic {auth}"
}

token_params = {
    "grant_type": "client_credentials"
}

# ======================================
# GET TOKEN ONCE
# ======================================
token_request = api_class.API_Builder(TOKEN_URL, ENDPOINT, token_headers, token_params)
response = token_request.api_request("post")
response.raise_for_status()

token_response = response.json()
access_token = token_response["access_token"]

# ======================================
# DATA REQUEST CONFIG
# ======================================
data_headers = {
    "Authorization": f"Bearer {access_token}",
    "Accept": "application/json"
}

run_params = {}

response_schema = helpers.get_response_schema()

# ======================================
# DATA INGEST
# ======================================

data_request = api_class.API_Builder(
    data_url,
    data_endpoint,
    data_headers,
    run_params
)

ingest_for_params(
    request_builder=data_request,
    response_schema=response_schema,
    catalog=catalog,
    target_schema=target_schema,
    target_table=target_table,
    output_file_format=output_file_format,
    first_page_mode=table_mode,
    job_id=job_id,
    run_id=run_id,
    page_param_name=page_param_name
)