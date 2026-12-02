import base64
from pyspark.sql.types import (
    StructType, StructField, StringType, ArrayType, IntegerType, FloatType
)

#-------
#Function used to make the basic authentication, can be updated to have other then just basic
#-------
def create_auth(authType, client_id, client_secret):
    if(authType.lower() == "basic"):
        auth_string = f"{client_id}:{client_secret}"
        auth_bytes = auth_string.encode("ascii")
        auth_b64 = base64.b64encode(auth_bytes).decode("ascii")
        return auth_b64
    return ""

#-------
#Function example to convert the Json response into a structure to be used to make the table.
#Helps when fields need to be exploded
#-------
def get_response_schema():
    response_schema = StructType([
        StructField("content", StringType(), True),
        StructField("periodName", StringType(), True),
        StructField("periodStart", StringType(), True),
        StructField("runDateTime", StringType(), True),
        StructField("organizationCode", StringType(), True),
        StructField("organizationName", StringType(), True),
        StructField("region", StringType(), True),

        StructField("pagination", StructType([
            StructField("currentPage", StringType(), True),
            StructField("totalPages", StringType(), True),
        ]), True),

        StructField("members", ArrayType(
            StructType([
                StructField("cin", StringType(), True),
                StructField("dob", StringType(), True),
                StructField("age", StringType(), True),
                StructField("gender", StringType(), True),
                StructField("raceGroup", StringType(), True),

                StructField("measures", ArrayType(
                    StructType([
                        StructField("measureName", StringType(), True),
                        StructField("periodStart", StringType(), True),
                        StructField("periodEnd", StringType(), True),
                        StructField("denominator", StringType(), True),
                        StructField("exclusion", StringType(), True),
                        StructField("numerator", StringType(), True),
                        StructField("deathDate", StringType(), True),
                        StructField("measureType", StringType(), True),
                        StructField("smhs", StringType(), True),
                        StructField("dmcOds", StringType(), True),
                    ])
                ), True),
            ])
        ), True),
    ])
    return response_schema