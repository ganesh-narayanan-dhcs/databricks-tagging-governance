# Databricks notebook source
import sys
sys.path.append('/Workspace/platform_tasks/platform_tasks/files/src/data_ingestion_patterns/api_ingestion_pattern/api_ingestion.py')
from api_ingestion import ingest, OffsetPagination
from pydantic import BaseModel

class User(BaseModel):
    id: int
    email: str
    first_name: str
    last_name: str

result = ingest(
    "https://reqres.in/api/users",
    schema=User,
    pagination=OffsetPagination(
        page_param="page",
        page_size_param="per_page",
        page_size=6,
        data_key="data",
        total_key="total",
    ),
    min_rows=1,
)

print(f"Pages: {result.total_pages}")
print(f"Rows:  {len(result.rows)}")
print(result.rows[0])

# pandas
df = result.to_pandas()
print(df)
### dummy table available in bronze schema of platform_catalog_{env}
result.write_delta("catalog.schema.users")
