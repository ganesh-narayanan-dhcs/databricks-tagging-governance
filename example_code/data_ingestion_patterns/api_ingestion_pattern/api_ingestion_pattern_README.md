# API-Based Ingestion Pattern

> This document describes a generalized framework for  REST API ingestion in Databricks platform with pagination, schema validation, retry logic, and Delta write support.

---

## Table of Contents

1. [Overview](#1-overview)
2. [Architecture](#2-architecture)
3. [Helper Functions](#3-helper-functions)
4. [Parameters Reference](#4-parameters-reference)
5. [Databricks Integration](#5-databricks-integration)
6. [Usage Examples](#6-usage-examples)
7. [Error Handling](#7-error-handling)
8. [Network Requirements](#8-network-requirements)
9. [Dependencies](#9-dependencies)

---

## 1. Overview

`api_ingestion.py` provides a reusable, production-ready pattern for ingesting data from REST APIs into a Databricks environment. It handles the full lifecycle of an API call — authentication, pagination, schema validation, row count assertions, and error handling — in a single configurable function call.

**Key capabilities:**

- **Pagination** — offset/page-based and cursor/token-based, configurable for any REST API
- **Authentication** — dedicated `token` parameter with automatic Bearer header formatting
- **Schema validation** — Pydantic v2 row-level validation with full error aggregation
- **Row count checks** — min, max, and exact assertions applied after ingestion
- **Retry logic** — exponential backoff on transient HTTP errors (429, 502, 503, 504)
- **Databricks integration** — secrets helper, pandas/Spark DataFrame output, Delta write

---

## 2. Architecture

The ingestion flow proceeds through four sequential stages each time `ingest()` is called:

| Stage | What happens |
|---|---|
| **1. HTTP** | `_http_client()` creates a persistent connection with auth headers. `_fetch()` makes the GET request with retry/backoff per page. |
| **2. Pagination** | `_iter_offset()` or `_iter_cursor()` loops through pages, yielding raw row batches until the API signals completion. |
| **3. Validation** | `_validate()` runs every raw dict through the Pydantic schema, collecting all errors before raising `SchemaValidationError`. |
| **4. Assertions** | Row count checks (min / max / exact) are applied to the validated result before returning `IngestionResult`. |

```
ingest()
  │
  ├── _http_client()       ← builds auth headers, creates httpx.Client
  │     └── _fetch()       ← GET with exponential backoff retry
  │
  ├── _iter_offset()       ← page-number pagination loop
  │   OR _iter_cursor()    ← cursor/token pagination loop
  │
  ├── _validate()          ← Pydantic row-level validation
  │
  └── row count checks     ← min / max / exact assertions
        └── IngestionResult(.rows, .to_pandas(), .to_spark(), .write_delta())
```

---

## 3. Helper Functions

All helpers are private (prefixed `_`) and called internally by `ingest()`. Do not call them directly.

### 3.1 Internal HTTP Helpers

| Function | Purpose |
|---|---|
| `_build_headers()` | Assembles the final headers dict. Starts with `Accept: application/json`, adds `Authorization: Bearer <token>` if a token is supplied, then merges any extra headers on top. Explicit headers win on key conflicts. |
| `_http_client()` | Creates an `httpx.Client` with headers and timeout baked in. Used as a context manager so connections close after all pages are fetched. |
| `_fetch()` | Executes a single GET request. On failure waits and retries with exponential backoff: 1 s → 2 s → 4 s, capped at 60 s. Raises `IngestionError` after all attempts are exhausted. |

### 3.2 Pagination Helpers

| Function | Purpose |
|---|---|
| `_iter_offset()` | Generator for page-number pagination. Builds params like `?page=1&per_page=100`. Stops when a short page is returned or when total rows consumed equals the API-reported total. |
| `_iter_cursor()` | Generator for cursor-based pagination. First request has no cursor. Each response contains a `next_cursor` value which is passed in the next request. Stops when `next_cursor` is absent or empty. |

### 3.3 Validation Helper

| Function | Purpose |
|---|---|
| `_validate()` | Runs every raw dict through Pydantic `model_validate()`. With `fail_fast=False` (default), collects all bad rows then raises one `SchemaValidationError`. With `fail_fast=True`, stops at the first invalid row. |

### 3.4 Databricks Helpers

| Function / Method | Purpose |
|---|---|
| `get_token_from_dbutils(scope, key)` | Fetches a secret from the Databricks secret store via `dbutils.secrets.get()`. Only works inside a Databricks notebook. |
| `_active_spark()` | Returns the active `SparkSession`. Raises a clear error if no session is found or if PySpark is not installed. |
| `.to_pandas()` | Converts all validated rows to a `pandas.DataFrame` using `model_dump()` on each Pydantic instance. |
| `.to_spark(spark)` | Calls `.to_pandas()` then converts to a Spark DataFrame. `SparkSession` is auto-detected inside Databricks — no argument needed. |
| `.write_delta(path, mode)` | Calls `.to_spark()`, then writes to Delta. Detects filesystem path (`/`) vs Unity Catalog table name and routes to `.save()` or `.saveAsTable()` accordingly. |

---

## 4. Parameters Reference

### 4.1 Core Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `url` | `str` | *(required)* | The API endpoint URL. Do not include pagination query params. |
| `schema` | `BaseModel` subclass | *(required)* | Pydantic model class. Every row is validated against this. |
| `token` | `str \| None` | `None` | Bearer token — sets `Authorization: Bearer <token>` automatically. Use `get_token_from_dbutils()` in Databricks. |
| `headers` | `dict \| None` | `None` | Extra HTTP headers merged on top of the token. Explicit headers win on key conflicts. |
| `params` | `dict \| None` | `None` | Base query parameters appended to every request, e.g. `{"region": "US"}`. |
| `pagination` | `Pagination \| None` | `OffsetPagination()` | Pagination config. Pass `OffsetPagination(...)` or `CursorPagination(...)`. |

### 4.2 Row Count Checks

| Parameter | Type | Default | Description |
|---|---|---|---|
| `min_rows` | `int \| None` | `None` | Raise `RowCountError` if fewer rows ingested than this value. |
| `max_rows` | `int \| None` | `None` | Raise `RowCountError` if more rows ingested than this value. |
| `exact_rows` | `int \| None` | `None` | Raise `RowCountError` if row count does not match exactly. Useful for daily snapshots with a known size. |

### 4.3 HTTP & Retry

| Parameter | Type | Default | Description |
|---|---|---|---|
| `max_retries` | `int` | `3` | Number of retry attempts per page on transient failures. |
| `timeout` | `float` | `30.0` | Per-request timeout in seconds. |
| `retry_on` | `frozenset[int]` | `{429,502,503,504}` | HTTP status codes that trigger a retry. |
| `fail_fast` | `bool` | `False` | `True` = stop at first schema error. `False` = collect all errors then raise one `SchemaValidationError`. |

### 4.4 OffsetPagination Fields

| Field | Type | Default | Description |
|---|---|---|---|
| `page_param` | `str` | `"page"` | Query param name for the page number. |
| `page_size_param` | `str` | `"per_page"` | Query param name for the page size. |
| `page_size` | `int` | `100` | Number of rows requested per page. |
| `start_page` | `int` | `1` | First page number. Use `0` for offset-based APIs. |
| `data_key` | `str` | `"data"` | Response body key that holds the row list. |
| `total_key` | `str \| None` | `"total"` | Response body key for total row count. `None` = stop on empty page. |

### 4.5 CursorPagination Fields

| Field | Type | Default | Description |
|---|---|---|---|
| `cursor_param` | `str` | `"cursor"` | Query param name for the cursor value. |
| `page_size_param` | `str` | `"per_page"` | Query param name for the page size. |
| `page_size` | `int` | `100` | Number of rows requested per page. |
| `data_key` | `str` | `"data"` | Response body key that holds the row list. |
| `next_cursor_key` | `str` | `"next_cursor"` | Response body key for the next cursor value. |

---

## 5. Databricks Integration

### 5.1 Fetching a Token from Databricks Secrets

External API tokens in notebooks. Use the Databricks secret store:
Largely useful for external APIs that require tokens to access (for the most part, almost all of the External APIs).

Representative example on how to to call the API keys during execution. 

```python
token = get_token_from_dbutils("my-scope", "api-token")
result = ingest("https://api.example.com/data", schema=MyModel, token=token)
```

### 5.2 Output Methods on IngestionResult

| Method | Returns | When to use |
|---|---|---|
| `.to_pandas()` | `pandas.DataFrame` | Local analysis, `display()` in Databricks notebook |
| `.to_spark(spark)` | `pyspark.DataFrame` | Downstream Spark transformations |
| `.write_delta(path, mode)` | `None` (writes) | Writes to Delta table (three namespace in Unity Catalog) or ADLS path (Delta path to storage) |

```python
# Representative Unity Catalog table
result.write_delta("catalog.schema.orders")

# ADLS / DBFS path with overwrite
# This is no longer recommended approach
result.write_delta("/mnt/lake/orders", mode="overwrite")
```

---

## 6. Usage Examples

### 6.1 Local / CI — Reqres.in (no auth required)

A free public test API with standard offset pagination — ideal for validating the script, before consumption for real usecase:

```python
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

print(f"Ingested {len(result.rows)} users over {result.total_pages} pages")
display(result.to_pandas())
```

### 6.2 Databricks Notebook — Internal API

```python
import sys
sys.path.append("/Workspace/platform_tasks/platform_tasks/files/src/data_ingestion_patterns/api_ingestion_pattern")

from api_ingestion import ingest, OffsetPagination, get_token_from_dbutils
from pydantic import BaseModel

class Order(BaseModel):
    id: int
    customer_id: int
    amount: float
    status: str

# Fetch token securely from Databricks secret store
token = get_token_from_dbutils("my-scope", "api-token")

result = ingest(
    "https://internal-api.example.com/orders",
    schema=Order,
    token=token,
    pagination=OffsetPagination(
        data_key="orders",
        total_key="count",
        page_size=200,
    ),
    min_rows=1,
    max_retries=3,
)

# Write to Unity Catalog Delta table
result.write_delta("catalog.schema.orders")
```

### 6.3 Cursor-Based API

```python
result = ingest(
    "https://api.example.com/events",
    schema=Event,
    token=token,
    pagination=CursorPagination(
        cursor_param="after",
        next_cursor_key="next_page_token",
        page_size=500,
    ),
    exact_rows=10_000,  # hard assertion — fail if feed shrinks
)
```

---

## 7. Error Handling

| Exception | Raised when | Key attribute |
|---|---|---|
| `IngestionError` | HTTP or network failure after all retries | Base class — wraps original exception as `__cause__` |
| `SchemaValidationError` | One or more rows fail Pydantic validation | `.errors` → list of `(row_index, ValidationError)` tuples |
| `RowCountError` | Row count violates min / max / exact constraint | `.actual` → the count that was ingested |

All three inherit from `IngestionError` — a single `except` block catches all failures:

```python
from api_ingestion import ingest, IngestionError, SchemaValidationError, RowCountError

try:
    result = ingest(url, schema=MyModel, token=token)
except SchemaValidationError as e:
    print(f"{len(e.errors)} rows failed validation")
except RowCountError as e:
    print(f"Expected more rows, got {e.actual}")
except IngestionError as e:
    print(f"HTTP / network failure: {e}")
```

---

## 8. Network Requirements (Databricks)

This pattern makes **outbound HTTPS (egress)** requests from the Databricks cluster to the target API. Even though the purpose is data ingestion (pulling data in), the network traffic direction is **egress** — the cluster connects outward to the API.

> In enterprise environments with context-based egress control, an egress rule must be in place before the script can reach external endpoints.

### What to request from IT / Workspace Admin

| Field | Value |
|---|---|
| Rule type | Egress — outbound from Databricks cluster |
| Destination type | FQDN *(preferred over IP — stable across CDN rotations)* |
| Destination | `reqres.in` or your internal API hostname |
| Port | `443` (HTTPS) |
| Where to set | Account Console → Network → Network Connectivity Configuration (NCC) |

> **Note:** If the target API sits behind Cloudflare or another CDN, whitelist by FQDN — individual IPs rotate and an IP-based rule will break silently.

### Finding the IPs for a domain

```python
import socket
ips = {r[4][0] for r in socket.getaddrinfo("reqres.in", 443)}
print(ips)
```

Or in terminal:

```bash
dig reqres.in +short
```

---

## 9. Dependencies

| Package | Required / Optional | Install |
|---|---|---|
| `httpx` | Required | `pip install httpx` |
| `pydantic >= 2` | Required | `pip install pydantic` |
| `pandas` | Optional | `pip install pandas` |
| `pyspark` | Optional | Pre-installed on Databricks clusters |

Install required packages in a Databricks notebook:

```python
%pip install httpx pydantic
```

---

## File Location

```
~/api_ingestion.py                    # module file
~/API_Ingestion_Pattern.docx          # Word document version
~/API_Ingestion_Pattern_README.md     # this file
```
