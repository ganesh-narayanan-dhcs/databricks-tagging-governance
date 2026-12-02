"""
Script_name:api_ingestion_pattern.py
Workstream_name:General workstream--can be adapted by any team for ingesting data from external API sources. This python script goes hand-in-hand with the accompanying "execution notebook",which is a representative usage script. 
Created by: Ganesh Narayanan
Created Date:12/18/2025
Modified by:
Modified Date:
Purpose:General workstream--can be adapted by any team for ingesting data from external API sources into delta tables. 
Output: Creates  Tables as per user requirements and inputs. 
Dependencies: Egress should be opened for the external API url (DNS names) and Databricks Scopes created (if needed). 
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any, Generator, Generic, TypeVar

import httpx
from pydantic import BaseModel, ValidationError

log = logging.getLogger(__name__)

T = TypeVar("T", bound=BaseModel)


class IngestionError(Exception):
    """Base class for all ingestion failures."""


class RowCountError(IngestionError):
    """Checks if the row count across expected and received matches, else raises an error"""
    def __init__(self, constraint: str, actual: int) -> None:
        self.actual = actual
        super().__init__(f"Row count check failed ({constraint}); got {actual}")


class SchemaValidationError(IngestionError):
    """Raised when one or more rows fail Pydantic validation."""

    def __init__(self, errors: list[tuple[int, ValidationError]]) -> None:
        self.errors = errors
        preview = "; ".join(f"row {i}: {e}" for i, e in errors[:3])
        if len(errors) > 3:
            preview += f" … (+{len(errors) - 3} more)"
        super().__init__(f"Schema validation failed: {preview}")

@dataclass
class OffsetPagination:
    """Standard page-number pagination."""
    page_param: str = "page"
    page_size_param: str = "per_page"
    page_size: int = 100
    start_page: int = 1
    data_key: str = "data"
    total_key: str | None = "total"


@dataclass
class CursorPagination:
    """Next-cursor / next-token pagination."""
    cursor_param: str = "cursor"
    page_size_param: str = "per_page"
    page_size: int = 100
    data_key: str = "data"
    next_cursor_key: str = "next_cursor"


@dataclass
class IngestionResult(Generic[T]):
    rows: list[T]
    total_pages: int
    api_reported_total: int | None = None

    def to_pandas(self):
        """Return all rows as a pandas DataFrame. Ideal step in the first step of write to Delta table, with an intermediate step to refactor the DataFrame to Pyspark DataFrame. """
        try:
            import pandas as pd
        except ImportError as exc:
            raise ImportError("pip install pandas") from exc

        return pd.DataFrame([r.model_dump() for r in self.rows])


    def to_spark(self, spark=None):
        """
        Return all rows as a Spark DataFrame.
        """
        spark = spark or _active_spark()
        pdf = self.to_pandas()
        return spark.createDataFrame(pdf)

    def write_delta(
        self,
        path_or_table: str,
        *,
        mode: str = "append",
        spark=None,
    ) -> None:
        """
        Write rows to a Delta table.

        Args:
            path_or_table: Delta table path, that is mounted externl path or Unity Catalog name following three-namespace convention ('catalog.schema.table').
            mode: 'append' (default) or 'overwrite'.
        """
        sdf = self.to_spark(spark)
        writer = sdf.write.format("delta").mode(mode)

        if "/" in path_or_table or path_or_table.startswith("dbfs:"):
            # writes to a mounted or external path
            writer.save(path_or_table)
        else:
            # writes to a Delta table in Unity Catalog (three namespace convention)
            writer.saveAsTable(path_or_table)

        log.info("Wrote %d rows to Delta %s (mode=%s)", len(self.rows), path_or_table, mode)


def _active_spark():
    """Return the active SparkSession or raise a clear error."""
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession()
        if spark is None:
            raise IngestionError(
                "No active SparkSession found. Pass spark= explicitly or run inside Databricks."
            )
        return spark
    except ImportError as exc:
        raise ImportError("pip install pyspark") from exc


def get_token_from_dbutils(scope: str, key: str) -> str:
    """
    Fetch a secret from Databricks secret store.

    Usage (inside a Databricks notebook):
        token = get_token_from_dbutils("my-scope", "api-token")
        result = ingest(url, schema=MyModel, token=token)
    
    Caution: Databricks Scopes and Secrets need to be created by the Platform team ahead of time. 
    

    """
    try:
        import IPython
        dbutils = IPython.get_ipython().user_ns.get("dbutils")
        if dbutils is None:
            raise IngestionError("dbutils not found — works only when run inside a Databricks notebook. ")
        return dbutils.secrets.get(scope=scope, key=key)
    except ImportError as exc:
        raise IngestionError("IPython not available — dbutils helper is Databricks specific utility tool") from exc

def _build_headers(
    token: str | None,
    extra_headers: dict[str, str] | None,
) -> dict[str, str]:
    headers: dict[str, str] = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if extra_headers:
        headers.update(extra_headers)
    return headers


def _http_client(
    token: str | None,
    extra_headers: dict[str, str] | None,
    timeout: float,
) -> httpx.Client:
    return httpx.Client(headers=_build_headers(token, extra_headers), timeout=timeout)


def _fetch(
    client: httpx.Client,
    url: str,
    params: dict[str, Any],
    max_retries: int,
    retry_on: frozenset[int],
) -> httpx.Response:
    delay = 1.0
    last_exc: Exception | None = None

    for attempt in range(max_retries + 1):
        try:
            resp = client.get(url, params=params)
            if resp.status_code in retry_on:
                raise IngestionError(f"HTTP {resp.status_code}")
            resp.raise_for_status()
            return resp
        except (IngestionError, httpx.HTTPStatusError, httpx.TransportError) as exc:
            last_exc = exc
            if attempt < max_retries:
                log.warning(
                    "Attempt %d/%d failed (%s) — retrying in %.1fs",
                    attempt + 1, max_retries + 1, exc, delay,
                )
                time.sleep(delay)
                delay = min(delay * 2, 60.0)

    raise IngestionError(f"All {max_retries + 1} attempts exhausted") from last_exc


def _iter_offset(
    client: httpx.Client,
    url: str,
    base_params: dict[str, Any],
    cfg: OffsetPagination,
    max_retries: int,
    retry_on: frozenset[int],
) -> Generator[tuple[list[dict], int | None], None, None]:
    page = cfg.start_page
    api_total: int | None = None

    while True:
        params = {**base_params, cfg.page_size_param: cfg.page_size, cfg.page_param: page}
        body = _fetch(client, url, params, max_retries, retry_on).json()

        rows: list[dict] = body[cfg.data_key] if cfg.data_key else body
        if api_total is None and cfg.total_key:
            api_total = body.get(cfg.total_key)
        log.debug("Page %d → %d rows (api total: %s)", page, len(rows), api_total)

        if not rows:
            break
        yield rows, api_total

        if api_total is not None and page * cfg.page_size >= api_total:
            break
        if len(rows) < cfg.page_size:
            break

        page += 1


def _iter_cursor(
    client: httpx.Client,
    url: str,
    base_params: dict[str, Any],
    cfg: CursorPagination,
    max_retries: int,
    retry_on: frozenset[int],
) -> Generator[tuple[list[dict], int | None], None, None]:
    cursor: str | None = None
    page_num = 0

    while True:
        params = {**base_params, cfg.page_size_param: cfg.page_size}
        if cursor:
            params[cfg.cursor_param] = cursor

        body = _fetch(client, url, params, max_retries, retry_on).json()
        rows: list[dict] = body[cfg.data_key] if cfg.data_key else body
        page_num += 1

        log.debug("Cursor page %d → %d rows", page_num, len(rows))

        if not rows:
            break

        yield rows, None

        cursor = body.get(cfg.next_cursor_key)
        if not cursor:
            break


def _validate(raw: list[dict], schema: type[T], fail_fast: bool) -> list[T]:
    out: list[T] = []
    errors: list[tuple[int, ValidationError]] = []

    for i, row in enumerate(raw):
        try:
            out.append(schema.model_validate(row))
        except ValidationError as exc:
            if fail_fast:
                raise SchemaValidationError([(i, exc)]) from exc
            errors.append((i, exc))

    if errors:
        raise SchemaValidationError(errors)

    return out


def ingest(
    url: str,
    *,
    schema: type[T],
    token: str | None = None,          
    headers: dict[str, str] | None = None,  
    params: dict[str, Any] | None = None,
    pagination: OffsetPagination | CursorPagination | None = None,
    min_rows: int | None = None,
    max_rows: int | None = None,
    exact_rows: int | None = None,
    max_retries: int = 3,
    timeout: float = 30.0,
    retry_on: frozenset[int] = frozenset({429, 502, 503, 504}),
    fail_fast: bool = False,
) -> IngestionResult[T]:
    """
    Paginate through a REST endpoint, validate every row against `schema`,
    assert row count constraints, and return typed results.

    Args:
        url:         API endpoint URL.
        schema:      Pydantic model class each row is validated against.
        token:       Bearer token — sets Authorization: Bearer <token>.
                     Fetch from Databricks secrets with get_token_from_dbutils().
        headers:     Extra HTTP headers merged on top of the token header.
        params:      Base query parameters appended to every request.
        pagination:  OffsetPagination or CursorPagination instance.
                     Defaults to OffsetPagination().
        min_rows:    Raise RowCountError if fewer rows ingested.
        max_rows:    Raise RowCountError if more rows ingested.
        exact_rows:  Raise RowCountError if row count != this value.
        max_retries: Retry attempts per page on transient failures.
        timeout:     Per-request timeout in seconds.
        retry_on:    HTTP status codes that trigger a retry.
        fail_fast:   Stop at the first schema error instead of collecting all.

    Returns:
        IngestionResult with .rows (typed list), .to_pandas(), .to_spark(),
        .write_delta() helpers.

    Raises:
        IngestionError        – HTTP / connectivity failure after all retries
        SchemaValidationError – one or more rows don't match schema
        RowCountError         – ingested row count violates a constraint
    """
    if pagination is None:
        pagination = OffsetPagination()

    base_params: dict[str, Any] = dict(params or {})
    all_raw: list[dict] = []
    api_total: int | None = None
    pages = 0

    with _http_client(token, headers, timeout) as client:
        if isinstance(pagination, OffsetPagination):
            gen = _iter_offset(client, url, base_params, pagination, max_retries, retry_on)
        else:
            gen = _iter_cursor(client, url, base_params, pagination, max_retries, retry_on)

        for page_rows, reported_total in gen:
            all_raw.extend(page_rows)
            pages += 1
            if reported_total is not None:
                api_total = reported_total

    log.info("Fetched %d rows / %d pages (api reported: %s)", len(all_raw), pages, api_total)

    validated = _validate(all_raw, schema, fail_fast)
    n = len(validated)

    if exact_rows is not None and n != exact_rows:
        raise RowCountError(f"exact={exact_rows}", n)
    if min_rows is not None and n < min_rows:
        raise RowCountError(f"min={min_rows}", n)
    if max_rows is not None and n > max_rows:
        raise RowCountError(f"max={max_rows}", n)

    return IngestionResult(rows=validated, total_pages=pages, api_reported_total=api_total)
