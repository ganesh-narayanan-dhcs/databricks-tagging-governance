"""Helpers that work with Python records and Spark DataFrames."""

from collections.abc import Iterable
from typing import Any


def records_to_columns(records: Iterable[dict[str, Any]]) -> list[str]:
    """Return sorted, unique column names found in a collection of records."""
    return sorted({column for record in records for column in record})


def select_existing_columns(dataframe: Any, columns: list[str]) -> Any:
    """Return a Spark DataFrame containing only requested columns that exist."""
    existing_columns = [column for column in columns if column in dataframe.columns]
    return dataframe.select(*existing_columns)