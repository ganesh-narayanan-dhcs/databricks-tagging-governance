"""Helpers for checking required values before processing data."""

from collections.abc import Iterable
from typing import Any


def is_not_blank(value: Any) -> bool:
    """Return True when a value is not None, empty, or only whitespace."""
    return value is not None and str(value).strip() != ""


def missing_required_columns(actual_columns: Iterable[str], required_columns: Iterable[str]) -> list[str]:
    """Return required column names that are absent from actual_columns."""
    actual = set(actual_columns)
    return [column for column in required_columns if column not in actual]


def require_not_blank(value: Any, field_name: str) -> None:
    """Raise ValueError when a required value is blank."""
    if not is_not_blank(value):
        raise ValueError(f"{field_name} is required and cannot be blank.")