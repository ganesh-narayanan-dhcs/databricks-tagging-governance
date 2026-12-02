"""Helpers for common date and timestamp conversions."""

from datetime import date, datetime, timedelta


def to_iso_date(value: date | datetime) -> str:
    """Return a date or datetime as an ISO date string such as '2026-09-24'."""
    return value.date().isoformat() if isinstance(value, datetime) else value.isoformat()


def days_between(start_date: date, end_date: date) -> int:
    """Return the number of days from start_date to end_date."""
    return (end_date - start_date).days


def add_days(value: date, number_of_days: int) -> date:
    """Return the date a specified number of days before or after value."""
    return value + timedelta(days=number_of_days)