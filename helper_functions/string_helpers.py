"""Helpers for cleaning and formatting text values."""


def to_snake_case(value: str) -> str:
    """Convert text such as 'My Column Name' to 'my_column_name'."""
    return "_".join(value.strip().lower().split())


def to_title_case(value: str) -> str:
    """Convert text such as 'my column name' to 'My Column Name'."""
    return value.strip().title()


def truncate_text(value: str, max_length: int) -> str:
    """Shorten text to max_length characters, adding an ellipsis when needed."""
    if max_length < 0:
        raise ValueError("max_length must be zero or greater.")
    if len(value) <= max_length:
        return value
    if max_length <= 3:
        return value[:max_length]
    return value[: max_length - 3] + "..."