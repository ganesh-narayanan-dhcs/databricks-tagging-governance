"""Reusable helpers for reading data from JDBC sources."""

from collections.abc import Mapping
from typing import Any


def get_jdbc_config(
    dbutils: Any,
    scope_name: str,
    jdbc_user_key: str,
    jdbc_password_key: str,
    jdbc_url_key: str,
    jdbc_driver_class: str,
) -> dict[str, str]:
    """Read JDBC credentials from a Databricks secret scope."""
    return {
        "url": dbutils.secrets.get(scope=scope_name, key=jdbc_url_key),
        "user": dbutils.secrets.get(scope=scope_name, key=jdbc_user_key),
        "password": dbutils.secrets.get(scope=scope_name, key=jdbc_password_key),
        "driver": jdbc_driver_class,
    }


def read_from_jdbc(
    spark: Any,
    jdbc_config: Mapping[str, str],
    dbtable_expression: str,
) -> Any:
    """Load a table or SQL subquery from a JDBC source into a Spark DataFrame."""
    return (
        spark.read
        .format("jdbc")
        .option("url", jdbc_config["url"])
        .option("user", jdbc_config["user"])
        .option("password", jdbc_config["password"])
        .option("driver", jdbc_config["driver"])
        .option("dbtable", dbtable_expression)
        .load()
    )
