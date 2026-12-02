"""Shared pytest fixtures for PySpark unit tests.

Tests live per bundle under ``bundles/<bundle>/tests/``. Each bundle's tests are
run in their OWN pytest process by ``test.sh``, with only that bundle's source
tree on ``PYTHONPATH`` (mirroring the Databricks runtime, which puts each source
file's own directory on ``sys.path``). Running each bundle in isolation is what
keeps bundles with duplicate top-level module names (e.g. two ``synthetic_data``
packages) or bare imports (``import generic_helpers``) from colliding in a single
shared ``sys.path``.

Because that path setup is handled per-process by ``test.sh``, this conftest
deliberately does NOT manipulate ``sys.path`` itself — it only provides fixtures:

  * ``spark``        — a session-scoped local SparkSession.
  * ``load_fixture`` — load a JSON/CSV file from the ``fixtures/`` directory that
                       sits next to the requesting test into a Spark DataFrame.

Do not run ``pytest`` bare from the repo root: that would collect every bundle's
tests into one process and reintroduce the cross-bundle collisions. Use
``./test.sh`` (or, for a single bundle, ``./test.sh <bundle>``, which builds the
same per-bundle PYTHONPATH that CI uses).
"""

import csv
import json
from pathlib import Path

import pytest


@pytest.fixture(scope="session")
def spark():
    # Imported lazily so pure-Python tests can run without pyspark/a JVM installed.
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("dab-unit-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def load_fixture(spark, request):
    """Load a JSON or CSV fixture into a Spark DataFrame.

    The file is resolved from a ``fixtures/`` directory alongside the requesting
    test, searching from the test's directory up to (and including) its own
    ``tests/`` directory but no higher. That bound keeps fixture ownership isolated
    per bundle — a missing fixture raises ``FileNotFoundError`` instead of falling
    through to another bundle's ``bundles/<bundle>/tests/fixtures/``. JSON files must
    contain a list of row objects; CSV files are read with a header row::

        def test_uses_fixture(load_fixture):
            df = load_fixture("claims_sample.json")
            assert df.count() >= 1
    """

    def _loader(filename):
        start = Path(str(request.fspath)).parent
        path = None
        for base in [start, *start.parents]:
            candidate = base / "fixtures" / filename
            if candidate.exists():
                path = candidate
                break
            # Stop at the bundle's own tests/ dir so a missing fixture never falls
            # through to another bundle's fixtures/ higher up the tree.
            if base.name == "tests":
                break
        if path is None:
            raise FileNotFoundError(
                f"fixture {filename!r} not found in a fixtures/ dir near {start}"
            )
        suffix = path.suffix.lower()
        if suffix == ".json":
            rows = json.loads(path.read_text())
            return spark.createDataFrame(rows)
        if suffix == ".csv":
            with path.open(newline="") as f:
                rows = list(csv.DictReader(f))
            return spark.createDataFrame(rows)
        raise ValueError(f"Unsupported fixture type for {filename!r} (use .json or .csv)")

    return _loader
