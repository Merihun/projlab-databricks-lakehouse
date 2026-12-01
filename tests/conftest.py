"""Test fixtures. Step "Git folder and testable layout": write the ``spark`` fixture here.

It must be session-scoped (one JVM for the whole test run), run in local mode, and be configured for Delta
Lake with ``configure_spark_with_delta_pip``. tests/test_smoke.py passes once it is right.
"""

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("fernhill-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
