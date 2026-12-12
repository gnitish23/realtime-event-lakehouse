import shutil

import pytest


@pytest.fixture(scope="session")
def spark():
    """Local Spark session for batch-mode transform tests (no Kafka, no Delta needed)."""
    if shutil.which("java") is None:
        pytest.skip("Java is required to run the Spark tests")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
