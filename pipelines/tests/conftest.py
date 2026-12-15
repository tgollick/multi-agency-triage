from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from pipelines.spark import spark_session


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    with spark_session(app_name="pipelines-pytest", master="local[1]") as session:
        yield session
