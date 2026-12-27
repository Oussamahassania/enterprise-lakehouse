import pytest
from src.utils.spark_session import get_spark


@pytest.fixture(scope="session", autouse=True)
def spark_session():
    """One Delta-enabled Spark session shared by every test file."""
    spark = get_spark("Tests")
    yield spark
    spark.stop()
