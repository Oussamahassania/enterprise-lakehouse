from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def get_spark(app_name):
    """Spark session with Delta Lake enabled."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    # Adds the Delta jar that matches your installed delta-spark version
    return configure_spark_with_delta_pip(builder).getOrCreate()
