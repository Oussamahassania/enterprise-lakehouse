from delta.tables import DeltaTable
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark

spark = get_spark("MergeMetrics")
m = F.col("operationMetrics")
(
    DeltaTable.forPath(spark, "data/silver/sales").history()
    .filter("operation = 'MERGE'")
    .select("version",
            m["numTargetRowsInserted"].alias("inserted"),
            m["numTargetRowsUpdated"].alias("updated"))
    .orderBy("version").show()
)
spark.stop()
