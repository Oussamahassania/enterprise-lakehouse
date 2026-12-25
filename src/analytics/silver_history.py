from delta.tables import DeltaTable
from src.utils.spark_session import get_spark

spark = get_spark("SilverHistory")

history = DeltaTable.forPath(spark, "data/silver/sales").history()
history.select("version", "timestamp", "operation").show(truncate=False)

count = spark.read.format("delta").option("versionAsOf", 0).load("data/silver/sales").count()
print("Rows in version 0:", count)
spark.stop()
