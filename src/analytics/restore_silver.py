import sys
from delta.tables import DeltaTable
from src.utils.spark_session import get_spark

version = int(sys.argv[1])
spark = get_spark("RestoreSilver")
print("Restoring Silver sales to version", version, "...")
DeltaTable.forPath(spark, "data/silver/sales").restoreToVersion(version)
print("Restored rows:", spark.read.format("delta").load("data/silver/sales").count())
spark.stop()
