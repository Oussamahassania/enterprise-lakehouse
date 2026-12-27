from delta.tables import DeltaTable
import sys
from src.utils.spark_session import get_spark

PATH = sys.argv[1] if len(sys.argv) > 1 else "data/silver/sales"

spark = get_spark("SilverHistory")

history = DeltaTable.forPath(spark, PATH).history()
history.select("version", "timestamp", "operation").show(truncate=False)

count = spark.read.format("delta").option("versionAsOf", 0).load(PATH).count()
print("Rows in version 0:", count)
spark.stop()
