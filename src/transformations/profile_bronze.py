from pyspark.sql import functions as F
from src.utils.bronze import read_bronze_initial
from src.utils.spark_session import get_spark

spark = get_spark("ProfileBronze")
df = read_bronze_initial(spark)

print("Missing values per column:")
df.select([F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in df.columns]).show()

print("Exact duplicate rows:", df.count() - df.distinct().count())
print("Cancellations:", df.filter(F.col("InvoiceNo").startswith("C")).count())
print("Quantity <= 0:", df.filter(F.col("Quantity") <= 0).count())
print("UnitPrice <= 0:", df.filter(F.col("UnitPrice") <= 0).count())

spark.stop()
