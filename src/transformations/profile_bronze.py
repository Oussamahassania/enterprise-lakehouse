from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("ProfileBronze").master("local[2]").getOrCreate()
df = spark.read.parquet("data/bronze/online_retail.parquet")

print("Missing values per column:")
df.select([F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in df.columns]).show()

print("Exact duplicate rows:", df.count() - df.distinct().count())
print("Cancellations:", df.filter(F.col("InvoiceNo").startswith("C")).count())
print("Quantity <= 0:", df.filter(F.col("Quantity") <= 0).count())
print("UnitPrice <= 0:", df.filter(F.col("UnitPrice") <= 0).count())

spark.stop()
