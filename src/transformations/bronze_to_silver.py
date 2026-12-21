from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("BronzeToSilver").master("local[2]").getOrCreate()

#read bronze
bronze = spark.read.parquet("data/bronze/online_retail.parquet")
df = bronze.dropDuplicates()

for c in ["InvoiceNo","stockCode","Description","Country"]:
    df = df.withColumn(c, F.trim(F.col(c)))
    
df = df.fillna({"Description":"UNKNOWN"})

df = df.withColumn("LineTotal",F.round(F.col("Quantity") * F.col("UnitPrice"),2))

is_cancel = F.col("InvoiceNo").startswith("C")
is_valid = (F.col("Quantity") > 0) & (F.col("UnitPrice") > 0)

tables = {
     "cancellations": df.filter(is_cancel),
     "sales": df.filter(~is_cancel & is_valid),
     "rejected" : df.filter(~is_cancel & ~is_valid),
     
}

total = 0
for name,table in tables.items():
    path = f"data/silver/{name}"
    table.write.mode("overwrite").parquet(path)
    count = spark.read.parquet(path).count()
    total+=count
    print(f"{name}: {count}")
    
print("Bronze rows:", bronze.count())
print("Duplicates removed", bronze.count() - total)

spark.stop()    
