from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("SilverToGold").master("local[2]").getOrCreate()
sales = spark.read.parquet("data/silver/sales")
cancellations = spark.read.parquet("data/silver/cancellations")

# 1. Monthly revenue: before and after cancellations
monthly = (
    sales.unionByName(cancellations)
    .groupBy(F.date_format("InvoiceDate", "yyyy-MM").alias("month"))
    .agg(
        F.round(F.sum(F.when(F.col("Quantity") > 0, F.col("LineTotal")).otherwise(0)), 2).alias("gross_revenue"),
        F.round(F.sum("LineTotal"), 2).alias("net_revenue"),
    )
    .orderBy("month")
)

# 2. Product performance (real product codes start with 5 digits)
products = (
    sales.filter(F.col("StockCode").rlike("^[0-9]{5}"))
    .groupBy("StockCode")
    .agg(
        F.max("Description").alias("description"),
        F.sum("Quantity").alias("units_sold"),
        F.round(F.sum("LineTotal"), 2).alias("revenue"),
    )
    .orderBy(F.desc("revenue"))
)

# 3. Customer summary (only rows with a known customer)
customers = (
    sales.filter(F.col("CustomerID").isNotNull())
    .groupBy("CustomerID")
    .agg(
        F.countDistinct("InvoiceNo").alias("orders"),
        F.round(F.sum("LineTotal"), 2).alias("total_spent"),
        F.max("InvoiceDate").alias("last_purchase"),
    )
    .orderBy(F.desc("total_spent"))
)

for name, table in {"monthly_revenue": monthly, "products": products, "customers": customers}.items():
    table.write.mode("overwrite").parquet(f"data/gold/{name}")
    print(name)
    table.show(13, truncate=False)

spark.stop()
