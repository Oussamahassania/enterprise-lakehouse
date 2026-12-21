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

# Sales and cancellations together; negative lines subtract from the totals
all_lines = sales.unionByName(cancellations)

# 2. Product performance, net of cancellations
products = (
    all_lines.filter(F.col("StockCode").rlike("^[0-9]{5}"))
    .groupBy("StockCode")
    .agg(
        F.max("Description").alias("description"),
        F.sum("Quantity").alias("net_units"),
        F.round(F.sum("LineTotal"), 2).alias("net_revenue"),
    )
    .orderBy(F.desc("net_revenue"))
)

# 3. Customer summary, net of cancellations
is_purchase = F.col("Quantity") > 0
customers = (
    all_lines.filter(F.col("CustomerID").isNotNull())
    .groupBy("CustomerID")
    .agg(
        F.countDistinct(F.when(is_purchase, F.col("InvoiceNo"))).alias("orders"),
        F.round(F.sum("LineTotal"), 2).alias("net_spent"),
        F.max(F.when(is_purchase, F.col("InvoiceDate"))).alias("last_purchase"),
    )
    .filter(F.col("orders") > 0)
    .orderBy(F.desc("net_spent"))
)

for name, table in {"monthly_revenue": monthly, "products": products, "customers": customers}.items():
    table.write.mode("overwrite").parquet(f"data/gold/{name}")
    print(name)
    table.show(13, truncate=False)

spark.stop()
