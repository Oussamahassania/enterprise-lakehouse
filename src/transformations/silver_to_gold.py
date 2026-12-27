from src.utils.spark_session import get_spark
from pyspark.sql import SparkSession, functions as F


def build_gold(sales, cancellations):
    """Build the three Gold tables, net of cancellations."""
    all_lines = sales.unionByName(cancellations)

    monthly = (
        all_lines
        .groupBy(F.date_format("InvoiceDate", "yyyy-MM").alias("month"))
        .agg(
            F.round(F.sum(F.when(F.col("Quantity") > 0, F.col("LineTotal")).otherwise(0)), 2).alias("gross_revenue"),
            F.round(F.sum("LineTotal"), 2).alias("net_revenue"),
        )
        .orderBy("month")
    )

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

    return {"monthly_revenue": monthly, "products": products, "customers": customers}


def main():
    spark = get_spark("SilverToGold")
    sales = spark.read.format("delta").load("data/silver/sales")
    cancellations = spark.read.format("delta").load("data/silver/cancellations")

    for name, table in build_gold(sales, cancellations).items():
        table.write.format("delta").mode("overwrite").save(f"data/gold/{name}")
        print(name)
        table.show(13, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
