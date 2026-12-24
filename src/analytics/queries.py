from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Analytics").master("local[2]").getOrCreate()
for name in ["monthly_revenue","products","customers"]:
    spark.read.parquet(f"data/gold/{name}").createOrReplaceTempView(name)

print("Month-over-month growth")

spark.sql("""
    SELECT month, net_revenue,
           ROUND(100 * (net_revenue / LAG(net_revenue) OVER (ORDER BY month) - 1),1) AS growth_pct
    FROM monthly_revenue
    WHERE month < '2011-12'   --December 2011 is incomplete
    ORDER BY month
    """).show()
    
print("Share of identified-customer revenue from the top 10 customers")
spark.sql("""
    WITH top10 AS (
          SELECT net_spent FROM customers ORDER BY net_spent DESC LIMIT 10
    )
    
    SELECT ROUND(100 * SUM(net_spent) / (SELECT SUM(net_spent) FROM customers),1) AS top10_pct
    FROM top10
    """).show()

spark.stop()
