from pyspark.sql import SparkSession

spark = (
   SparkSession.builder
   .appName("Entrepriselakehouse")
   .master("local[2]")
   .config("spark.driver.memory","3g")
   .getOrCreate()

)

data = [
     (1,"Laptop",12000),
     (2,"Phone",8000),
     (3,"Tablet",5000),
]

df = spark.createDataFrame(
     data,
     ["product_id","product_name","price"]
)

print("our first spark dataframe")
df.show()

print("total products:",df.count())
spark.stop()
