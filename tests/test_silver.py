from pyspark.sql import SparkSession
from src.transformations.bronze_to_silver import transform


def test_silver_rules():
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    bronze = spark.sql("""
        SELECT * FROM VALUES
          ('1',  'A', ' LAMP ', 6,  2.55D, 'UK'),
          ('1',  'A', ' LAMP ', 6,  2.55D, 'UK'),
          ('2',  'B', NULL,     1,  1.00D, 'UK'),
          ('C3', 'A', 'LAMP',   -1, 2.55D, 'UK'),
          ('4',  'C', 'CUP',    1,  0.00D, 'UK')
        AS t(InvoiceNo, StockCode, Description, Quantity, UnitPrice, Country)
    """)

    tables = transform(bronze)

    assert tables["sales"].count() == 2          # duplicate removed
    assert tables["cancellations"].count() == 1
    assert tables["rejected"].count() == 1        # price is zero
    lamp = tables["sales"].filter("InvoiceNo = '1'").first()
    assert lamp.Description == "LAMP"             # spaces trimmed
    assert lamp.LineTotal == 15.3
    spark.stop()
