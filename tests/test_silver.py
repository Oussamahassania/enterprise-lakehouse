from pyspark.sql import SparkSession
from src.transformations.bronze_to_silver import transform


def test_silver_rules():
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    bronze = spark.sql("""
        SELECT InvoiceNo, StockCode, Description, CAST(Quantity AS BIGINT) AS Quantity,
               CAST(InvoiceDate AS TIMESTAMP_NTZ) AS InvoiceDate, CAST(UnitPrice AS DOUBLE) AS UnitPrice,
               CustomerID, Country
        FROM VALUES
          ('1',  'A', ' LAMP ', 6,  '2010-12-01 08:26:00', 2.55, '17850', 'UK'),
          ('1',  'A', ' LAMP ', 6,  '2010-12-01 08:26:00', 2.55, '17850', 'UK'),
          ('2',  'B', NULL,     1,  '2010-12-01 09:00:00', 1.00, NULL,    'UK'),
          ('C3', 'A', 'LAMP',   -1, '2010-12-02 10:00:00', 2.55, '17850', 'UK'),
          ('4',  'C', 'CUP',    1,  '2010-12-02 11:00:00', 0.00, '17850', 'UK'),
          ('5',  'D', 'MUG',    1,  '2010-12-03 09:00:00', 3.00, '17850', 'UK'),
          ('5',  'D', 'MUG',    3,  '2010-12-03 09:00:00', 3.00, '17850', 'UK')
        AS t(InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country)
    """)

    tables = transform(bronze)

    assert tables["sales"].count() == 4           # exact duplicate removed, two MUG lines kept
    assert tables["cancellations"].count() == 1
    assert tables["rejected"].count() == 1        # price is zero
    lamp = tables["sales"].filter("InvoiceNo = '1'").first()
    assert lamp.Description == "LAMP"             # spaces trimmed
    assert lamp.LineTotal == 15.3
    mug_lines = [r.LineNo for r in tables["sales"].filter("InvoiceNo = '5'").orderBy("Quantity").collect()]
    assert mug_lines == [1, 2]                    # same invoice and product get different line numbers
    spark.stop()
