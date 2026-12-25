import pytest
from pyspark.sql import SparkSession, functions as F
from src.transformations.bronze_to_silver import transform
from src.validation.check_silver import run_checks


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").getOrCreate()
    yield session
    session.stop()


@pytest.fixture()
def data(spark):
    """A tiny Bronze table, and the Silver tables built from it by the real transform()."""
    bronze = spark.sql("""
        SELECT InvoiceNo, StockCode, Description, CAST(Quantity AS BIGINT) AS Quantity,
               CAST(InvoiceDate AS TIMESTAMP_NTZ) AS InvoiceDate,
               CAST(UnitPrice AS DOUBLE) AS UnitPrice, CustomerID, Country
        FROM VALUES
          ('1',  'A', 'LAMP', 6,  '2010-12-01 08:26:00', 2.55, '17850', 'UK'),
          ('2',  'B', 'CUP',  2,  '2010-12-01 09:00:00', 1.00, NULL,    'UK'),
          ('C3', 'A', 'LAMP', -1, '2010-12-02 10:00:00', 2.55, '17850', 'UK'),
          ('4',  'C', 'BOWL', 1,  '2010-12-02 11:00:00', 0.00, '17850', 'UK')
        AS t(InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country)
    """)
    t = transform(bronze)
    return bronze, t["sales"], t["cancellations"], t["rejected"]


def test_good_data_passes(data):
    bronze, sales, cancellations, rejected = data
    assert run_checks(sales, cancellations, rejected, bronze) == []


def test_duplicate_line_key_is_caught(data):
    bronze, sales, cancellations, rejected = data
    failures = run_checks(sales.unionByName(sales), cancellations, rejected, bronze)
    assert "sales: (InvoiceNo, StockCode, LineNo) is unique" in failures


def test_negative_quantity_in_sales_is_caught(data):
    bronze, sales, cancellations, rejected = data
    bad_sales = sales.withColumn("Quantity", F.lit(-5).cast("bigint"))
    failures = run_checks(bad_sales, cancellations, rejected, bronze)
    assert "sales: no Quantity <= 0" in failures


def test_lost_rows_are_caught(data):
    bronze, sales, cancellations, rejected = data
    failures = run_checks(sales, cancellations.limit(0), rejected, bronze)
    assert "row counts reconcile: Silver total = Bronze unique rows" in failures


def test_wrong_line_total_is_caught(data):
    bronze, sales, cancellations, rejected = data
    bad_sales = sales.withColumn("LineTotal", F.lit(999.0))
    failures = run_checks(bad_sales, cancellations, rejected, bronze)
    assert "sales: LineTotal = Quantity x UnitPrice" in failures
