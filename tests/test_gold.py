import pytest
from pyspark.sql import SparkSession
from src.transformations.silver_to_gold import build_gold

COLUMNS = "InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country, LineTotal"


def make_table(spark, rows):
    return spark.sql(f"""
        SELECT InvoiceNo, StockCode, Description, CAST(Quantity AS BIGINT) AS Quantity,
               CAST(InvoiceDate AS TIMESTAMP_NTZ) AS InvoiceDate, CAST(UnitPrice AS DOUBLE) AS UnitPrice,
               CustomerID, Country, CAST(LineTotal AS DOUBLE) AS LineTotal
        FROM VALUES {rows} AS t({COLUMNS})
    """)


@pytest.fixture(scope="module")
def gold():
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    sales = make_table(spark, """
        ('1', '22423',  'CAKESTAND', 10, '2010-12-01 08:00:00', 10.0, 'C1',  'UK', 100.0),
        ('2', '22423',  'CAKESTAND', 5,  '2011-01-05 09:00:00', 10.0, 'C1',  'UK', 50.0),
        ('3', 'POST',   'POSTAGE',   1,  '2011-01-06 09:00:00', 15.0, NULL,  'UK', 15.0),
        ('4', '85123A', 'HEART',     2,  '2011-01-07 09:00:00', 5.0,  'C2',  'UK', 10.0)
    """)
    cancellations = make_table(spark, """
        ('C5', '22423',  'CAKESTAND', -2, '2011-01-10 10:00:00', 10.0, 'C1', 'UK', -20.0),
        ('C6', '85123A', 'HEART',     -1, '2011-01-11 10:00:00', 5.0,  'C3', 'UK', -5.0)
    """)
    yield build_gold(sales, cancellations)
    spark.stop()


def test_monthly_revenue_gross_and_net(gold):
    rows = {r.month: r for r in gold["monthly_revenue"].collect()}
    assert rows["2010-12"].gross_revenue == pytest.approx(100.0)
    assert rows["2010-12"].net_revenue == pytest.approx(100.0)
    assert rows["2011-01"].gross_revenue == pytest.approx(75.0)   # 50 + 15 + 10
    assert rows["2011-01"].net_revenue == pytest.approx(50.0)     # 75 - 20 - 5


def test_products_are_net_of_cancellations_and_exclude_postage(gold):
    rows = {r.StockCode: r for r in gold["products"].collect()}
    assert set(rows) == {"22423", "85123A"}                        # POST is not a product
    assert rows["22423"].net_units == 13                           # 10 + 5 - 2
    assert rows["22423"].net_revenue == pytest.approx(130.0)       # 150 - 20
    assert rows["85123A"].net_revenue == pytest.approx(5.0)        # 10 - 5


def test_customers_are_net_and_exclude_unknown_ids(gold):
    rows = {r.CustomerID: r for r in gold["customers"].collect()}
    assert set(rows) == {"C1", "C2"}                               # no NULL customer, and C3 never purchased
    assert rows["C1"].orders == 2
    assert rows["C1"].net_spent == pytest.approx(130.0)
    assert str(rows["C1"].last_purchase) == "2011-01-05 09:00:00"  # the cancellation date is ignored
