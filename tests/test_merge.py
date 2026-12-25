import pytest
from src.transformations.merge_updates import merge_sales, KEY
from src.utils.spark_session import get_spark


@pytest.fixture(scope="module")
def spark():
    session = get_spark("MergeTest")
    yield session
    session.stop()


def lines(spark, values):
    return spark.sql(f"""
        SELECT InvoiceNo, StockCode, CAST(LineNo AS INT) AS LineNo, CAST(Quantity AS BIGINT) AS Quantity,
               CAST(UnitPrice AS DOUBLE) AS UnitPrice, CAST(LineTotal AS DOUBLE) AS LineTotal
        FROM VALUES {values} AS t(InvoiceNo, StockCode, LineNo, Quantity, UnitPrice, LineTotal)
    """)


@pytest.fixture()
def target(spark, tmp_path):
    path = str(tmp_path / "sales")
    lines(spark, """
        ('1', 'A', 1, 6,  2.0, 12.0),
        ('5', 'D', 1, 1,  3.0, 3.0),
        ('5', 'D', 2, 3,  3.0, 9.0)
    """).write.format("delta").save(path)
    return path


UPDATES = """
    ('5', 'D', 2, 10, 3.0, 30.0),
    ('9', 'Z', 1, 2,  1.5, 3.0),
    ('1', 'A', 1, 6,  2.0, 12.0)
"""


def test_merge_updates_inserts_and_never_duplicates(spark, target):
    metrics = merge_sales(spark, target, lines(spark, UPDATES))

    result = spark.read.format("delta").load(target)
    assert result.count() == 4                                    # 3 existing + 1 new
    assert result.select(*KEY).distinct().count() == 4            # no duplicate keys
    corrected = result.filter("InvoiceNo = '5' AND LineNo = 2").first()
    assert (corrected.Quantity, corrected.LineTotal) == (10, 30.0)
    assert int(metrics["numTargetRowsInserted"]) == 1
    assert int(metrics["numTargetRowsUpdated"]) == 1              # the unchanged row is left alone


def test_merge_is_idempotent(spark, target):
    merge_sales(spark, target, lines(spark, UPDATES))
    metrics = merge_sales(spark, target, lines(spark, UPDATES))   # the same file arrives again

    assert spark.read.format("delta").load(target).count() == 4
    assert int(metrics["numTargetRowsInserted"]) == 0
    assert int(metrics["numTargetRowsUpdated"]) == 0


def test_duplicate_keys_in_updates_are_rejected(spark, target):
    bad = lines(spark, "('9', 'Z', 1, 2, 1.5, 3.0), ('9', 'Z', 1, 5, 1.5, 7.5)")
    with pytest.raises(ValueError):
        merge_sales(spark, target, bad)
