"""PySpark pandas/Arrow round trips in a local-mode Spark session.

smoke-spark-runtime.sh runs this inside the image. It covers the two failures
seen without pandas and pyarrow: DataFrame.toPandas() ("Pandas >= 1.0.5 must
be installed") and Marimo's table viewer on a Spark DataFrame ("No module
named 'pyarrow'"). The pandas UDF runs in a Spark Python worker, the same
code path as an executor.
"""

import datetime
import decimal

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import pandas_udf

ROWS = 1000
ARROW = "spark.sql.execution.arrow.pyspark.enabled"
# Fail instead of silently falling back to the non-Arrow path.
FALLBACK = "spark.sql.execution.arrow.pyspark.fallback.enabled"

spark = (
    SparkSession.builder.master("local[2]")
    .appName("orchestera-smoke-pandas")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config(FALLBACK, "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def typed_frame():
    return (
        spark.range(ROWS)
        .withColumn("x", F.col("id") * 0.5)
        .withColumn("s", F.concat(F.lit("row-"), F.col("id").cast("string")))
        .withColumn("d", F.date_add(F.lit(datetime.date(2026, 1, 1)), F.col("id").cast("int")))
        .withColumn("ts", F.timestamp_seconds(F.col("id") + 1_767_225_600))  # 2026-01-01Z
        .withColumn("dec", (F.col("id") / 100).cast("decimal(10,2)"))
        .withColumn("n", F.when(F.col("id") % 7 == 0, None).otherwise(F.col("id")))
    )


expected = None
for arrow in ("true", "false"):
    spark.conf.set(ARROW, arrow)

    # Spark -> pandas.
    pdf = typed_frame().toPandas()
    assert len(pdf) == ROWS, (arrow, len(pdf))
    assert pdf["id"].sum() == ROWS * (ROWS - 1) // 2, arrow
    assert pdf["s"].iloc[3] == "row-3", arrow
    assert pdf["d"].iloc[1] == datetime.date(2026, 1, 2), arrow
    # PySpark 3.5 keeps pyarrow's unit: with pyarrow >= 13 the Arrow path gives
    # datetime64[us], the non-Arrow path datetime64[ns]. The values are equal.
    unit = "us" if arrow == "true" else "ns"
    assert str(pdf["ts"].dtype) == f"datetime64[{unit}]", (arrow, pdf["ts"].dtype)
    pdf["ts"] = pdf["ts"].astype("datetime64[ns]")
    assert pdf["ts"].iloc[1] == pd.Timestamp("2026-01-01 00:00:01"), arrow
    assert pdf["dec"].iloc[150] == decimal.Decimal("1.50"), arrow
    assert pdf["n"].isna().sum() == len(range(0, ROWS, 7)), arrow
    if expected is None:
        expected = pdf
    else:
        pd.testing.assert_frame_equal(pdf, expected)

    # pandas -> Spark, inferred and explicit schema.
    src = pd.DataFrame(
        {
            "k": range(ROWS),
            "v": [i * 1.5 for i in range(ROWS)],
            "name": [f"n{i}" for i in range(ROWS)],
            "ts": pd.date_range("2026-01-01", periods=ROWS, freq="min"),
        }
    )
    sdf = spark.createDataFrame(src)
    assert sdf.count() == ROWS, arrow
    assert sdf.agg(F.sum("v")).first()[0] == sum(i * 1.5 for i in range(ROWS)), arrow
    back = sdf.toPandas()
    back["ts"] = back["ts"].astype("datetime64[ns]")
    pd.testing.assert_frame_equal(back, src, check_dtype=False)
    sdf2 = spark.createDataFrame(src, "k long, v double, name string, ts timestamp")
    assert sdf2.filter(F.col("name") == "n42").first()["k"] == 42, arrow
    print(f"toPandas/createDataFrame ok ({ARROW}={arrow})")


# A scalar pandas UDF and a grouped applyInPandas, run by Python workers.
@pandas_udf("double")
def plus_one(v: pd.Series) -> pd.Series:
    return v + 1


def summarize(pdf: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({"g": [pdf["g"].iloc[0]], "total": [pdf["id"].sum()]})


@pandas_udf("timestamp")
def next_day(ts: pd.Series) -> pd.Series:
    return ts + pd.Timedelta(days=1)


spark.conf.set(ARROW, "true")
shifted = typed_frame().select("ts", next_day("ts").alias("t1")).toPandas()
assert ((shifted["t1"] - shifted["ts"]) == pd.Timedelta(days=1)).all(), shifted
total = spark.range(ROWS).select(plus_one(F.col("id").cast("double")).alias("p")).agg(F.sum("p")).first()[0]
assert total == ROWS * (ROWS - 1) / 2 + ROWS, total
groups = (
    spark.range(ROWS)
    .withColumn("g", F.col("id") % 3)
    .groupBy("g")
    .applyInPandas(summarize, "g long, total long")
    .orderBy("g")
    .toPandas()
)
assert groups["total"].sum() == ROWS * (ROWS - 1) // 2, groups
print("pandas UDFs ok")

# Marimo's table viewer for a Spark DataFrame (what a notebook cell shows).
import marimo as mo
from marimo._plugins.ui._impl.table import SearchTableArgs

table = mo.ui.table.lazy(typed_frame())
table._mime_()
page = table._search(SearchTableArgs(page_size=10, page_number=0))
assert "row-0" in str(page.data), page.data
page = table._search(SearchTableArgs(page_size=10, page_number=0, query="row-42"))
assert "row-42" in str(page.data), page.data
print("marimo table ok")

spark.stop()
print("PySpark pandas/Arrow smoke test passed")
