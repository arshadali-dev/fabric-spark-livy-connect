"""Opt-in, read-only Fabric checks using generated data, not user tables."""

import math
import os
import runpy
from collections.abc import Iterator
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from dotenv import dotenv_values
from pyspark.errors import PySparkException
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.window import Window

from fabric.spark.livy.connect import FabricSparkSession

pytestmark = pytest.mark.skipif(
    os.getenv("FABRIC_CONNECT_LIVE_TESTS") != "1",
    reason="Set FABRIC_CONNECT_LIVE_TESTS=1 to authorize live Fabric execution.",
)


@pytest.fixture(scope="module")
def live_spark() -> Iterator[FabricSparkSession]:
    settings = dotenv_values(Path(__file__).resolve().parents[1] / ".env")

    def setting(name: str) -> str | None:
        return os.getenv(name) or settings.get(name)

    workspace = setting("FABRIC_WORKSPACE_ID")
    lakehouse = setting("FABRIC_LAKEHOUSE_ID")
    if not workspace or not lakehouse:
        pytest.fail("Live checks require FABRIC_WORKSPACE_ID and FABRIC_LAKEHOUSE_ID.")
    with FabricSparkSession(
        livy_client=os.getenv("FABRIC_CONNECT_LIVE_LIVY_CLIENT", "sdk"),
        workspace_id=workspace,
        lakehouse_id=lakehouse,
        environment_id=setting("FABRIC_ENVIRONMENT_ID"),
        authentication="azure-cli",
        livy_session_reuse=False,
    ) as spark:
        yield spark


def test_live_basic_workflows_and_results(live_spark: FabricSparkSession) -> None:
    numbers = live_spark.range(1, 11).withColumn("squared", F.col("id") * F.col("id"))
    assert [tuple(row) for row in numbers.orderBy("id").collect()] == [
        (i, i * i) for i in range(1, 11)
    ]
    assert numbers.columns == ["id", "squared"]
    assert numbers.count() == 10
    assert numbers.orderBy("id").first().id == 1
    assert numbers.orderBy("id").take(2)[1].squared == 4
    assert numbers.toArrow().num_rows == 10
    assert numbers.orderBy("id").toPandas()["squared"].tolist() == [
        i * i for i in range(1, 11)
    ]
    assert numbers.filter("id < 0").collect() == []
    assert numbers.filter("id < 0").toPandas().empty
    assert live_spark.range(0).select().collect() == []
    assert len(live_spark.range(3).select().collect()) == 3
    assert live_spark.range(1, 4).selectExpr("id + 1 AS next").orderBy("next").toArrow()[
        "next"
    ].to_pylist() == [2, 3, 4]
    renamed = numbers.withColumnRenamed("id", "number").drop("squared")
    assert renamed.columns == ["number"]
    assert numbers.limit(2).offset(1).first().id == 2


def test_live_decimal_literal_precision(live_spark: FabricSparkSession) -> None:
    spark = live_spark
    values = [Decimal("1.23"), Decimal("-0.001"), Decimal("12345678901"), Decimal("1E-38")]
    row = spark.range(1).select(*[
        F.lit(value).alias(f"v{index}") for index, value in enumerate(values)
    ]).first()
    assert tuple(row) == tuple(values)
    prices = spark.sql(
        "SELECT * FROM VALUES (CAST(19.99 AS DECIMAL(10,2))), "
        "(CAST(20.00 AS DECIMAL(10,2))) AS t(price)"
    )
    assert prices.filter(F.col("price") == Decimal("19.99")).first().price == Decimal("19.99")
    assert [r.amount for r in prices.select(
        (F.col("price") * Decimal("0.05")).alias("amount"),
    ).orderBy("amount").collect()] == [Decimal("0.9995"), Decimal("1.0000")]


def test_live_large_integer_fills(live_spark: FabricSparkSession) -> None:
    spark, value = live_spark, 2**53 + 1
    frame = spark.sql(
        "SELECT CAST(NULL AS BIGINT) AS id, CAST(NULL AS STRING) AS label, "
        "CAST(NULL AS DECIMAL(20,0)) AS amount, CAST(NULL AS BOOLEAN) AS flag"
    )
    for filled in (
        frame.fillna({"id": value}),
        frame.fillna(value, subset=["id", "label"]),
        frame.fillna(value),
    ):
        row = filled.first()
        assert row.id == value and row.label is None and row.flag is None
    assert frame.fillna(value).first().amount == Decimal(value)
    quoted = spark.sql(
        "SELECT CAST(NULL AS BIGINT) AS `a.b`, CAST(NULL AS BIGINT) AS `a``b`"
    )
    assert tuple(quoted.fillna(value).first()) == (value, value)
    assert frame.fillna(-(2**63) + 1, subset=["id"]).first().id == -(2**63) + 1


def test_live_numeric_unary_functions(live_spark: FabricSparkSession) -> None:
    rows = live_spark.range(3).select(
        F.bitwise_not("id").alias("bits"),
        F.positive("id").alias("positive"),
        (~(F.col("id") > 0)).alias("logical"),
    ).orderBy("positive").collect()
    assert [tuple(row) for row in rows] == [(-1, 0, True), (-2, 1, False), (-3, 2, False)]


def test_live_approx_count_distinct_with_rsd(live_spark: FabricSparkSession) -> None:
    frame = live_spark.range(100)
    assert frame.agg(F.approx_count_distinct("id", 0.1).alias("n")).first().n == 101
    assert frame.agg(F.approx_count_distinct("id").alias("n")).first().n == 103
    assert frame.count() == 100


def test_live_partitioning_sampling_and_summaries(live_spark: FabricSparkSession) -> None:
    frame = live_spark.range(20).withColumn("group", F.col("id") % 3)
    for shaped in (
        frame.repartition(4), frame.repartition(3, "group"), frame.repartition("group"),
        frame.coalesce(1), frame.repartitionByRange(2, "id"),
        frame.repartitionById(3, F.col("group").cast("int")),
    ):
        assert sorted(row.id for row in shaped.collect()) == list(range(20))
    ordered = frame.coalesce(1).sortWithinPartitions(F.col("id").desc())
    assert [row.id for row in ordered.collect()][:3] == [19, 18, 17]
    sampled = frame.sample(fraction=0.5, seed=7)
    first = sorted(row.id for row in sampled.collect())
    assert 0 < len(first) < 20 and first == sorted(row.id for row in sampled.collect())
    described = {row.summary: row.id for row in frame.describe("id").collect()}
    assert (described["count"], described["mean"], described["max"]) == ("20", "9.5", "19")
    summary = {
        row.summary: row.id
        for row in frame.select("id").summary("count", "min", "75%").collect()
    }
    assert (summary["count"], summary["min"]) == ("20", "0") and "75%" in summary
    wide = live_spark.createDataFrame([(1, 10, 20)], "id INT, a INT, b INT")
    for long in (
        wide.unpivot("id", ["a", "b"], "col", "val"), wide.melt("id", ["a", "b"], "col", "val"),
    ):
        assert sorted(tuple(row) for row in long.collect()) == [(1, "a", 10), (1, "b", 20)]


def test_live_added_builtin_functions(live_spark: FabricSparkSession) -> None:
    row = live_spark.range(1).select(
        F.md5(F.lit("abc")), F.sha1(F.lit("abc")), F.crc32(F.lit("abc")),
        F.soundex(F.lit("Robert")), F.left(F.lit("spark"), F.lit(2)),
        F.right(F.lit("spark"), F.lit(2)), F.repeat(F.lit("ab"), 3),
        F.try_divide(F.lit(1), F.lit(0)),
        F.date_diff(F.lit(date(2026, 12, 23)), F.lit(date(2026, 12, 1))),
        F.array_append(F.array(F.lit(1), F.lit(2)), F.lit(3)),
    ).first()
    assert tuple(row) == (
        "900150983cd24fb0d6963f7d28e17f72", "a9993e364706816aba3e25717850c26c9cd0d89d",
        891568578, "R163", "sp", "rk", "ababab", None, 22, [1, 2, 3],
    )
    totals = live_spark.range(10).agg(
        F.count_if(F.col("id") % 2 == 0).alias("even"), F.median("id").alias("median"),
    ).first()
    assert (totals.even, totals.median) == (5, 4.5)


def test_live_non_finite_and_interval_literals(live_spark: FabricSparkSession) -> None:
    row = live_spark.range(1).select(
        F.lit(float("nan")).alias("nan"), F.lit(float("inf")).alias("inf"),
        F.lit(-float("inf")).alias("ninf"),
        F.lit(timedelta(days=1, seconds=3, microseconds=5)).alias("delta"),
        F.lit(timedelta(microseconds=-1)).alias("negative"),
        F.lit(timedelta(microseconds=-(2**63))).alias("minimum"),
    ).first()
    assert math.isnan(row.nan) and row.inf == math.inf and row.ninf == -math.inf
    assert row.delta == timedelta(days=1, seconds=3, microseconds=5)
    assert row.negative == timedelta(microseconds=-1)
    assert row.minimum == timedelta(microseconds=-(2**63))


def test_live_too_deep_plan_is_explained_and_the_session_stays_usable(
    live_spark: FabricSparkSession,
) -> None:
    frame = live_spark.range(1)
    for index in range(60):
        frame = frame.withColumn(f"c{index}", F.lit(index))
    with pytest.raises(PySparkException, match="nests more deeply"):
        frame.collect()
    assert live_spark.range(3).count() == 3


def test_live_analysis_failures_raise_typed_exceptions(live_spark: FabricSparkSession) -> None:
    from pyspark.errors import AnalysisException

    with pytest.raises(AnalysisException) as missing_table:
        live_spark.table(f"fabric_connect_missing_{uuid4().hex[:12]}").collect()
    assert missing_table.value.getCondition() == "TABLE_OR_VIEW_NOT_FOUND"
    assert missing_table.value.getSqlState() == "42P01"
    with pytest.raises(AnalysisException) as missing_column:
        live_spark.range(1).select(F.col(f"missing_{uuid4().hex[:8]}")).collect()
    assert missing_column.value.getCondition().startswith("UNRESOLVED_COLUMN")
    assert missing_column.value.getSqlState() == "42703"
    assert live_spark.range(2).count() == 2


def test_live_relational_analytics(live_spark: FabricSparkSession) -> None:
    spark = live_spark
    numbers = spark.range(1, 11).withColumn("squared", F.col("id") * F.col("id"))
    categories = spark.sql(
        "SELECT * FROM VALUES (0, 'even'), (1, 'odd') AS categories(remainder, category)"
    )
    joined = numbers.withColumn("remainder", F.col("id") % 2).join(
        categories, "remainder", "inner",
    )
    summary = joined.groupBy("category").agg(
        F.sum("squared").alias("total"), F.count("*").alias("n"),
    ).orderBy("category")
    assert [tuple(row) for row in summary.collect()] == [("even", 220, 5), ("odd", 165, 5)]
    a, b = spark.range(1, 4).alias("a"), spark.range(2, 5).alias("b")
    bound = a.join(b, a["id"] == b["id"]).select(a["id"].alias("id")).orderBy("id")
    assert [row.id for row in bound.collect()] == [2, 3]
    merged = spark.range(1, 3).unionByName(
        spark.range(3, 4).withColumn("extra", F.lit(9)), allowMissingColumns=True,
    )
    assert [tuple(row) for row in merged.orderBy("id").collect()] == [
        (1, None), (2, None), (3, 9),
    ]
    assert numbers.select("id").union(numbers.select("id")).distinct().count() == 10
    assert [
        row.id for row in spark.range(1, 5).intersect(spark.range(3, 6)).orderBy("id").collect()
    ] == [3, 4]
    assert [
        row.id for row in spark.range(1, 5).exceptAll(spark.range(3, 6)).orderBy("id").collect()
    ] == [1, 2]
    nullable = spark.sql(
        "SELECT * FROM VALUES (1,'a'), (2,CAST(NULL AS STRING)), "
        "(CAST(NULL AS INT),'b') AS t(id,label)"
    )
    assert [tuple(row) for row in nullable.fillna({
        "id": 0, "label": "missing",
    }).orderBy("id").collect()] == [(0, "b"), (1, "a"), (2, "missing")]
    assert [tuple(row) for row in nullable.dropna().collect()] == [(1, "a")]
    assert nullable.replace({"a": "A"}, subset=["label"]).filter(
        F.col("id") == 1,
    ).first().label == "A"
    assert nullable.dropDuplicates([]).count() == 1


def test_live_aggregations_and_windows(live_spark: FabricSparkSession) -> None:
    sales = live_spark.sql(
        "SELECT * FROM VALUES ('a','x',1),('a','y',2),('b','x',3) AS sales(g,item,amount)"
    )
    rolled = sales.rollup("g").agg(F.sum("amount").alias("total")).orderBy("g")
    assert [tuple(row) for row in rolled.collect()] == [(None, 6), ("a", 3), ("b", 3)]
    pivoted = sales.groupBy("g").pivot("item", ["x", "y"]).sum("amount").orderBy("g")
    assert [tuple(row) for row in pivoted.collect()] == [("a", 1, 2), ("b", 3, None)]
    assert sales.agg(F.countDistinct("g").alias("n")).first().n == 2
    assert sales.cube("g", "item").agg(F.sum("amount").alias("n")).count() == 8
    window = Window.partitionBy("g").orderBy("item")
    lagged = sales.withColumn("prev", F.lag("amount").over(window))
    assert [
        tuple(row) for row in lagged.select("g", "item", "prev").orderBy("g", "item").collect()
    ] == [("a", "x", None), ("a", "y", 1), ("b", "x", None)]
    running = sales.withColumn(
        "total", F.sum("amount").over(
            window.rowsBetween(Window.unboundedPreceding, Window.currentRow),
        ),
    )
    assert [
        row.total for row in running.orderBy("g", "item").collect()
    ] == [1, 3, 3]


def test_live_complex_types_and_timezone(live_spark: FabricSparkSession) -> None:
    typed = live_spark.sql("""
        SELECT CAST(12.30 AS DECIMAL(10,2)) AS amount,
            DATE '2026-09-20' AS day, TIMESTAMP '2026-09-20 01:02:03' AS instant,
            unix_timestamp(TIMESTAMP '2026-09-20 01:02:03') AS epoch,
            CAST(NULL AS STRING) AS empty, array(1, CAST(NULL AS INT), 3) AS arr,
            map('a', 1) AS mapping, named_struct('x', 1) AS nested, unhex('00ff') AS raw
    """)
    row = typed.first()
    assert row.amount == Decimal("12.30")
    assert row.day == date(2026, 9, 20)
    assert int(row.instant.timestamp()) == row.epoch
    assert row.empty is None and row.arr == [1, None, 3]
    assert row.mapping == {"a": 1} and row.nested.x == 1
    assert row.raw == b"\x00\xff"
    pdf = typed.toPandas()
    assert pdf["amount"][0] == Decimal("12.30")
    assert pdf["day"][0] == date(2026, 9, 20)
    assert str(pdf["instant"][0]) == "2026-09-20 01:02:03"
    assert pdf["raw"][0] == b"\x00\xff"
    assert live_spark.conf.get("spark.sql.session.timeZone") is not None


def test_live_milestone2_expressions_and_session_controls(
    live_spark: FabricSparkSession,
) -> None:
    example = runpy.run_path(str(
        Path(__file__).resolve().parents[1] / "examples" / "milestone2_3_analytics.py",
    ))
    example["run_expressions"](live_spark)
    example["run_analytics"](live_spark)
    example["run_session_views"](live_spark)
