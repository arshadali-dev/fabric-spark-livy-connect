"""Offline contract tests using pyspark-client 4.1.1 producers and consumers."""

import ast
import datetime
import re
from collections.abc import Callable, Iterator
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pyspark.sql import DataFrame
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.connect.window import Window
from pyspark.sql.types import ArrayType, IntegerType, MapType, StringType

from fabric.spark.livy.connect.dataframe import DataFramePreview, compile_dataframe
from fabric.spark.livy.connect.errors import UnsupportedOperationError


@pytest.fixture
def spark(
    monkeypatch: pytest.MonkeyPatch, offline_plan_client: Callable[[SparkSession], None],
) -> Iterator[SparkSession]:
    session = SparkSession("sc://localhost:1")
    offline_plan_client(session)
    # The OSS client deliberately skips eager column verification for mock sessions.
    # All plans still use its real DataFrame, Column and protobuf implementations.
    monkeypatch.setattr(session, "is_mock_session", True, raising=False)
    monkeypatch.setattr(
        session.client,
        "_analyze",
        lambda *a, **k: pytest.fail("Plan-only tests must not contact a Spark server"),
    )
    monkeypatch.setattr("pyspark.sql.Window", Window)
    try:
        yield session
    finally:
        session.client.close()


def plan(df: DataFrame) -> relations.Relation:
    connect = cast(ConnectDataFrame, df)
    return connect._plan.to_proto(connect._session.client).root


def compile_plan(df: DataFrame) -> DataFramePreview:
    return compile_dataframe(plan(df))


def replay(df: DataFrame) -> tuple[DataFramePreview, DataFrame]:
    program = compile_plan(df)
    source = "\n".join(program.statements)
    ast.parse(source)
    environment: dict[str, Any] = {"spark": cast(ConnectDataFrame, df)._session, "_f": F}
    exec(compile(source, "<generated-dataframe>", "exec"), environment)
    result = environment[program.result]
    assert isinstance(result, ConnectDataFrame)
    # Serialization verifies the emitted calls produce complete Connect expressions.
    compile_plan(result)
    return program, result


@pytest.mark.parametrize(
    ("make", "fragment"),
    [
        (lambda s: s.range(1, 20, 2, 3), "spark.range(1, 20, 2, numPartitions=3).select('*')"),
        (lambda s: s.range(8), "spark.range(0, 8, 1).select('*')"),
        (lambda s: s.table("t").select("x", "*"), ".select(_f.col('x'), '*')"),
        (lambda s: s.table("t").selectExpr("x + 1 AS y", "upper(z)"), "_f.expr('x + 1 AS y')"),
        (lambda s: s.table("t").withColumn("y", F.col("x") + 1), ".withColumns({'y':"),
        (
            lambda s: s.table("t").withColumns({"y": F.col("x"), "z": F.lit(None)}),
            "'z': _f.lit(None)",
        ),
        (lambda s: s.table("t").withColumnRenamed("x", "y"), ".withColumnsRenamed({'x': 'y'})"),
        (
            lambda s: s.table("t").withColumnsRenamed({"x": "y", "a": "b"}),
            ".withColumnsRenamed({'x': 'y', 'a': 'b'})",
        ),
        (lambda s: s.table("t").drop("x", "a"), ".drop('x', 'a')"),
        (lambda s: s.table("t").limit(4).offset(2), ".offset(2)"),
        (lambda s: s.table("t").distinct(), ".distinct()"),
        (lambda s: s.table("t").dropDuplicates(["x"]), ".dropDuplicates(['x'])"),
        (lambda s: s.table("t").dropDuplicates([]), ".dropDuplicates([])"),
        (lambda s: s.table("t").na.fill(3, ["x", "y"]), ".na.fill(3, subset=['x', 'y'])"),
        (lambda s: s.table("t").na.fill({"x": 3, "y": "unknown"}), "'y': 'unknown'"),
        (lambda s: s.table("t").na.drop("any", subset=["x"]), ".na.drop(how='any', subset=['x'])"),
        (lambda s: s.table("t").na.drop("all"), ".na.drop(thresh=1, subset=None)"),
        (lambda s: s.table("t").na.drop(thresh=2), ".na.drop(thresh=2, subset=None)"),
        (
            lambda s: s.table("t").na.replace([1, 2], [3, None], ["x"]),
            ".na.replace({1.0: 3.0, 2.0: None}, subset=['x'])",
        ),
        (lambda s: s.table("t").na.replace({"old": "new"}), "'old': 'new'"),
        (lambda s: s.table("t").repartition(4), ".repartition(4)"),
        (lambda s: s.table("t").coalesce(1), ".coalesce(1)"),
        (lambda s: s.table("t").repartition(3, "x"), ".repartition(3, _f.col('x'))"),
        (lambda s: s.table("t").repartition("x", "y"), ".repartition(_f.col('x'), _f.col('y'))"),
        (
            lambda s: s.table("t").repartitionByRange(2, "x"),
            ".repartitionByRange(2, (_f.col('x')).asc_nulls_first())",
        ),
        (
            lambda s: s.table("t").repartitionByRange(F.col("x").desc()),
            ".repartitionByRange((_f.col('x')).desc_nulls_last())",
        ),
        (lambda s: s.table("t").repartitionById(4, "x"), ".repartitionById(4, _f.col('x'))"),
        (
            lambda s: s.table("t").sample(fraction=0.5, seed=7),
            ".sample(withReplacement=False, fraction=0.5, seed=7)",
        ),
        (
            lambda s: s.table("t").sample(True, 2.0, 3),
            ".sample(withReplacement=True, fraction=2.0, seed=3)",
        ),
        (
            lambda s: s.table("t").sortWithinPartitions("x"),
            ".sortWithinPartitions((_f.col('x')).asc_nulls_first())",
        ),
        (lambda s: s.table("t").describe("x"), ".describe(*['x'])"),
        (lambda s: s.table("t").describe(), ".describe(*[])"),
        (lambda s: s.table("t").summary("count", "75%"), ".summary(*['count', '75%'])"),
        (
            lambda s: s.table("t").unpivot("id", ["a", "b"], "k", "v"),
            ".unpivot([_f.col('id')], [_f.col('a'), _f.col('b')], 'k', 'v')",
        ),
        (
            lambda s: s.table("t").melt(["id"], None, "k", "v"),
            ".unpivot([_f.col('id')], None, 'k', 'v')",
        ),
    ],
)
def test_relations_use_real_client_plans(
    spark: SparkSession,
    make: Callable[[SparkSession], DataFrame],
    fragment: str,
) -> None:
    program, _ = replay(make(spark))
    assert fragment in "\n".join(program.statements)


@pytest.mark.parametrize(
    ("make", "fragment"),
    [
        (lambda a, b: a.union(b), ".union("),
        (lambda a, b: a.unionAll(b), ".union("),
        (lambda a, b: a.unionByName(b), "allowMissingColumns=False"),
        (lambda a, b: a.unionByName(b, allowMissingColumns=True), "allowMissingColumns=True"),
        (lambda a, b: a.intersect(b), ".intersect("),
        (lambda a, b: a.intersectAll(b), ".intersectAll("),
        (lambda a, b: a.subtract(b), ".subtract("),
        (lambda a, b: a.exceptAll(b), ".exceptAll("),
    ],
)
def test_set_operations(
    spark: SparkSession,
    make: Callable[[DataFrame, DataFrame], DataFrame],
    fragment: str,
) -> None:
    program, _ = replay(make(spark.table("a"), spark.table("b")))
    assert fragment in program.statements[-1]


def test_union_distinct_flag(spark: SparkSession) -> None:
    relation = plan(spark.table("a").union(spark.table("b")))
    relation.set_op.is_all = False
    assert compile_dataframe(relation).statements[-1].endswith(".union(_df1).distinct()")


def test_union_by_name_missing_column_live_regression(spark: SparkSession) -> None:
    frame = (
        spark.range(1, 3)
        .unionByName(spark.range(3, 4).withColumn("extra", F.lit(9)), allowMissingColumns=True)
        .orderBy("id")
    )
    program, replayed = replay(frame)
    assert program.statements == (
        "_df0 = spark.range(1, 3, 1).select('*')",
        "_df1 = spark.range(3, 4, 1).select('*')",
        "_df2 = _df1.withColumns({'extra': _f.lit(9).cast('int')})",
        "_df3 = _df0.unionByName(_df2, allowMissingColumns=True)",
        "_df4 = _df3.orderBy((_f.col('id')).asc_nulls_first())",
    )
    for result in (frame, replayed):
        union = plan(result).sort.input.set_op
        assert union.set_op_type == relations.SetOperation.SET_OP_TYPE_UNION
        assert union.is_all and union.by_name and union.allow_missing_columns
        left, right = union.left_input, union.right_input.with_columns.input
        if result is replayed:
            for source in (left, right):
                assert len(source.project.expressions) == 1
                assert source.project.expressions[0].WhichOneof("expr_type") == "unresolved_star"
            left, right = left.project.input, right.project.input
        assert left.range.start == 1
        assert left.range.end == 3
        assert right.range.start == 3
        assert right.range.end == 4
        assert list(union.right_input.with_columns.aliases[0].name) == ["extra"]


@pytest.mark.parametrize(
    ("make", "message"),
    [
        (lambda s: s.table("t").randomSplit([0.5, 0.5], 1)[0], "randomSplit"),
        (lambda s: s.table("t").sample(False, 1.5, 2), "fraction"),
        (lambda s: s.table("t").summary("median"), "summary statistic"),
        (lambda s: s.table("t").summary("101%"), "summary statistic"),
    ],
)
def test_relation_arguments_that_would_fail_remotely_are_rejected(
    spark: SparkSession, make: Callable[[SparkSession], DataFrame], message: str,
) -> None:
    with pytest.raises(UnsupportedOperationError, match=message):
        compile_plan(make(spark))


def test_partitioning_and_sampling_keep_input_bindings(spark: SparkSession) -> None:
    base = spark.table("t")
    for frame in (base.repartition(2), base.coalesce(1), base.sample(fraction=0.5, seed=1)):
        program, _ = replay(frame.select(base["x"]))
        assert program.statements[-1].endswith(".select(_df0['x'])")


@pytest.mark.parametrize(
    ("start", "end", "step", "partitions"),
    [(0, 0, 1, None), (1, 8, 2, None), (8, 1, -2, 3), (-5, 4, 1, 2)],
)
def test_range_row_normalization_preserves_options_and_bound_columns(
    spark: SparkSession,
    start: int,
    end: int,
    step: int,
    partitions: int | None,
) -> None:
    frame = spark.range(start, end, step, numPartitions=partitions)
    program, replayed = replay(frame.select(frame["id"]))
    options = f", numPartitions={partitions}" if partitions is not None else ""
    assert program.statements == (
        f"_df0 = spark.range({start}, {end}, {step}{options}).select('*')",
        "_df1 = _df0.select(_df0['id'])",
    )
    identity = plan(replayed).project.input.project
    assert len(identity.expressions) == 1
    assert identity.expressions[0].WhichOneof("expr_type") == "unresolved_star"
    assert identity.input.range == plan(frame).range


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "left_semi", "left_anti"])
def test_bound_aliased_join(spark: SparkSession, how: str) -> None:
    base = spark.table("t")
    left, right = base.alias("l"), base.alias("r")
    joined = left.join(right, left["id"] == right["id"], how)
    program, _ = replay(joined.select(left["x"]))
    assert "on=(_df1['id'] == _df3['id'])" in program.statements[-2]
    assert "select(_df1['x'])" in program.statements[-1]
    if how not in {"left_anti", "left_semi"}:
        program, _ = replay(joined.select(right["x"]))
        assert "select(_df3['x'])" in program.statements[-1]
    else:
        with pytest.raises(UnsupportedOperationError, match="unresolvable"):
            compile_plan(joined.select(right["x"]))


def test_using_cross_qualified_and_bound_star_joins(spark: SparkSession) -> None:
    left, right = spark.table("t").alias("l"), spark.table("u").alias("r")
    program, _ = replay(left.join(right, ["id"]).select("id", "l.x", "r.y"))
    assert "on=['id']" in program.statements[-2]
    program, _ = replay(left.join(right, F.col("l.id") == F.col("r.id")).select(left["*"], "r.*"))
    assert "_df1['*'], _f.col('r.*')" in program.statements[-1]
    program, _ = replay(left.crossJoin(right))
    assert "on=None, how='cross'" in program.statements[-1]


def test_bound_columns_are_input_scoped(spark: SparkSession) -> None:
    table = spark.table("t")
    program, _ = replay(table.filter(table["x"] > 1).select(table["x"]))
    assert "_df0['x']" in program.statements[-1]
    program, _ = replay(table.drop(table["x"]))
    assert ".drop(_df0['x'])" in program.statements[-1]
    unrelated = spark.table("u")
    with pytest.raises(UnsupportedOperationError, match="unresolvable"):
        compile_plan(table.select(unrelated["x"]))
    with pytest.raises(UnsupportedOperationError, match="unresolvable"):
        compile_plan(table.withColumn("x", F.lit(9)).select(table["x"]))


@pytest.mark.parametrize("operation", [
    "project", "rename", "drop", "aggregate", "union", "to_df",
])
def test_shape_changes_require_immediate_output_bindings(
    spark: SparkSession, operation: str,
) -> None:
    source = spark.table("t")
    changed = {
        "project": lambda: source.select("x"),
        "rename": lambda: source.withColumnRenamed("x", "y"),
        "drop": lambda: source.drop("z"),
        "aggregate": lambda: source.groupBy("x").agg(F.count("*").alias("n")),
        "union": lambda: source.union(spark.table("u")),
        "to_df": lambda: source.toDF("x"),
    }[operation]()
    column = "y" if operation == "rename" else "x"
    with pytest.raises(UnsupportedOperationError, match="unresolvable bound column plan_id"):
        compile_plan(changed.select(source["x"]))
    output = compile_plan(changed)
    selected, _ = replay(changed.select(changed[column]))
    assert selected.statements[-1] == (
        f"_df{len(output.statements)} = {output.result}.select({output.result}[{column!r}])"
    )


@pytest.mark.parametrize("how", ["left_semi", "left_anti"])
def test_semi_and_anti_join_exclude_right_output_bindings(
    spark: SparkSession, how: str,
) -> None:
    left, right = spark.table("l"), spark.table("r")
    joined = left.join(right, left["id"] == right["id"], how)
    program, _ = replay(joined.select(left["id"]))
    assert program.statements[-1] == "_df3 = _df2.select(_df0['id'])"
    with pytest.raises(UnsupportedOperationError, match="unresolvable bound column plan_id"):
        compile_plan(joined.select(right["id"]))


def test_row_preserving_chain_retains_ancestor_binding(spark: SparkSession) -> None:
    source = spark.table("t")
    changed = (
        source.filter(source["x"] > 0).orderBy("x").limit(7).offset(2)
        .dropDuplicates(["x"]).alias("a")
    )
    program, _ = replay(changed.select(source["x"]))
    assert program.statements[-1] == "_df7 = _df6.select(_df0['x'])"


def test_using_join_then_string_groupby_live_regression(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spark.client, "execute_command", lambda *a, **k: (None, {}, None))
    numbers = spark.range(1, 11).withColumn("squared", F.col("id") * F.col("id"))
    categories = spark.sql(
        "SELECT * FROM VALUES (0,'even'),(1,'odd') AS categories(remainder,category)"
    )
    joined = numbers.withColumn("remainder", F.col("id") % 2).join(categories, "remainder", "inner")
    summary = (
        joined.groupBy("category")
        .agg(F.sum("squared").alias("total"), F.count("*").alias("n"))
        .orderBy("category")
    )
    program, _ = replay(summary)
    assert ".join(_df3, on=['remainder'], how='inner')" in program.statements[4]
    assert ".groupBy(_f.col('category'))" in program.statements[5]
    assert "_f.sum(_f.col('squared'))" in program.statements[5]
    assert "_f.count('*')" in program.statements[5]


def test_ambiguous_join_references_rejected(spark: SparkSession) -> None:
    base = spark.table("t")
    left, right = base.alias("l"), base.alias("r")
    for result in [
        left.join(right, base["id"] == base["id"]),
        left.join(right, F.col("id") == 1),
        left.alias("same").join(right.alias("same"), F.col("same.id") == 1),
        left.alias("same").join(right.alias("SAME"), F.col("same.id") == 1),
        left.join(right, F.col("catalog.l.id") == 1),
    ]:
        with pytest.raises(UnsupportedOperationError, match="Ambiguous"):
            compile_plan(result)


def test_join_output_names_are_resolved_against_the_result(spark: SparkSession) -> None:
    left, right = spark.table("a").alias("l"), spark.table("b").alias("r")
    joined = left.join(right, left["id"] == right["id"])
    # Schema-dependent ambiguity belongs to Spark's analyzer. Never resolve a
    # joined-output name by silently choosing either of the two input DataFrames.
    program, _ = replay(joined.select(joined["id"]))
    assert program.statements[-1] == "_df5 = _df4.select(_df4['id'])"
    program, _ = replay(joined.select("x"))
    assert program.statements[-1] == "_df5 = _df4.select(_f.col('x'))"
    program, _ = replay(joined.selectExpr("x + 1"))
    assert program.statements[-1] == "_df5 = _df4.select(_f.expr('x + 1'))"
    replay(joined.select(joined["l.id"]))
    using = left.join(right, "id")
    replay(using.select(using["id"]))


def test_overlapping_renames_rejected(spark: SparkSession) -> None:
    with pytest.raises(UnsupportedOperationError, match="overlapping"):
        compile_plan(spark.table("t").withColumnsRenamed({"x": "y", "y": "z"}))


@pytest.mark.parametrize("group", ["groupBy", "rollup", "cube"])
def test_grouping_and_distinct_aggregates(spark: SparkSession, group: str) -> None:
    df = spark.table("t")
    grouped = getattr(df, group)("g")
    program, _ = replay(
        grouped.agg(
            F.sum_distinct("x").alias("sum"),
            F.count_distinct("x", "y").alias("count"),
            F.stddev_pop("x").alias("sd"),
            F.first("x", ignorenulls=True).alias("first"),
        )
    )
    assert f".{group}(_f.col('g'))" in program.statements[-1]
    assert "_f.count_distinct(_f.col('x'), _f.col('y'))" in program.statements[-1]
    assert "_f.sum_distinct(" in program.statements[-1]


def test_pivot_explicit_values(spark: SparkSession) -> None:
    df = spark.table("t")
    program, _ = replay(df.groupBy("g").pivot("p", ["a", "b"]).agg(F.sum("x")))
    assert ".pivot('p', ['a', 'b'])" in program.statements[-1]
    with pytest.raises(UnsupportedOperationError, match="pivot"):
        compile_plan(df.groupBy("g").pivot("p").agg(F.sum("x")))


@pytest.mark.parametrize(
    "column",
    [
        F.abs("x"),
        F.sqrt("x"),
        F.pow("x", 2),
        F.round("x", 2),
        F.log(10.0, "x"),
        F.lower("x"),
        F.upper("x"),
        F.trim("x"),
        F.substring("x", 1, 3),
        F.concat_ws("-", "x", "y"),
        F.regexp_replace("x", "a", "b"),
        F.split("x", ","),
        F.date_add("x", 3),
        F.date_format("x", "yyyy-MM-dd"),
        F.to_date("x", "yyyy-MM-dd"),
        F.year("x"),
        F.current_date(),
        F.coalesce("x", "y"),
        F.when(F.col("x") > 1, "a").when(F.col("x") < 0, "b").otherwise("c"),
        F.col("x").isin(1, 2),
        F.col("x").eqNullSafe(F.col("y")),
        F.col("x").bitwiseAND(3),
        -F.col("x"),
        F.col("a")["field"],
        F.col("a")[0],
        F.isnan("x"),
        F.md5("x"),
        F.crc32("x"),
        F.left("x", F.lit(2)),
        F.replace("x", F.lit("a"), F.lit("b")),
        F.levenshtein("x", "y", 2),
        F.try_divide("x", "y"),
        F.make_date("y", "m", "d"),
        F.date_part(F.lit("YEAR"), "x"),
        F.conv("x", 16, 10),
        F.slice("a", 1, 2),
        F.map_keys("m"),
        F.named_struct(F.lit("p"), "x", F.lit("q"), "y"),
        F.get_json_object("x", "$.a"),
        F.from_json("x", "a INT", {"mode": "PERMISSIVE"}),
        F.to_json("m"),
        F.window("ts", "10 minutes", "5 minutes"),
        F.mask("x"),
        F.overlay("x", F.lit("z"), F.lit(1)),
    ],
)
def test_builtin_function_plans(spark: SparkSession, column: Any) -> None:
    replay(spark.table("t").select(column))


@pytest.mark.parametrize(
    "column",
    [
        F.count_if(F.col("x") > 1),
        F.max_by("x", "y"),
        F.median("x"),
        F.mode("x", True),
        F.percentile("x", F.lit(0.5)),
        F.listagg("x", F.lit(",")),
        F.regr_slope("x", "y"),
    ],
)
def test_added_aggregate_function_plans(spark: SparkSession, column: Any) -> None:
    replay(spark.table("t").groupBy("g").agg(column.alias("v")))


@pytest.mark.parametrize(
    "column",
    [
        F.reflect(F.lit("java.lang.System"), F.lit("getenv")),
        F.java_method(F.lit("java.lang.System"), F.lit("getenv")),
        F.input_file_name(),
        F.current_user(),
        F.raise_error(F.lit("x")),
        F.parse_json("x"),
        F.product("x"),
        F.uuid(),
        F.make_ym_interval(F.lit(1)),
        F.named_struct(F.lit("p"), "x", F.lit("q")),
    ],
)
def test_functions_outside_the_allowlist_stay_rejected(spark: SparkSession, column: Any) -> None:
    with pytest.raises(UnsupportedOperationError, match="Unsupported DataFrame function"):
        compile_plan(spark.table("t").select(column))


@pytest.mark.parametrize(
    "literal",
    [
        None,
        True,
        "str",
        b"\x00x",
        datetime.date(2024, 2, 29),
        datetime.datetime(2024, 1, 2, tzinfo=datetime.UTC),
        Decimal("123.40"),
    ],
)
def test_literal_client_types(spark: SparkSession, literal: Any) -> None:
    replay(spark.table("t").select(F.lit(literal)))


@pytest.mark.parametrize(
    ("literal", "fragment"),
    [
        (float("nan"), "_f.lit(float('nan')).cast('double')"),
        (float("inf"), "_f.lit(float('inf')).cast('double')"),
        (-float("inf"), "_f.lit(float('-inf')).cast('double')"),
        (
            datetime.timedelta(days=1, seconds=2, microseconds=3),
            "_f.make_dt_interval(_f.lit(1), _f.lit(0), _f.lit(0), "
            "_f.lit('2.000003').cast('decimal(18,6)'))",
        ),
        (
            -datetime.timedelta(microseconds=1),
            "_f.make_dt_interval(_f.lit(0), _f.lit(0), _f.lit(0), "
            "_f.lit('-0.000001').cast('decimal(18,6)'))",
        ),
        (
            -datetime.timedelta(days=2, microseconds=1),
            "_f.make_dt_interval(_f.lit(-2), _f.lit(0), _f.lit(0), "
            "_f.lit('-0.000001').cast('decimal(18,6)'))",
        ),
        # The int64 extremes: days * micros-per-day must stay within Spark's range.
        (
            datetime.timedelta(microseconds=2**63 - 1),
            "_f.make_dt_interval(_f.lit(106751991), _f.lit(0), _f.lit(0), "
            "_f.lit('14454.775807').cast('decimal(18,6)'))",
        ),
        (
            datetime.timedelta(microseconds=-(2**63)),
            "_f.make_dt_interval(_f.lit(-106751991), _f.lit(0), _f.lit(0), "
            "_f.lit('-14454.775808').cast('decimal(18,6)'))",
        ),
    ],
)
def test_non_finite_and_interval_literals(
    spark: SparkSession, literal: Any, fragment: str,
) -> None:
    program, _ = replay(spark.table("t").select(F.lit(literal)))
    assert fragment in program.statements[-1]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("1.23", "decimal(10,2)"),
        ("-0.001", "decimal(10,3)"),
        ("0.00", "decimal(10,2)"),
        ("100", "decimal(10,0)"),
        ("1E+3", "decimal(10,0)"),
        ("0E-5", "decimal(10,5)"),
        ("12345678901", "decimal(11,0)"),
        ("123456789.12", "decimal(11,2)"),
        ("0.3333333333333333333333333333", "decimal(28,28)"),
        ("9" * 38, "decimal(38,0)"),
        ("1E-38", "decimal(38,38)"),
    ],
)
def test_decimal_literals_keep_their_digits(
    spark: SparkSession, value: str, expected: str,
) -> None:
    """The pinned client declares every Decimal as decimal(10,0), whatever its digits.

    Expected types were recorded from a Spark Connect 4.1.1 server, which widens them.
    """
    number = Decimal(value)
    program = compile_plan(spark.table("t").filter(F.col("price") > number))
    assert program.statements[-1] == (
        f"_df1 = _df0.filter((_f.col('price') > _f.lit({str(number)!r}).cast({expected!r})))"
    )


@pytest.mark.parametrize("value", ["1E-39", "9" * 39, "1E+38"])
def test_decimal_literals_over_38_digits_are_rejected(spark: SparkSession, value: str) -> None:
    with pytest.raises(UnsupportedOperationError, match="at most 38 digits"):
        compile_plan(spark.table("t").select(F.lit(Decimal(value))))


@pytest.mark.parametrize("value", [2**53 + 1, -(2**53 + 1), 2**63 - 1, -(2**63) + 1])
@pytest.mark.parametrize("subset", [None, ["id"], ["id", "other"]])
def test_large_integer_fill_never_rounds_through_double(
    spark: SparkSession, value: int, subset: list[str] | None,
) -> None:
    program = compile_plan(spark.table("t").fillna(value, subset=subset))
    source = program.statements[-1]
    assert str(value) in source
    assert ".dtypes" in source
    assert ".na.fill({" in source
    ast.parse("\n".join(program.statements))


def test_single_entry_integer_fill_uses_precision_preserving_map(spark: SparkSession) -> None:
    source = compile_plan(spark.table("t").fillna({"id": 2**53 + 1})).statements[-1]
    assert ".na.fill({" in source
    assert "9007199254740993" in source


@pytest.mark.parametrize("subset", [None, ["id", "label"]])
def test_large_integer_fill_replay_preserves_numeric_types_and_quoted_names(
    spark: SparkSession, subset: list[str] | None,
) -> None:
    value = 2**53 + 1
    program = compile_plan(spark.table("t").fillna(value, subset=subset))
    filled: list[dict[str, int]] = []

    class Frame:
        def __init__(self, dtypes: list[tuple[str, str]]) -> None:
            self.dtypes = dtypes
            self.na = SimpleNamespace(fill=self.fill)

        def select(self, name: str) -> "Frame":
            return self if name == "*" else Frame([
                (key, dtype) for key, dtype in self.dtypes if key == name
            ])

        def fill(self, values: dict[str, int]) -> "Frame":
            filled.append(values)
            return self

    frame = Frame([
        ("id", "bigint"), ("a.b", "bigint"), ("a`b", "bigint"),
        ("amount", "decimal(20,0)"), ("label", "string"), ("flag", "boolean"),
    ])
    namespace = {"spark": SimpleNamespace(table=lambda _: frame)}
    exec("\n".join(program.statements), namespace)
    expected = {"id": value} if subset else {
        "`id`": value, "`a.b`": value, "`a``b`": value, "`amount`": value,
    }
    assert filled == [expected]


@pytest.mark.parametrize("function", [F.bitwise_not, F.positive])
def test_numeric_unary_functions_use_numeric_spark_functions(
    spark: SparkSession, function: Callable[..., Any],
) -> None:
    source = compile_plan(spark.range(3).select(function("id"))).statements[-1]
    assert f"_f.{function.__name__}(_f.col('id'))" in source


def test_approx_count_distinct_rsd_is_a_bare_double_literal(spark: SparkSession) -> None:
    source = compile_plan(
        spark.range(100).agg(F.approx_count_distinct("id", 0.1)),
    ).statements[-1]
    assert "_f.approx_count_distinct(_f.col('id'), 0.1)" in source


def test_approx_count_distinct_rejects_nonliteral_rsd_before_submission(
    spark: SparkSession,
) -> None:
    with pytest.raises(UnsupportedOperationError, match="double literal"):
        compile_plan(spark.table("t").select(
            F.call_function("approx_count_distinct", F.col("id"), F.col("rsd")),
        ))


@pytest.mark.parametrize("rsd", [float("nan"), float("inf"), -float("inf")])
def test_approx_count_distinct_rejects_non_finite_rsd(spark: SparkSession, rsd: float) -> None:
    with pytest.raises(UnsupportedOperationError, match="finite double literal"):
        compile_plan(spark.table("t").agg(F.approx_count_distinct("id", rsd)))


@pytest.mark.parametrize(
    "datatype",
    [
        "int",
        "decimal(12,2)",
        "array<string>",
        IntegerType(),
        ArrayType(StringType()),
        MapType(StringType(), IntegerType()),
    ],
)
def test_cast_types(spark: SparkSession, datatype: Any) -> None:
    program, _ = replay(spark.table("t").select(F.col("x").cast(datatype)))
    assert ".cast(" in program.statements[-1]


@pytest.mark.parametrize(
    "frame",
    [
        Window.partitionBy("g").orderBy(F.col("x").desc_nulls_last()),
        Window.partitionBy("g").orderBy("x").rowsBetween(-2, Window.currentRow),
        Window.partitionBy("g")
        .orderBy("x")
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing),
        Window.partitionBy("g").orderBy("x").rangeBetween(-5, 5),
    ],
)
def test_window_frames(spark: SparkSession, frame: Any) -> None:
    program, _ = replay(spark.table("t").select(F.sum("x").over(frame), F.avg("y").over(frame)))
    assert program.statements.count("from pyspark.sql import Window as _w") == 1
    assert ".over(_w.partitionBy(" in program.statements[-1]


def test_window_ranking_and_offsets(spark: SparkSession) -> None:
    window = Window.partitionBy("g").orderBy("x")
    replay(
        spark.table("t").select(
            F.row_number().over(window),
            F.rank().over(window),
            F.dense_rank().over(window),
            F.lag("x", 2, 0).over(window),
            F.lead("x").over(window),
        )
    )


@pytest.mark.parametrize(
    "text",
    [
        "x + 1 AS y",
        "CASE WHEN x IS NULL THEN 0 ELSE x END",
        "cast(x AS decimal(12,2))",
        "substring(x,1,3)",
        "date_add(d, 2)",
        "count(DISTINCT x)",
        "coalesce(x, 0)",
        "x IN (1, 2, 3)",
        "sum(x) OVER (PARTITION BY g ORDER BY x ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
        "'x; DROP TABLE t' AS harmless",
        "`odd;name` + 1",
    ],
)
def test_sql_strings_are_expressions(spark: SparkSession, text: str) -> None:
    program, _ = replay(spark.table("t").selectExpr(text))
    assert f"_f.expr({text!r})" in program.statements[-1]


@pytest.mark.parametrize(
    "text",
    [
        "",
        "x; DROP TABLE t",
        "SELECT x FROM t",
        "(SELECT max(x) FROM t)",
        "reflect('java.lang.Runtime','getRuntime')",
        "java_method('java.lang.System','getenv','SECRET')",
        "raise_error('bad')",
        "read_files('/path')",
        "input_file_name()",
        "my_udf(x)",
        "db.sum(x)",
        "transform(a, x -> x + 1)",
        "x AS y FROM t",
        "x; -- trailing statement\nx",
    ],
)
def test_unsafe_sql_expressions_rejected(spark: SparkSession, text: str) -> None:
    with pytest.raises(UnsupportedOperationError):
        compile_plan(spark.table("t").selectExpr(text))


@pytest.mark.parametrize(
    "name",
    [
        "reflect",
        "java_method",
        "input_file_name",
        "read_files",
        "raise_error",
        "eval",
        "__import__('os').system",
        "db.sum",
        "unknown_func",
    ],
)
def test_general_functions_are_allowlisted(spark: SparkSession, name: str) -> None:
    with pytest.raises(UnsupportedOperationError, match=re.escape(name)):
        compile_plan(spark.table("t").select(F.call_function(name, F.lit("x"))))


@pytest.mark.parametrize(
    "mutate",
    [
        lambda r: setattr(r.range, "step", 0),
        lambda r: setattr(r.range, "num_partitions", -1),
        lambda r: setattr(r.limit, "limit", -1),
        lambda r: setattr(r.offset, "offset", -1),
        lambda r: r.tail.SetInParent(),
        lambda r: r.local_relation.SetInParent(),
        lambda r: setattr(r.sql, "query", "DROP TABLE t"),
    ],
)
def test_invalid_or_unsupported_relations(
    spark: SparkSession,
    mutate: Callable[[relations.Relation], None],
) -> None:
    relation = plan(spark.range(10))
    mutate(relation)
    with pytest.raises(UnsupportedOperationError):
        compile_dataframe(relation)


def test_unsupported_relation_options(spark: SparkSession) -> None:
    relation = plan(spark.table("a").union(spark.table("b")))
    relation.set_op.allow_missing_columns = True
    with pytest.raises(UnsupportedOperationError, match="by_name"):
        compile_dataframe(relation)
    relation.set_op.by_name = True
    relation.set_op.set_op_type = relations.SetOperation.SET_OP_TYPE_EXCEPT
    with pytest.raises(UnsupportedOperationError, match="by_name"):
        compile_dataframe(relation)
    relation = plan(spark.table("t").distinct())
    relation.deduplicate.within_watermark = True
    with pytest.raises(UnsupportedOperationError, match="deduplicate"):
        compile_dataframe(relation)
    relation = plan(spark.table("t").alias("a"))
    relation.subquery_alias.qualifier.append("catalog")
    with pytest.raises(UnsupportedOperationError, match="qualifier"):
        compile_dataframe(relation)


def test_cast_and_function_options_rejected(spark: SparkSession) -> None:
    relation = plan(spark.table("t").select(F.col("x").cast("int")))
    relation.project.expressions[0].cast.eval_mode = 2
    with pytest.raises(UnsupportedOperationError, match="eval_mode"):
        compile_dataframe(relation)
    for datatype in ["int); SELECT reflect('a','b')", "some_udt", "int; int"]:
        with pytest.raises(UnsupportedOperationError, match="datatype"):
            compile_plan(spark.table("t").select(F.col("x").cast(datatype)))
    relation = plan(spark.table("t").select(F.avg("x")))
    relation.project.expressions[0].unresolved_function.is_distinct = True
    with pytest.raises(UnsupportedOperationError, match="distinct.*avg"):
        compile_dataframe(relation)


def test_sql_expression_complexity_is_counted(spark: SparkSession) -> None:
    with pytest.raises(UnsupportedOperationError, match="complexity"):
        compile_plan(spark.table("t").selectExpr(" + ".join(["x"] * 70)))


def test_nested_unknown_fields_rejected(spark: SparkSession) -> None:
    relation = plan(spark.table("t").select("x"))
    expression = relation.project.expressions[0]
    expression.ParseFromString(expression.SerializeToString() + b"\xf8\x07\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        compile_dataframe(relation)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT named_struct('x',1) AS nested, unhex('00ff') AS raw",
        "SELECT map('a', 1) AS mapping, array(1, 2) AS numbers",
        "SELECT transform(array(1, 2), x -> x + 1) AS incremented",
        "SELECT sha2('abc', 256) AS digest",
        "SELECT try_to_timestamp('2024-01-01') AS ts",
        "SELECT custom_function(x) FROM t",
    ],
)
def test_sql_leaf_preserves_query_contract_under_limit(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
    query: str,
) -> None:
    monkeypatch.setattr(spark.client, "execute_command", lambda *a, **k: (None, {}, None))
    frame = spark.sql(query)
    root_program, _ = replay(frame)
    limited_program, _ = replay(frame.limit(1))
    assert root_program.statements == (f"_df0 = spark.sql({query!r})",)
    assert limited_program.statements == (
        *root_program.statements,
        "_df1 = _df0.limit(1)",
    )


def test_sql_leaf_retains_safe_analytics() -> None:
    relation = relations.Relation()
    relation.sql.query = (
        "SELECT g, sum(x) AS total FROM t WHERE x > 0 GROUP BY g ORDER BY total DESC"
    )
    assert compile_dataframe(relation).statements == (f"_df0 = spark.sql({relation.sql.query!r})",)


@pytest.mark.parametrize("operation", ["fill", "drop", "replace"])
def test_null_operation_options_fail_closed(spark: SparkSession, operation: str) -> None:
    df = spark.table("t")
    if operation == "fill":
        relation = plan(df.na.fill({"x": 1, "y": 2}))
        relation.fill_na.cols.pop()
    elif operation == "drop":
        relation = plan(df.na.drop(thresh=1))
        relation.drop_na.min_non_nulls = -1
    else:
        relation = plan(df.na.replace({"a": "b"}))
        relation.replace.replacements[0].new_value.integer = 2
    with pytest.raises(UnsupportedOperationError):
        compile_dataframe(relation)


def test_window_frame_rejects_nonliteral_offset(spark: SparkSession) -> None:
    relation = plan(
        spark.table("t").select(
            F.sum("x").over(Window.partitionBy("g").orderBy("x").rowsBetween(-2, 0))
        )
    )
    value = relation.project.expressions[0].window.frame_spec.lower.value
    value.unresolved_attribute.unparsed_identifier = "offset"
    with pytest.raises(UnsupportedOperationError, match="options"):
        compile_dataframe(relation)


def test_nondefault_collations_and_nullability_rejected(spark: SparkSession) -> None:
    relation = plan(spark.table("t").select(F.col("x").cast(StringType())))
    relation.project.expressions[0].cast.type.string.collation = "UTF8_LCASE"
    with pytest.raises(UnsupportedOperationError, match="collation"):
        compile_dataframe(relation)
    with pytest.raises(UnsupportedOperationError, match="non-nullable"):
        compile_plan(spark.table("t").select(F.col("x").cast(ArrayType(StringType(), False))))


def test_names_and_sql_literals_cannot_inject_python(spark: SparkSession) -> None:
    attack = "x'); __import__('os').system('bad'); #\n"
    df = spark.table("t").withColumn(attack, F.lit(attack)).withColumnRenamed(attack, attack + "y")
    program, _ = replay(df)
    assert len(ast.parse("\n".join(program.statements)).body) == len(program.statements)
