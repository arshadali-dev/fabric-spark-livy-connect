"""Offline plans from pinned pyspark-client 4.1.1; no remote Spark is contacted.

The built-in inventory was checked against jobs/coffee_gen.py at
djouallah/spark-connect-demo@749b1ef216983f2e2acdf9b5e7b0e04437b650f2.
These small independent fixtures contain none of the demo's SQL or data.
"""

import ast
from collections.abc import Callable, Iterator
from typing import Any, cast

import pytest
from pyspark.sql import Column, DataFrame
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame
from pyspark.sql.connect.proto import expressions_pb2 as expressions
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect.dataframe import compile_dataframe
from fabric.spark.livy.connect.errors import UnsupportedOperationError


@pytest.fixture
def spark(
    monkeypatch: pytest.MonkeyPatch, offline_plan_client: Callable[[SparkSession], None],
) -> Iterator[SparkSession]:
    session = SparkSession("sc://localhost:1")
    offline_plan_client(session)
    monkeypatch.setattr(session, "is_mock_session", True, raising=False)
    monkeypatch.setattr(
        session.client, "_analyze",
        lambda *a, **k: pytest.fail("Offline plans must not contact Spark"),
    )
    try:
        yield session
    finally:
        session.client.close()


def plan(frame: DataFrame) -> relations.Relation:
    connect = cast(ConnectDataFrame, frame)
    return connect._plan.to_proto(connect._session.client).root


def replay(frame: DataFrame) -> tuple[str, relations.Relation]:
    preview = compile_dataframe(plan(frame))
    source = "\n".join(preview.statements)
    ast.parse(source)
    environment: dict[str, Any] = {
        "spark": cast(ConnectDataFrame, frame)._session, "_f": F,
    }
    exec(compile(source, "<milestone2>", "exec"), environment)
    result = plan(environment[preview.result])
    compile_dataframe(result)
    return source, result


@pytest.mark.parametrize(
    ("make", "name", "arity"),
    [
        (lambda: F.rand(19), "rand", 1),
        (lambda: F.rand(), "rand", 1),
        (lambda: F.sequence(F.lit(2), F.lit(8)), "sequence", 2),
        (lambda: F.sequence(F.lit(8), F.lit(2), F.lit(-2)), "sequence", 3),
        (lambda: F.create_map(), "map", 0),
        (lambda: F.create_map(F.lit("a"), F.lit(3)), "map", 2),
        (lambda: F.create_map(F.lit(2), F.lit(0.4), F.lit(3), F.lit(0.6)), "map", 4),
        (lambda: F.element_at(F.col("values"), 2), "element_at", 2),
        (lambda: F.element_at(F.col("weights"), "a"), "element_at", 2),
        (lambda: F.sha2("label", 256), "sha2", 2),
    ],
)
def test_demo_builtins_from_real_client(
    spark: SparkSession, make: Callable[[], Column], name: str, arity: int,
) -> None:
    frame = spark.table("events").select(make())
    original = plan(frame).project.expressions[0].unresolved_function
    assert original.function_name == name
    assert len(original.arguments) == arity
    source, result = replay(frame)
    assert f"_f.call_function({name!r}" in source
    emitted = result.project.expressions[0].call_function
    assert emitted.function_name == name
    assert len(emitted.arguments) == arity
    for before, after in zip(original.arguments, emitted.arguments):
        if before.WhichOneof("expr_type") == "literal":
            if after.WhichOneof("expr_type") == "cast":
                after = after.cast.expr
            assert before.literal == after.literal
        else:
            assert before == after


@pytest.mark.parametrize(
    "text",
    [
        "rand(19)",
        "rand()",
        "sequence(2, 8)",
        "sequence(8, 2, -2)",
        "sequence(to_date('2025-02-01'), to_date('2025-02-03'), interval 1 day)",
        "map('a', 3, 'b', 7)",
        "element_at(map('a', 3), 'a')",
        "sha2(label, 256)",
    ],
)
def test_sql_builtin_normalizations(spark: SparkSession, text: str) -> None:
    source, result = replay(spark.table("events").selectExpr(text))
    assert f"_f.expr({text!r})" in source
    assert result.project.expressions[0].expression_string.expression == text


@pytest.mark.parametrize(
    ("name", "arity"),
    [("rand", 2), ("sequence", 1), ("sequence", 4), ("map", 1), ("map", 3),
     ("element_at", 1), ("element_at", 3), ("sha2", 1), ("sha2", 3)],
)
def test_invalid_builtin_arities(spark: SparkSession, name: str, arity: int) -> None:
    frame = spark.table("events").select(F.call_function(name, *[F.lit(1)] * arity))
    with pytest.raises(UnsupportedOperationError, match="argument count"):
        compile_dataframe(plan(frame))


@pytest.mark.parametrize("name", ["explode", "explode_outer", "posexplode", "posexplode_outer"])
@pytest.mark.parametrize("use_call_function", [False, True])
def test_multi_output_generator_aliases(
    spark: SparkSession, name: str, use_call_function: bool,
) -> None:
    make = (
        (lambda column: F.call_function(name, F.col(column)))
        if use_call_function else getattr(F, name)
    )
    counts = (2, 3) if name.startswith("pos") else (2,)
    for count in counts:
        names = ("position", "key", "value")[-count:]
        frame = spark.table("events").select(make("items").alias(*names))
        original = plan(frame).project.expressions[0].alias
        assert list(original.name) == list(names)
        source, result = replay(frame)
        assert f".alias({', '.join(repr(name) for name in names)})" in source
        assert list(result.project.expressions[0].alias.name) == list(names)


def test_alias_names_are_escaped_not_executed(spark: SparkSession) -> None:
    names = ("position's", "value'); raise RuntimeError('injected")
    _, result = replay(spark.table("events").select(F.posexplode("items").alias(*names)))
    assert list(result.project.expressions[0].alias.name) == list(names)


@pytest.mark.parametrize(
    "make",
    [
        lambda: F.col("items").alias("a", "b"),
        lambda: F.rand(19).alias("a", "b"),
        lambda: F.explode("items").alias("a", "b", "c"),
        lambda: F.posexplode("items").alias("a", "", "c"),
        lambda: F.posexplode("items").alias("a", "b", "c", "d"),
        lambda: F.posexplode("items").alias(),
        lambda: F.posexplode("items").alias(""),
        lambda: F.posexplode("items").alias("a", "b", metadata={"note": "unsupported"}),
    ],
)
def test_invalid_aliases_remain_rejected(
    spark: SparkSession, make: Callable[[], Column],
) -> None:
    with pytest.raises((UnsupportedOperationError, ValueError)):
        compile_dataframe(plan(spark.table("events").select(make())))


def test_with_columns_still_requires_one_alias(spark: SparkSession) -> None:
    relation = plan(spark.table("events").withColumn("a", F.explode("items")))
    relation.with_columns.aliases[0].name.append("b")
    with pytest.raises(UnsupportedOperationError, match="single"):
        compile_dataframe(relation)


@pytest.mark.parametrize("make", [F.broadcast, lambda df: df.hint("broadcast"),
                                  lambda df: df.hint("BrOaDcAsT")])
def test_broadcast_producer_and_bound_columns(
    spark: SparkSession, make: Callable[[DataFrame], DataFrame],
) -> None:
    base = spark.table("events")
    hinted = make(base)
    hint = plan(hinted).hint
    assert hint.name.lower() == "broadcast"
    assert not hint.parameters
    source, result = replay(hinted.select(base["id"], hinted["id"]))
    assert ".hint('broadcast')" in source
    assert result.project.input.hint.name == "broadcast"
    assert "_df0['id'], _df1['id']" in source


def test_broadcast_join_alias_and_input_scopes(spark: SparkSession) -> None:
    left = spark.table("events").alias("l")
    right = spark.table("lookup").alias("r")
    source, result = replay(
        left.join(F.broadcast(right), left["id"] == right["id"], "left")
    )
    assert result.join.right.hint.name == "broadcast"
    assert ".join(" in source
    replay(left.join(right.hint("broadcast"), F.col("l.id") == F.col("r.id")))
    base = spark.table("events")
    with pytest.raises(UnsupportedOperationError, match="Ambiguous"):
        compile_dataframe(plan(base.join(base.hint("broadcast"), base["id"] == 1)))


@pytest.mark.parametrize("name", ["merge", "shuffle_hash", "coalesce", "repartition",
                                  "", "broadcast');evil()"])
def test_other_hints_rejected(spark: SparkSession, name: str) -> None:
    with pytest.raises(UnsupportedOperationError, match="parameterless broadcast"):
        compile_dataframe(plan(spark.table("events").hint(name)))


@pytest.mark.parametrize("parameter", ["events", 2, ["events"]])
def test_broadcast_parameters_rejected(spark: SparkSession, parameter: Any) -> None:
    with pytest.raises(UnsupportedOperationError, match="parameterless broadcast"):
        compile_dataframe(plan(spark.table("events").hint("broadcast", parameter)))


@pytest.mark.parametrize("flag", ["is_user_defined_function", "is_internal", "is_distinct"])
def test_new_function_flags_rejected(spark: SparkSession, flag: str) -> None:
    relation = plan(spark.table("events").select(F.rand(19)))
    setattr(relation.project.expressions[0].unresolved_function, flag, True)
    with pytest.raises(UnsupportedOperationError):
        compile_dataframe(relation)


def test_multi_alias_does_not_bypass_function_guards(spark: SparkSession) -> None:
    relation = plan(spark.table("events").select(F.posexplode("items").alias("pos", "value")))
    function = relation.project.expressions[0].alias.expr.unresolved_function
    function.is_user_defined_function = True
    with pytest.raises(UnsupportedOperationError, match="user-defined"):
        compile_dataframe(relation)
    function.is_user_defined_function = False
    function.arguments.add().literal.integer = 2
    with pytest.raises(UnsupportedOperationError, match="argument count"):
        compile_dataframe(relation)


@pytest.mark.parametrize(
    "text",
    ["sequence(1, custom_function(2))", "element_at(map(1, java_method('a', 'b')), 1)",
     "sha2((SELECT label FROM secret), 256)", "rand(1); SELECT 2",
     "sequence(cast(1 as interval), 3)"],
)
def test_sql_guards_still_apply(spark: SparkSession, text: str) -> None:
    with pytest.raises(UnsupportedOperationError):
        compile_dataframe(plan(spark.table("events").selectExpr(text)))


def test_hint_and_generator_depth_limits(spark: SparkSession) -> None:
    frame = spark.table("events")
    for _ in range(66):
        frame = frame.hint("broadcast")
    with pytest.raises(UnsupportedOperationError, match="complexity"):
        compile_dataframe(plan(frame))
    expression = f"element_at(items, {' + '.join(['1'] * 70)})"
    with pytest.raises(UnsupportedOperationError, match="complexity"):
        compile_dataframe(plan(spark.table("events").selectExpr(expression)))


def test_unknown_protocol_fields_remain_rejected(spark: SparkSession) -> None:
    relation = plan(spark.table("events").hint("broadcast"))
    relation.hint.MergeFromString(b"\xa0\x06\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        compile_dataframe(relation)


def test_map_arguments_keep_literal_type_guards(spark: SparkSession) -> None:
    relation = plan(spark.table("events").select(F.create_map(F.lit(1), F.lit(2))))
    relation.project.expressions[0].unresolved_function.arguments[1].CopyFrom(
        expressions.Expression(literal=expressions.Expression.Literal(byte=200))
    )
    with pytest.raises(UnsupportedOperationError, match="outside its type range"):
        compile_dataframe(relation)


def test_small_combined_analytics_plan(spark: SparkSession) -> None:
    weights = F.create_map(F.lit(1), F.lit(0.25), F.lit(2), F.lit(0.75))
    source = (
        spark.range(1, 4)
        .withColumn("draw", F.rand(19))
        .withColumn("items", F.sequence(F.lit(1), F.lit(2)))
        .select("id", "draw", F.posexplode("items").alias("pos", "value"))
        .withColumn("weight", F.element_at(weights, F.col("value")))
        .withColumn("digest", F.sha2(F.col("id").cast("string"), 256))
        .alias("e")
    )
    lookup = spark.table("lookup").alias("l")
    query = (
        source.join(F.broadcast(lookup), F.col("e.value") == F.col("l.code"), "left")
        .groupBy("digest")
        .agg(F.sum(F.col("weight") * F.col("draw")).alias("score"))
    )
    code, result = replay(query)
    assert ".hint('broadcast')" in code
    assert ".alias('pos', 'value')" in code
    assert result.WhichOneof("rel_type") == "aggregate"


def test_broadcast_keeps_generator_scope_boundary(spark: SparkSession) -> None:
    base = spark.table("events")
    generated = base.select("id", F.posexplode("items").alias("pos", "value"))
    with pytest.raises(UnsupportedOperationError, match="unresolvable bound column"):
        compile_dataframe(plan(generated.hint("broadcast").select(base["id"])))
    replay(generated.hint("broadcast").select(generated["id"]))
