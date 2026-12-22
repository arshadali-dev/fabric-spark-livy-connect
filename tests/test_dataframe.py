import ast
import runpy
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import cast

import pytest
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.dataframe import DataFrame
from pyspark.sql.connect.proto import expressions_pb2 as expressions
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect.dataframe import compile_dataframe
from fabric.spark.livy.connect.errors import UnsupportedOperationError


@pytest.fixture
def session(offline_plan_client: Callable[[SparkSession], None]) -> Iterator[SparkSession]:
    spark = SparkSession("sc://localhost:1")
    offline_plan_client(spark)
    try:
        yield spark
    finally:
        spark.client.close()


def table() -> relations.Relation:
    relation = relations.Relation()
    relation.read.named_table.unparsed_identifier = "sf1.store_sales"
    return relation


def filtered(expression: expressions.Expression) -> relations.Relation:
    relation = relations.Relation()
    relation.filter.input.CopyFrom(table())
    relation.filter.condition.CopyFrom(expression)
    return relation


def test_example_compiles_exact_operations(
    session: SparkSession, isolated_example_import: None,
) -> None:
    path = Path(__file__).resolve().parents[1].joinpath("examples", "customer_summary_pyspark.py")
    result = runpy.run_path(str(path))["run_customer_summary"](session)
    program = compile_dataframe(cast(DataFrame, result)._plan.to_proto(session.client).root)
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "_df1 = _df0.filter(((_f.col('ss_customer_sk')).isNotNull() & "
        "(_f.col('ss_sales_price') > _f.lit(100).cast('int'))))",
        "_df2 = _df1.groupBy(_f.col('ss_customer_sk')).agg("
        "(_f.sum(_f.col('ss_sales_price'))).alias('total_amount'), "
        "(_f.count('*')).alias('order_count'))",
        "_df3 = _df2.filter((_f.col('total_amount') > _f.lit(1000).cast('int')))",
        "_df4 = _df3.orderBy((_f.col('total_amount')).desc_nulls_last())",
    )
    ast.parse("\n".join(program.statements))


@pytest.mark.parametrize(
    "method",
    [
        "asc_nulls_first",
        "asc_nulls_last",
        "desc_nulls_first",
        "desc_nulls_last",
    ],
)
def test_sort_preserves_null_order(session: SparkSession, method: str) -> None:
    result = session.table("t").orderBy(getattr(F.col("x"), method)())
    program = compile_dataframe(cast(DataFrame, result)._plan.to_proto(session.client).root)
    assert program.statements[-1] == f"_df1 = _df0.orderBy((_f.col('x')).{method}())"


def test_sql_leaf_and_global_aggregation() -> None:
    relation = relations.Relation()
    relation.aggregate.input.sql.query = "SELECT 1 AS x"
    relation.aggregate.group_type = relations.Aggregate.GROUP_TYPE_GROUPBY
    function = relation.aggregate.aggregate_expressions.add().unresolved_function
    function.function_name = "sum"
    function.arguments.add().unresolved_attribute.unparsed_identifier = "x"
    program = compile_dataframe(relation)
    assert program.statements == (
        "_df0 = spark.sql('SELECT 1 AS x')",
        "_df1 = _df0.groupBy().agg(_f.sum(_f.col('x')))",
    )


@pytest.mark.parametrize(
    ("kind", "value", "expected"),
    [
        ("byte", 12, "_f.lit(12).cast('tinyint')"),
        ("short", 300, "_f.lit(300).cast('smallint')"),
        ("integer", 100, "_f.lit(100).cast('int')"),
        ("long", 1, "_f.lit(1).cast('bigint')"),
        ("float", 1.5, "_f.lit(1.5).cast('float')"),
        ("double", 2.5, "_f.lit(2.5).cast('double')"),
        ("boolean", False, "_f.lit(False)"),
        ("string", "abc", "_f.lit('abc')"),
    ],
)
def test_literal_types_are_preserved(kind: str, value: object, expected: str) -> None:
    expression = expressions.Expression()
    setattr(expression.literal, kind, value)
    program = compile_dataframe(filtered(expression))
    assert program.statements[-1] == f"_df1 = _df0.filter({expected})"


@pytest.mark.parametrize("value", ["a'); raise RuntimeError('injected'); #", "x\n\\'\"\u2603"])
def test_identifiers_and_strings_remain_data(value: str) -> None:
    relation = table()
    relation.read.named_table.unparsed_identifier = value
    program = compile_dataframe(relation)
    tree = ast.parse(program.statements[0])
    assert len(tree.body) == 1
    assert isinstance(tree.body[0], ast.Assign)
    call = tree.body[0].value
    assert isinstance(call, ast.Call)
    assert ast.literal_eval(call.args[0]) == value

    expression = expressions.Expression()
    expression.literal.string = value
    program = compile_dataframe(filtered(expression))
    tree = ast.parse(program.statements[-1])
    assert isinstance(tree.body[0], ast.Assign)
    assert isinstance(tree.body[0].value, ast.Call)
    call = tree.body[0].value.args[0]
    assert isinstance(call, ast.Call)
    assert ast.literal_eval(call.args[0]) == value


@pytest.mark.parametrize(
    "mutation",
    [
        "streaming",
        "options",
        "data-source",
        "empty-read",
        "join",
        "project",
        "pivot",
        "udf",
        "internal",
        "unknown-function",
        "bad-arity",
        "bound-column",
        "metadata-column",
        "qualified-star",
        "alias-metadata",
        "multiple-aliases",
        "nan",
        "infinity",
        "byte-overflow",
        "short-overflow",
        "null",
        "decimal",
        "missing-expression",
        "bad-sort-direction",
        "bad-null-order",
        "write-sql",
        "sql-args",
    ],
)
def test_unsupported_semantics_are_rejected(mutation: str) -> None:
    relation = table()
    if mutation in {"streaming", "options", "data-source", "empty-read"}:
        if mutation == "streaming":
            relation.read.is_streaming = True
        elif mutation == "options":
            relation.read.named_table.options["mergeSchema"] = "true"
        elif mutation == "data-source":
            relation.read.data_source.format = "parquet"
        else:
            relation.read.named_table.unparsed_identifier = ""
    elif mutation in {"join", "project"}:
        getattr(relation, mutation).SetInParent()
    elif mutation == "pivot":
        relation.aggregate.input.CopyFrom(table())
        relation.aggregate.group_type = relations.Aggregate.GROUP_TYPE_PIVOT
    elif mutation in {"bad-sort-direction", "bad-null-order"}:
        relation.sort.input.CopyFrom(table())
        relation.sort.is_global = True
        order = relation.sort.order.add()
        order.child.unresolved_attribute.unparsed_identifier = "x"
        order.direction = 0 if mutation == "bad-sort-direction" else 1
        order.null_ordering = 0 if mutation == "bad-null-order" else 1
    elif mutation in {"write-sql", "sql-args"}:
        relation.sql.query = "DROP TABLE t" if mutation == "write-sql" else "SELECT :x"
        if mutation == "sql-args":
            relation.sql.args["x"].integer = 1
    else:
        expression = expressions.Expression()
        if mutation in {"udf", "internal", "unknown-function", "bad-arity"}:
            function = expression.unresolved_function
            function.function_name = "sum"
            function.arguments.add().literal.integer = 1
            if mutation == "udf":
                function.is_user_defined_function = True
            elif mutation == "internal":
                function.is_internal = True
            elif mutation == "unknown-function":
                function.function_name = "__import__('os').system"
            else:
                function.arguments.add().literal.integer = 2
        elif mutation in {"bound-column", "metadata-column"}:
            expression.unresolved_attribute.unparsed_identifier = "x"
            if mutation == "bound-column":
                expression.unresolved_attribute.plan_id = 0
            else:
                expression.unresolved_attribute.is_metadata_column = True
        elif mutation == "qualified-star":
            expression.unresolved_function.function_name = "count"
            expression.unresolved_function.arguments.add().unresolved_star.unparsed_target = "t.*"
        elif mutation in {"alias-metadata", "multiple-aliases"}:
            expression.alias.expr.literal.integer = 1
            expression.alias.name.append("x")
            if mutation == "alias-metadata":
                expression.alias.metadata = "{}"
            else:
                expression.alias.name.append("y")
        elif mutation in {"nan", "infinity"}:
            expression.literal.double = float("nan" if mutation == "nan" else "inf")
        elif mutation == "byte-overflow":
            expression.literal.byte = 128
        elif mutation == "short-overflow":
            expression.literal.short = -32769
        elif mutation in {"null", "decimal"}:
            getattr(expression.literal, mutation).SetInParent()
        relation = filtered(expression)
    with pytest.raises(UnsupportedOperationError):
        compile_dataframe(relation)


def test_unknown_protocol_fields_are_rejected() -> None:
    relation = relations.Relation.FromString(table().SerializeToString() + b"\xf8\x07\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        compile_dataframe(relation)


def test_plan_size_is_bounded() -> None:
    relation = table()
    relation.read.named_table.unparsed_identifier = "x" * 256_000
    with pytest.raises(UnsupportedOperationError, match="256 KB"):
        compile_dataframe(relation)


def test_generated_source_size_is_bounded() -> None:
    relation = table()
    relation.read.named_table.unparsed_identifier = "\x00" * 70_000
    with pytest.raises(UnsupportedOperationError, match="generated"):
        compile_dataframe(relation)


def test_plan_depth_is_bounded() -> None:
    relation = table()
    for _ in range(66):
        parent = relations.Relation()
        parent.filter.input.CopyFrom(relation)
        parent.filter.condition.literal.boolean = True
        relation = parent
    with pytest.raises(UnsupportedOperationError, match="complexity"):
        compile_dataframe(relation)


def test_plan_node_count_is_bounded() -> None:
    relation = relations.Relation()
    relation.aggregate.input.CopyFrom(table())
    relation.aggregate.group_type = relations.Aggregate.GROUP_TYPE_GROUPBY
    for _ in range(4096):
        relation.aggregate.aggregate_expressions.add().literal.integer = 1
    with pytest.raises(UnsupportedOperationError, match="complexity"):
        compile_dataframe(relation)


def test_nonlocal_plan_budget_is_exact_and_validation_does_not_mutate() -> None:
    relation = table()
    relation.common.source_info = "x" * 255_000
    relation.common.source_info += "x" * (256_000 - relation.ByteSize())
    assert relation.ByteSize() == 256_000
    before = relation.SerializeToString(deterministic=True)
    expected = ("_df0 = spark.table('sf1.store_sales')",)
    assert compile_dataframe(relation).statements == expected
    assert relation.SerializeToString(deterministic=True) == before
    relation.common.source_info += "x"
    assert relation.ByteSize() == 256_001
    with pytest.raises(UnsupportedOperationError, match="nonlocal DataFrame plan"):
        compile_dataframe(relation)


@pytest.mark.parametrize(("kind", "bits", "sql_type"), [
    ("byte", 8, "tinyint"), ("short", 16, "smallint"),
])
def test_narrow_integer_literal_edges_preserve_type(
    kind: str, bits: int, sql_type: str,
) -> None:
    expression = expressions.Expression()
    for value in (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1):
        setattr(expression.literal, kind, value)
        assert compile_dataframe(filtered(expression)).statements[-1] == (
            f"_df1 = _df0.filter(_f.lit({value}).cast({sql_type!r}))"
        )
    for value in (-(2 ** (bits - 1)) - 1, 2 ** (bits - 1)):
        setattr(expression.literal, kind, value)
        with pytest.raises(UnsupportedOperationError, match="outside its type range"):
            compile_dataframe(filtered(expression))
