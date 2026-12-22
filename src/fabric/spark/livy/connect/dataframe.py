"""Compile a bounded, read-only Connect plan into ordinary remote PySpark.

DataFrame functions and SQL expression strings use explicit built-in allowlists.
SQL relations retain query_from_relation's SELECT/SHOW contract, not a function sandbox.
Bound columns are resolved in the input's scope, never in a global plan-id registry;
ambiguous self-join references fail rather than change meaning.
Names in a join's output are resolved by Spark against that output, not guessed
from its inputs; Spark's analyzer rejects ambiguous output names.

Supported families include projections, batch joins/set operations, null handling,
groupBy/rollup/cube, explicit-value pivots, integer-bounded windows, repartition/coalesce
(hash, range and partition-ID), sample, partition-local sorts, describe/summary, unpivot
and native batch CSV/JSON/Parquet/text reads of remote paths (including Fabric Files/... paths).
Parameterless broadcast hints and multi-output explode/posexplode aliases are supported.
Readers require an explicit built-in format; they never upload client files. Tail, schema
dependent client-side rewrites, non-default cast modes and grouping sets are rejected. Streaming
reads and watermarks compile only with explicit allow_streaming_reads, which only the
opt-in writeStream start and schema analysis paths set. Shape-changing relations
deliberately stop ancestor column bindings: use columns from their immediate output
instead of stale ancestors.
Trusted serialized Python scalar and pandas/Arrow batch functions require explicit
opt-in, bounded payloads and matching preinstalled remote runtime dependencies.
"""

import datetime
import math
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from types import MappingProxyType

import sqlglot
from google.protobuf.message import Message
from pyspark.sql.connect.proto import commands_pb2 as commands
from pyspark.sql.connect.proto import expressions_pb2 as expressions
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.proto import types_pb2 as types
from sqlglot import exp
from sqlglot.errors import SqlglotError

from fabric.spark.livy.connect.errors import FabricResultError, UnsupportedOperationError
from fabric.spark.livy.connect.local_data import (
    DEFAULT_MAX_LOCAL_BYTES,
    DEFAULT_MAX_LOCAL_ROWS,
    LOCAL_IMPORTS,
    local_expression,
    validate_local_limits,
    validate_local_relation,
)
from fabric.spark.livy.connect.python_execution import (
    BATCH_EVAL_TYPES,
    DEFAULT_MAX_PYTHON_UDF_BYTES,
    PYTHON_PREAMBLE,
    SCALAR_EVAL_TYPES,
    validate_python_function,
    validate_python_limits,
)
from fabric.spark.livy.connect.query import query_from_relation
from fabric.spark.livy.connect.results import parse_schema

_MAX_BYTES = 256_000
_MAX_DEPTH = 64
_MAX_NODES = 4096
_STREAMING_REJECTED = (
    "Streaming reads are unsupported here. They require allow_streaming=True and can "
    "only start a writeStream query or answer schema/isStreaming/explain analysis; "
    "batch actions, writes, views, cache and checkpoints reject them."
)
_BINARY = {
    "and": "&",
    "or": "|",
    "==": "==",
    "=": "==",
    "!=": "!=",
    "<>": "!=",
    ">": ">",
    ">=": ">=",
    "<": "<",
    "<=": "<=",
    "+": "+",
    "-": "-",
    "*": "*",
    "/": "/",
    "%": "%",
}
_AGGREGATES = {"sum", "count", "min", "max", "avg"}
_GENERATOR_ALIASES = {
    "explode": {2},
    "explode_outer": {2},
    "posexplode": {2, 3},
    "posexplode_outer": {2, 3},
}
_NUMERIC_TYPES = {
    "byte": "tinyint",
    "short": "smallint",
    "integer": "int",
    "long": "bigint",
    "float": "float",
    "double": "double",
}
_PRIMITIVE_TYPES = {
    **_NUMERIC_TYPES,
    "null": "void",
    "binary": "binary",
    "boolean": "boolean",
    "string": "string",
    "date": "date",
    "timestamp": "timestamp",
    "timestamp_ntz": "timestamp_ntz",
}

# SQL built-ins, not Python/JVM method names. call_function preserves SQL argument
# semantics (including literal parameters) across PySpark wrapper API differences.
_FUNCTIONS: dict[str, tuple[int, int]] = {}
for _names, _arity in (
    (
        "abs sqrt cbrt exp expm1 log10 log2 log1p signum sign sin cos tan asin acos atan "
        "sinh cosh tanh asinh acosh atanh degrees radians floor ceil ceiling isnan "
        "lower upper length char_length character_length octet_length bit_length "
        "reverse initcap trim ltrim rtrim ascii bin hex unhex base64 unbase64 "
        "year quarter month day dayofmonth dayofweek dayofyear weekofyear hour minute second "
        "last_day to_date to_timestamp date unix_date timestamp_seconds timestamp_millis "
        "timestamp_micros unix_seconds unix_millis unix_micros "
        "sum count min max avg mean stddev stddev_samp stddev_pop variance var_samp var_pop "
        "skewness kurtosis collect_list collect_set first last any_value bool_and bool_or "
        "every grouping size array_distinct array_sort sort_array array_min array_max "
        "explode explode_outer posexplode posexplode_outer",
        (1, 1),
    ),
    (
        "pow power atan2 hypot pmod greatest least nanvl nullif ifnull nvl "
        "contains startswith endswith instr locate like ilike rlike regexp_like "
        "date_add date_sub add_months datediff months_between next_day trunc date_trunc "
        "date_format from_unixtime from_utc_timestamp to_utc_timestamp "
        "corr covar_pop covar_samp array_contains array_position array_remove "
        "array_union array_intersect array_except",
        (2, 2),
    ),
    (
        "row_number rank dense_rank percent_rank cume_dist current_date current_timestamp "
        "localtimestamp",
        (0, 0),
    ),
    ("ntile", (1, 1)),
    (
        "substring substr lpad rpad regexp_replace regexp_extract translate split_part "
        "substring_index nvl2",
        (3, 3),
    ),
    ("coalesce concat array struct hash xxhash64 grouping_id", (1, _MAX_NODES)),
):
    for _name in _names.split():
        _FUNCTIONS[_name] = _arity
_FUNCTIONS.update(
    {
        "round": (1, 2),
        "bround": (1, 2),
        "log": (1, 2),
        "ln": (1, 1),
        "to_date": (1, 2),
        "to_timestamp": (1, 2),
        "unix_timestamp": (0, 2),
        "from_unixtime": (1, 2),
        "split": (2, 3),
        "locate": (2, 3),
        "first": (1, 2),
        "last": (1, 2),
        "any_value": (1, 2),
        "months_between": (2, 3),
        "greatest": (2, _MAX_NODES),
        "least": (2, _MAX_NODES),
        "concat_ws": (2, _MAX_NODES),
        "format_string": (1, _MAX_NODES),
        "format_number": (2, 2),
        "lag": (1, 3),
        "lead": (1, 3),
        "nth_value": (2, 3),
        "approx_count_distinct": (1, 2),
        "percentile_approx": (2, 3),
        "sort_array": (1, 2),
        "array_join": (2, 3),
        "rand": (0, 1),
        "sequence": (2, 3),
        "map": (0, _MAX_NODES),
        "element_at": (2, 2),
        "sha2": (2, 2),
    }
)
# Side-effect-free built-ins. Reflection, file/identity, error-raising, XML and functions
# whose results the bridge cannot return (VARIANT, TIME, collations, sketches) stay out.
for _names, _arity in (
    (
        "md5 sha sha1 crc32 lcase ucase soundex quote char chr factorial rint cot csc sec "
        "bit_count flatten map_keys map_values map_entries map_from_entries array_compact "
        "array_size cardinality json_array_length json_object_keys is_valid_utf8 "
        "make_valid_utf8 validate_utf8 try_validate_utf8 url_encode url_decode "
        "try_url_decode typeof nullifzero zeroifnull date_from_unix_date weekday dayname "
        "monthname inline inline_outer count_if median std some bit_and bit_or "
        "bit_xor array_agg try_avg try_sum",
        (1, 1),
    ),
    (
        "e pi curdate now current_timezone current_database current_schema current_catalog "
        "monotonically_increasing_id spark_partition_id",
        (0, 0),
    ),
    (
        "left right repeat find_in_set encode regexp regexp_count regexp_substr equal_null "
        "shiftleft shiftright shiftrightunsigned bit_get getbit try_add try_subtract "
        "try_multiply try_divide try_mod date_diff dateadd date_part datepart extract "
        "array_append array_prepend array_repeat arrays_overlap get try_element_at "
        "map_contains_key map_from_arrays get_json_object session_window max_by min_by "
        "histogram_numeric regr_avgx regr_avgy regr_count regr_intercept regr_r2 regr_slope "
        "regr_sxx regr_sxy regr_syy to_char to_varchar to_number try_to_number",
        (2, 2),
    ),
    (
        "btrim to_binary try_to_binary to_json schema_of_json schema_of_csv to_csv "
        "to_timestamp_ltz to_timestamp_ntz try_to_timestamp try_to_date to_unix_timestamp "
        "first_value last_value mode listagg string_agg",
        (1, 2),
    ),
    (
        "replace levenshtein position regexp_extract_all regexp_instr parse_url "
        "try_parse_url from_json from_csv approx_percentile percentile convert_timezone",
        (2, 3),
    ),
    ("conv make_date array_insert slice", (3, 3)),
    ("str_to_map sentences", (1, 3)),
    ("randn", (0, 1)),
):
    for _name in _names.split():
        _FUNCTIONS[_name] = _arity
_FUNCTIONS.update(
    {
        "overlay": (3, 4),
        "mask": (1, 5),
        "make_dt_interval": (0, 4),
        "width_bucket": (4, 4),
        "window": (2, 4),
        "elt": (2, _MAX_NODES),
        "printf": (1, _MAX_NODES),
        "arrays_zip": (1, _MAX_NODES),
        "map_concat": (0, _MAX_NODES),
        "json_tuple": (2, _MAX_NODES),
        "named_struct": (2, _MAX_NODES),
    }
)
_SQL_FUNCTIONS = set(_FUNCTIONS) | {
    "case",
    "if",
    "cast",
    "try_cast",
    "extract",
    "ts_or_ds_add",
    "ts_or_ds_diff",
    "str_to_date",
    "str_to_time",
    "time_to_str",
    "time_to_unix",
    "unix_to_time",
    "timestamp_trunc",
    "date_diff",
    "day_of_month",
    "day_of_week",
    "day_of_year",
    "week_of_year",
    "array_size",
    "array_agg",
    "array_unique_agg",
    "array_to_string",
    "logical_and",
    "logical_or",
    "is_nan",
    "ceil",
    "starts_with",
    "ends_with",
    "generate_series",
    "var_map",
    "ts_or_ds_to_date",
}
_SQL_NODES = {
    "Column",
    "Identifier",
    "Literal",
    "Null",
    "Boolean",
    "Star",
    "Alias",
    "Paren",
    "Add",
    "Sub",
    "Mul",
    "Div",
    "Mod",
    "IntDiv",
    "Neg",
    "Not",
    "And",
    "Or",
    "EQ",
    "NEQ",
    "GT",
    "GTE",
    "LT",
    "LTE",
    "NullSafeEQ",
    "NullSafeNEQ",
    "Is",
    "In",
    "Between",
    "Like",
    "ILike",
    "RegexpLike",
    "Distinct",
    "Ordered",
    "Order",
    "Window",
    "WindowSpec",
    "IgnoreNulls",
    "RespectNulls",
    "DataType",
    "DataTypeParam",
    "Interval",
    "Var",
    "BitwiseAnd",
    "BitwiseOr",
    "BitwiseXor",
    "BitwiseNot",
}
_SQL_TYPES = {
    "NULL",
    "BOOLEAN",
    "TINYINT",
    "SMALLINT",
    "INT",
    "BIGINT",
    "FLOAT",
    "DOUBLE",
    "DECIMAL",
    "VARCHAR",
    "CHAR",
    "TEXT",
    "BINARY",
    "DATE",
    "TIMESTAMP",
    "TIMESTAMPNTZ",
    "ARRAY",
    "MAP",
    "STRUCT",
}


@dataclass(frozen=True)
class DataFramePreview:
    """Trusted generated source, produced only after validating the Connect plan."""

    statements: tuple[str, ...]
    result: str
    preamble: tuple[str, ...] = field(default=(), kw_only=True)
    runtime_compatibility: tuple[str, ...] = field(default=(), kw_only=True)


@dataclass
class _Scope:
    bindings: dict[int, list[str]] = field(default_factory=dict)
    aliases: dict[str, list[str]] = field(default_factory=dict)
    join_condition: bool = False
    using: set[str] = field(default_factory=set)

    def merge(self, other: "_Scope") -> "_Scope":
        result = _Scope(join_condition=True)
        for scope in (self, other):
            for key, values in scope.bindings.items():
                result.bindings.setdefault(key, []).extend(values)
            for alias, values in scope.aliases.items():
                result.aliases.setdefault(alias, []).extend(values)
        return result


def _only(message: Message, allowed: set[str]) -> None:
    extra = [item.name for item, _ in message.ListFields() if item.name not in allowed]
    if extra:
        raise UnsupportedOperationError(
            f"Unsupported {message.DESCRIPTOR.name} options: {', '.join(extra)}."
        )


def _named_table_options(options: Mapping[str, str]) -> dict[str, str]:
    """Accept only bounded Delta time-travel selectors, preserving their spelling."""
    result = dict(sorted(options.items()))
    seen: set[str] = set()
    for key, value in result.items():
        normalized = key.casefold()
        if normalized not in {"versionasof", "timestampasof"}:
            raise UnsupportedOperationError(f"Unsupported named table option: {key!r}.")
        if normalized in seen:
            raise UnsupportedOperationError("Duplicate case-insensitive named table option.")
        seen.add(normalized)
        if normalized == "versionasof":
            if (
                not re.fullmatch(r"(?:0|[1-9][0-9]{0,18})", value)
                or int(value) > 9_223_372_036_854_775_807
            ):
                raise UnsupportedOperationError(
                    "versionAsOf requires a non-negative signed 64-bit decimal integer."
                )
        else:
            if not re.fullmatch(
                r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
                r"(?:[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?"
                r"(?:Z|[+-][0-9]{2}:[0-9]{2})?)?",
                value,
            ):
                raise UnsupportedOperationError(
                    "timestampAsOf requires an ISO date or date-time with optional UTC offset."
                )
            try:
                datetime.datetime.fromisoformat(value)
                if re.search(r"[+-][0-9]{2}:[0-9]{2}$", value) and int(value[-2:]) > 59:
                    raise ValueError("Invalid offset minutes")
            except ValueError:
                raise UnsupportedOperationError("Invalid timestampAsOf date-time.") from None
    if len(seen) > 1:
        raise UnsupportedOperationError("versionAsOf and timestampAsOf cannot be combined.")
    return result


def _names_list(values: Iterable[str], label: str) -> list[str]:
    names = list(values)
    if any(not name or "\x00" in name for name in names):
        raise UnsupportedOperationError(f"A non-empty {label} without NUL is required.")
    return names


# DataFrame.summary statistics; anything else fails remotely after submission.
_SUMMARY_STATISTICS = frozenset({
    "count", "mean", "stddev", "min", "max", "count_distinct", "approx_count_distinct",
})


def _statistics(values: Iterable[str]) -> list[str]:
    names = list(values)
    for name in names:
        if name not in _SUMMARY_STATISTICS and not re.fullmatch(
            r"(?:100(?:\.0+)?|[0-9]{1,2}(?:\.[0-9]+)?)%", name
        ):
            raise UnsupportedOperationError(
                f"Unsupported summary statistic: {name!r}. Use count, mean, stddev, min, "
                "max, count_distinct, approx_count_distinct or a percentile such as '75%'."
            )
    return names


def contains_streaming_read(relation: relations.Relation) -> bool:
    """Report whether a plan reads a stream or sets a watermark, without compiling it."""
    pending: list[Message] = [relation]
    visited = 0
    while pending:
        message = pending.pop()
        visited += 1
        if visited > _MAX_NODES * 8:
            # Compilation rejects plans this large; treat them as streaming to stay strict.
            return True
        if isinstance(message, relations.Read) and message.is_streaming:
            return True
        if isinstance(message, relations.WithWatermark):
            return True
        for descriptor, value in message.ListFields():
            if descriptor.message_type is not None:
                if descriptor.message_type.GetOptions().map_entry:
                    continue
                pending.extend(value if descriptor.is_repeated else [value])
    return False


def compile_dataframe(
    relation: relations.Relation, *, max_local_rows: int = DEFAULT_MAX_LOCAL_ROWS,
    max_local_bytes: int = DEFAULT_MAX_LOCAL_BYTES,
    allow_python_udfs: bool = False,
    max_python_udf_bytes: int = DEFAULT_MAX_PYTHON_UDF_BYTES,
    remote_relations: Mapping[str, str] | None = None,
    registered_python_udfs: frozenset[str] = frozenset(),
    allow_streaming_reads: bool = False,
    pipeline: bool = False,
) -> DataFramePreview:
    """Validate all protocol semantics before returning any executable source.

    ``pipeline`` validates a pipeline flow relation: SQL relations may name pipeline
    STREAM inputs and combine with streaming reads; cached remote relations stay rejected.
    """
    compiler = _Compiler(
        max_local_rows=max_local_rows, max_local_bytes=max_local_bytes,
        allow_python_udfs=allow_python_udfs, max_python_udf_bytes=max_python_udf_bytes,
        remote_relations=remote_relations,
        registered_python_udfs=registered_python_udfs,
        allow_streaming_reads=allow_streaming_reads,
    )
    compiler.pipeline = pipeline
    compiler.validate_plan(relation)
    try:
        result = compiler.relation(relation, 0)
    except RecursionError:
        raise UnsupportedOperationError(
            "The DataFrame plan exceeds the complexity limit."
        ) from None
    return compiler.finish(result)


def validate_datatype(value: types.DataType) -> None:
    """Validate a table schema: a struct of named columns with allowlisted types."""
    if value.WhichOneof("kind") != "struct":
        raise UnsupportedOperationError("A table schema must be a struct type.")
    _only(value.struct, {"fields"})
    if len(value.struct.fields) > _MAX_NODES:
        raise UnsupportedOperationError("The table schema has too many columns.")
    compiler = _Compiler()
    names: set[str] = set()
    for item in value.struct.fields:
        _only(item, {"name", "data_type", "nullable", "metadata"})
        folded = item.name.casefold()
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", item.name) or folded in names:
            raise UnsupportedOperationError("Table schema columns need distinct simple names.")
        if len(item.metadata) > 4096:
            raise UnsupportedOperationError("Table schema column metadata is too large.")
        names.add(folded)
        compiler.datatype(item.data_type, 1)


def compile_python_udf_registration(
    command: commands.Command, *, allow_python_udfs: bool = False,
    max_python_udf_bytes: int = DEFAULT_MAX_PYTHON_UDF_BYTES,
) -> DataFramePreview:
    """Compile standard spark.udf.register without executing or loading its payload."""
    _only(command, {"register_function"})
    if command.WhichOneof("command_type") != "register_function":
        raise UnsupportedOperationError("A Python register_function command is required.")
    if command.ByteSize() > _MAX_BYTES + max_python_udf_bytes:
        raise UnsupportedOperationError("The Python registration command exceeds the size limit.")
    known = commands.Command()
    known.CopyFrom(command)
    known.DiscardUnknownFields()
    if known.SerializeToString(deterministic=True) != command.SerializeToString(deterministic=True):
        raise UnsupportedOperationError("Unknown fields in the Python registration command.")
    value = command.register_function
    if value.arguments:
        raise UnsupportedOperationError("Python UDF registration does not accept bound arguments.")
    compiler = _Compiler(
        allow_python_udfs=allow_python_udfs, max_python_udf_bytes=max_python_udf_bytes,
    )
    udf = compiler.python_function(value)
    compiler.statements.append(f"spark.udf.register({value.function_name!r}, {udf})")
    return compiler.finish("None")


class _Compiler:
    def __init__(
        self, *, max_local_rows: int = DEFAULT_MAX_LOCAL_ROWS,
        max_local_bytes: int = DEFAULT_MAX_LOCAL_BYTES,
        allow_python_udfs: bool = False,
        max_python_udf_bytes: int = DEFAULT_MAX_PYTHON_UDF_BYTES,
        remote_relations: Mapping[str, str] | None = None,
        registered_python_udfs: frozenset[str] = frozenset(),
        allow_streaming_reads: bool = False,
    ) -> None:
        validate_local_limits(max_local_rows, max_local_bytes)
        validate_python_limits(allow_python_udfs, max_python_udf_bytes)
        if type(allow_streaming_reads) is not bool:
            raise ValueError("allow_streaming_reads must be a boolean.")
        self.allow_streaming_reads = allow_streaming_reads
        self.pipeline = False
        self.streaming_reads = 0
        self.stream_tables: list[str] = []
        self.stream_paths: list[str] = []
        self.allow_python_udfs = allow_python_udfs
        self.max_python_udf_bytes = max_python_udf_bytes
        self.remote_relations = MappingProxyType(dict(remote_relations or {}))
        self.registered_python_udfs = registered_python_udfs
        self.python_bytes = 0
        self.python_source_bytes = 0
        self.python_requirements: list[str] = []
        self.max_local_rows = max_local_rows
        self.max_local_bytes = max_local_bytes
        self.local_rows = 0
        self.local_bytes = 0
        self.local_source_bytes = 0
        self.local_arrow_bytes = 0
        self.local_imports = False
        self.statements: list[str] = []
        self.scopes: dict[str, _Scope] = {}
        self.nodes = 0
        self.window_import = False
        self.reader_schema_import = False

    def validate_plan(self, relation: relations.Relation) -> None:
        python_budget = self.max_python_udf_bytes if self.allow_python_udfs else 0
        if relation.ByteSize() > _MAX_BYTES + self.max_local_bytes + python_budget:
            limits = f"max_local_bytes={self.max_local_bytes}"
            if self.allow_python_udfs:
                limits += f" and max_python_udf_bytes={self.max_python_udf_bytes}"
            raise UnsupportedOperationError(
                f"The DataFrame plan exceeds the nonlocal 256 KB budget plus {limits}."
            )
        known = relations.Relation()
        known.CopyFrom(relation)
        known.DiscardUnknownFields()
        if known.SerializeToString(deterministic=True) != relation.SerializeToString(
            deterministic=True
        ):
            raise UnsupportedOperationError("Unknown fields in the DataFrame protocol version.")
        pending: list[tuple[Message, int]] = [(known, 0)]
        nodes = 0
        while pending:
            message, depth = pending.pop()
            nodes += 1
            if depth > _MAX_DEPTH * 3 or nodes > _MAX_NODES * 8:
                raise UnsupportedOperationError("The DataFrame plan exceeds the complexity limit.")
            if message.DESCRIPTOR.full_name == relations.LocalRelation.DESCRIPTOR.full_name:
                message.ClearField("data")
            if message.DESCRIPTOR.full_name == "spark.connect.PythonUDF":
                message.ClearField("command")
            for descriptor, value in message.ListFields():
                if descriptor.message_type is not None:
                    if descriptor.message_type.GetOptions().map_entry:
                        continue
                    children = value if descriptor.is_repeated else [value]
                    pending.extend((child, depth + 1) for child in children)
        if known.ByteSize() > _MAX_BYTES:
            raise UnsupportedOperationError("The nonlocal DataFrame plan exceeds the 256 KB limit.")

    def finish(self, result: str) -> DataFramePreview:
        size = sum(len(line.encode("utf-8")) + 1 for line in self.statements)
        if size - self.local_source_bytes - self.python_source_bytes > _MAX_BYTES:
            raise UnsupportedOperationError("The generated DataFrame workload exceeds 256 KB.")
        preamble = PYTHON_PREAMBLE if self.python_requirements else ()
        return DataFramePreview(
            tuple(self.statements), result, preamble=preamble,
            runtime_compatibility=tuple(dict.fromkeys(self.python_requirements)),
        )

    def python_function(
        self, value: expressions.CommonInlineUserDefinedFunction,
        eval_types: frozenset[int] = SCALAR_EVAL_TYPES,
    ) -> str:
        function = validate_python_function(
            value, allow_python_udfs=self.allow_python_udfs,
            max_python_udf_bytes=self.max_python_udf_bytes, eval_types=eval_types,
        )
        self.python_bytes += function.payload_bytes
        if self.python_bytes > self.max_python_udf_bytes:
            raise UnsupportedOperationError(
                "Aggregate Python closures exceed "
                f"max_python_udf_bytes={self.max_python_udf_bytes}."
            )
        self.python_source_bytes += len(function.encoded)
        self.python_requirements.append(function.requirement)
        variable = f"_python_udf{len(self.statements)}"
        self.statements.append(f"{variable} = {function.expression()}")
        return variable

    def python_relation(self, kind: str, value: Message, depth: int) -> str:
        allowed = {
            "map_partitions": {"input", "func", "is_barrier"},
            "group_map": {"input", "func", "grouping_expressions"},
            "co_group_map": {
                "input", "other", "func", "input_grouping_expressions",
                "other_grouping_expressions",
            },
        }
        _only(value, allowed[kind])
        if not value.HasField("input") or not value.HasField("func"):
            raise UnsupportedOperationError("Python batch execution requires input and function.")
        udf = self.python_function(value.func, BATCH_EVAL_TYPES[kind])
        source = self.relation(value.input, depth + 1)
        scope = self.scopes[source]
        args = [self.expression(item, depth + 1, scope) for item in value.func.arguments]
        arrow = value.func.python_udf.eval_type in {207, 209, 210}
        suffix = "Arrow" if arrow else "Pandas"
        if kind == "map_partitions":
            jc = f"{udf}({', '.join(args)})._jc"
            call = f"{source}._jdf.mapIn{suffix}({jc}, {value.is_barrier!r}, None)"
        elif kind == "group_map":
            groups = [
                self.expression(item, depth + 1, scope) for item in value.grouping_expressions
            ]
            jc = f"{udf}({', '.join(args)})._jc"
            call = f"{source}.groupBy({', '.join(groups)})._jgd.flatMapGroupsIn{suffix}({jc})"
        else:
            if not value.HasField("other") or value.func.arguments:
                raise UnsupportedOperationError(
                    "CoGroupMap requires both inputs and no explicit function arguments."
                )
            other = self.relation(value.other, depth + 1)
            left_groups = [
                self.expression(item, depth + 1, scope)
                for item in value.input_grouping_expressions
            ]
            right_groups = [
                self.expression(item, depth + 1, self.scopes[other])
                for item in value.other_grouping_expressions
            ]
            if len(left_groups) != len(right_groups):
                raise UnsupportedOperationError(
                    "Cogroup inputs require the same grouping key count."
                )
            jc = (
                f"{udf}(*([{source}[c] for c in {source}.columns] + "
                f"[{other}[c] for c in {other}.columns]))._jc"
            )
            call = (
                f"{source}.groupBy({', '.join(left_groups)})._jgd.flatMapCoGroupsIn{suffix}("
                f"{other}.groupBy({', '.join(right_groups)})._jgd, {jc})"
            )
        return f"_FabricPythonDataFrame({call}, {source}.sparkSession)"

    def _visit(self, depth: int) -> None:
        self.nodes += 1
        if depth > _MAX_DEPTH or self.nodes > _MAX_NODES:
            raise UnsupportedOperationError("The DataFrame plan exceeds the complexity limit.")

    def relation(self, node: relations.Relation, depth: int) -> str:
        self._visit(depth)
        kind = node.WhichOneof("rel_type")
        supported = {
            "read",
            "sql",
            "range",
            "filter",
            "project",
            "with_columns",
            "with_columns_renamed",
            "drop",
            "aggregate",
            "sort",
            "limit",
            "offset",
            "subquery_alias",
            "join",
            "set_op",
            "deduplicate",
            "fill_na",
            "drop_na",
            "replace",
            "local_relation",
            "to_df",
            "hint",
            "map_partitions",
            "group_map",
            "co_group_map",
            "cached_remote_relation",
            "ml_relation",
            "with_watermark",
            "repartition",
            "repartition_by_expression",
            "sample",
            "describe",
            "summary",
            "unpivot",
        }
        if kind not in supported:
            raise UnsupportedOperationError(f"Unsupported DataFrame relation: {kind}.")
        assert kind is not None
        _only(node, {"common", kind})
        _only(node.common, {"plan_id", "source_info", "origin"})
        scope = _Scope()
        if kind == "cached_remote_relation":
            _only(node.cached_remote_relation, {"relation_id"})
            handle = node.cached_remote_relation.relation_id
            if not handle or handle not in self.remote_relations:
                raise UnsupportedOperationError(
                    "Unknown or released cached remote relation handle in this owning session."
                )
            code = self.remote_relations[handle]
            if not isinstance(code, str) or not re.fullmatch(r"_fabric_owned_[0-9a-f]{32}", code):
                raise UnsupportedOperationError("Invalid owned remote relation variable.")
        elif kind == "ml_relation":
            from fabric.spark.livy.connect.ml import compile_stateless_ml

            code = compile_stateless_ml(
                node.ml_relation,
                lambda child: self.relation(child, depth + 1),
            )
        elif kind in BATCH_EVAL_TYPES:
            code = self.python_relation(kind, getattr(node, kind), depth)
        elif kind == "local_relation":
            value = validate_local_relation(
                node.local_relation, max_local_rows=self.max_local_rows,
                max_local_bytes=self.max_local_bytes,
            )
            self.local_rows += value.rows
            self.local_bytes += value.input_bytes
            self.local_arrow_bytes += len(value.arrow)
            if self.local_rows > self.max_local_rows:
                raise UnsupportedOperationError(
                    f"Aggregate local data exceeds max_local_rows={self.max_local_rows}."
                )
            if max(self.local_bytes, self.local_arrow_bytes) > self.max_local_bytes:
                raise UnsupportedOperationError(
                    f"Aggregate local data exceeds max_local_bytes={self.max_local_bytes}."
                )
            if not self.local_imports:
                self.statements.extend(LOCAL_IMPORTS)
                self.local_imports = True
            self.local_source_bytes += len(value.encoded)
            code = local_expression(value)
        elif kind == "read":
            read = node.read
            _only(read, {"named_table", "data_source", "is_streaming"})
            if read.is_streaming:
                if not self.allow_streaming_reads:
                    raise UnsupportedOperationError(_STREAMING_REJECTED)
                code = self.stream_read(read)
            elif read.HasField("data_source"):
                code = self.file_read(read.data_source)
            elif read.HasField("named_table"):
                _only(read.named_table, {"unparsed_identifier", "options"})
                name = read.named_table.unparsed_identifier
                if not name:
                    raise UnsupportedOperationError("A table identifier is required.")
                options = _named_table_options(read.named_table.options)
                code = (
                    f"spark.read.options(**{options!r}).table({name!r})"
                    if options else f"spark.table({name!r})"
                )
            else:
                raise UnsupportedOperationError(
                    "Unsupported read: a named table or native file source is required."
                )
        elif kind == "sql":
            if self.pipeline:
                from fabric.spark.livy.connect.pipelines import pipeline_relation_query

                code = f"spark.sql({pipeline_relation_query(node)!r})"
            elif self.allow_streaming_reads:
                raise UnsupportedOperationError(
                    "SQL relations cannot be combined with streaming reads; build the "
                    "static side with spark.table(...) or the DataFrame API."
                )
            else:
                code = f"spark.sql({query_from_relation(node)!r})"
        elif kind == "range":
            value = node.range
            _only(value, {"start", "end", "step", "num_partitions"})
            if value.step == 0 or (value.HasField("num_partitions") and value.num_partitions <= 0):
                raise UnsupportedOperationError("Unsupported range: invalid step/num_partitions.")
            partitions = (
                f", numPartitions={value.num_partitions}"
                if value.HasField("num_partitions")
                else ""
            )
            # Classic range can retain a fixed-width JVM encoder. Project to Row
            # semantics like Connect before transformations such as widening unions.
            code = f"spark.range({value.start}, {value.end}, {value.step}{partitions}).select('*')"
        elif kind == "join":
            code, scope = self.join(node.join, depth)
        elif kind == "set_op":
            code = self.set_operation(node.set_op, depth)
        elif kind == "with_watermark":
            from fabric.spark.livy.connect.streaming import event_time_column, watermark_delay

            watermark = node.with_watermark
            _only(watermark, {"input", "event_time", "delay_threshold"})
            if not self.allow_streaming_reads:
                raise UnsupportedOperationError(
                    "withWatermark is supported only on streaming DataFrames started with "
                    "writeStream (allow_streaming=True)."
                )
            column = event_time_column(watermark.event_time)
            delay = watermark_delay(watermark.delay_threshold)
            source = self.relation(watermark.input, depth + 1)
            input_scope = self.scopes[source]
            scope = _Scope(
                {key: list(items) for key, items in input_scope.bindings.items()},
                {key: list(items) for key, items in input_scope.aliases.items()},
                input_scope.join_condition,
                set(input_scope.using),
            )
            code = f"{source}.withWatermark({column!r}, {delay!r})"
        else:
            value = getattr(node, kind)
            allowed = {
                "filter": {"condition"},
                "project": {"expressions"},
                "with_columns": {"aliases"},
                "with_columns_renamed": {"renames", "rename_columns_map"},
                "drop": {"columns", "column_names"},
                "aggregate": {
                    "group_type",
                    "grouping_expressions",
                    "aggregate_expressions",
                    "pivot",
                },
                "sort": {"order", "is_global"},
                "limit": {"limit"},
                "offset": {"offset"},
                "subquery_alias": {"alias"},
                "deduplicate": {"column_names", "all_columns_as_keys", "within_watermark"},
                "fill_na": {"cols", "values"},
                "drop_na": {"cols", "min_non_nulls"},
                "replace": {"cols", "replacements"},
                "to_df": {"column_names"},
                "hint": {"name", "parameters"},
                "repartition": {"num_partitions", "shuffle"},
                "repartition_by_expression": {"partition_exprs", "num_partitions"},
                "sample": {
                    "lower_bound", "upper_bound", "with_replacement", "seed",
                    "deterministic_order",
                },
                "describe": {"cols"},
                "summary": {"statistics"},
                "unpivot": {"ids", "values", "variable_column_name", "value_column_name"},
            }[kind]
            _only(value, {"input"} | allowed)
            source = self.relation(value.input, depth + 1)
            input_scope = self.scopes[source]
            if kind in {
                "filter", "sort", "limit", "offset", "subquery_alias", "deduplicate", "hint",
                "repartition", "repartition_by_expression", "sample",
            }:
                scope = _Scope(
                    {key: list(items) for key, items in input_scope.bindings.items()},
                    {key: list(items) for key, items in input_scope.aliases.items()},
                    input_scope.join_condition,
                    set(input_scope.using),
                )
            if kind == "to_df":
                code = f"{source}.toDF(*{list(value.column_names)!r})"
            elif kind == "hint":
                if value.name.lower() != "broadcast" or value.parameters:
                    raise UnsupportedOperationError(
                        "Only a parameterless broadcast hint is supported."
                    )
                code = f"{source}.hint('broadcast')"
            elif kind == "filter":
                condition = self.expression(value.condition, depth + 1, input_scope)
                code = f"{source}.filter({condition})"
            elif kind == "project":
                values = [
                    self.expression(item, depth + 1, input_scope, star=True)
                    for item in value.expressions
                ]
                code = f"{source}.select({', '.join(values)})"
            elif kind == "with_columns":
                names: set[str] = set()
                columns = []
                for alias in value.aliases:
                    name = self.alias_name(alias)
                    if name in names:
                        raise UnsupportedOperationError("Duplicate with_columns alias.")
                    names.add(name)
                    child = self.expression(alias.expr, depth + 1, input_scope)
                    columns.append(f"{name!r}: {child}")
                code = f"{source}.withColumns({{{', '.join(columns)}}})"
            elif kind == "with_columns_renamed":
                if value.renames and value.rename_columns_map:
                    raise UnsupportedOperationError("Conflicting with_columns_renamed options.")
                renames = dict(value.rename_columns_map)
                for rename in value.renames:
                    _only(rename, {"col_name", "new_col_name"})
                    if rename.col_name in renames:
                        raise UnsupportedOperationError("Duplicate with_columns_renamed source.")
                    renames[rename.col_name] = rename.new_col_name
                if any(new != old and new in renames for old, new in renames.items()):
                    raise UnsupportedOperationError(
                        "Unsupported overlapping with_columns_renamed sources/targets."
                    )
                code = f"{source}.withColumnsRenamed({renames!r})"
            elif kind == "drop":
                columns = [repr(name) for name in value.column_names]
                columns.extend(
                    self.expression(item, depth + 1, input_scope) for item in value.columns
                )
                code = f"{source}.drop({', '.join(columns)})"
            elif kind == "aggregate":
                code = self.aggregate(source, value, depth, input_scope)
            elif kind == "sort":
                if not value.order:
                    raise UnsupportedOperationError("A sort requires at least one order.")
                orders = [self.sort_order(item, depth + 1, input_scope) for item in value.order]
                # Like a Connect server, an unset is_global sorts within partitions.
                method = "orderBy" if value.is_global else "sortWithinPartitions"
                code = f"{source}.{method}({', '.join(orders)})"
            elif kind == "repartition":
                if value.num_partitions <= 0:
                    raise UnsupportedOperationError("repartition/coalesce need numPartitions > 0.")
                method = "repartition" if value.shuffle else "coalesce"
                code = f"{source}.{method}({value.num_partitions})"
            elif kind == "repartition_by_expression":
                code = self.repartition_by_expression(source, value, depth, input_scope)
            elif kind == "sample":
                code = self.sample(source, value)
            elif kind == "describe":
                code = f"{source}.describe(*{_names_list(value.cols, 'describe column')!r})"
            elif kind == "summary":
                code = f"{source}.summary(*{_statistics(value.statistics)!r})"
            elif kind == "unpivot":
                code = self.unpivot(source, value, depth, input_scope)
            elif kind in {"limit", "offset"}:
                count = getattr(value, kind)
                if count < 0:
                    raise UnsupportedOperationError(f"Unsupported negative {kind}.")
                code = f"{source}.{kind}({count})"
            elif kind == "subquery_alias":
                if not value.alias:
                    raise UnsupportedOperationError("An empty subquery_alias is unsupported.")
                code = f"{source}.alias({value.alias!r})"
                scope.aliases = {}
            elif kind == "deduplicate":
                if value.within_watermark or (value.all_columns_as_keys and value.column_names):
                    raise UnsupportedOperationError("Unsupported deduplicate options.")
                code = (
                    f"{source}.distinct()"
                    if value.all_columns_as_keys
                    else f"{source}.dropDuplicates({list(value.column_names)!r})"
                )
            else:
                code = self.null_operation(source, kind, value, depth)
        variable = f"_df{len(self.statements)}"
        self.statements.append(f"{variable} = {code}")
        if node.common.HasField("plan_id"):
            scope.bindings[node.common.plan_id] = [variable]
        if kind == "subquery_alias":
            scope.aliases[node.subquery_alias.alias.casefold()] = [variable]
        self.scopes[variable] = scope
        return variable

    def file_read(self, value: relations.Read.DataSource) -> str:
        _only(value, {"format", "schema", "options", "paths"})
        # Do not inherit spark.sql.sources.default: it can name an arbitrary provider.
        if value.format.lower() not in {"csv", "json", "parquet", "text"}:
            raise UnsupportedOperationError(
                "File reads require an explicit csv, json, parquet or text format."
            )
        options = dict(sorted(value.options.items()))
        keys = [key.lower() for key in options]
        if len(keys) != len(set(keys)):
            raise UnsupportedOperationError("Duplicate case-insensitive file reader options.")
        if "paths" in keys:
            raise UnsupportedOperationError(
                "Use the reader's path list, not the internal 'paths' option."
            )
        paths = list(value.paths)
        option_path = next((v for k, v in options.items() if k.lower() == "path"), None)
        if option_path is not None and paths:
            raise UnsupportedOperationError(
                "Supply file paths either as arguments or as a path option, not both."
            )
        if not paths and option_path is None:
            raise UnsupportedOperationError("At least one remote file path is required.")
        for path in paths if option_path is None else [option_path]:
            if not path.strip() or "\x00" in path:
                raise UnsupportedOperationError("File paths must be nonempty and contain no NUL.")
            if (
                re.match(r"(?i)^(?:file:|local:|[a-z]:)", path)
                or path.startswith(("\\", "~/", "~\\"))
            ):
                raise UnsupportedOperationError(
                    "Client-local file paths are unsupported; supply remote Spark paths. "
                    "Files/... paths are resolved by Fabric, not uploaded from the client."
                )
        code = f"spark.read.format({value.format!r})"
        if value.schema:
            code += self.reader_schema(value.schema)
        if options:
            code += f".options(**{options!r})"
        return code + (f".load({paths!r})" if paths else ".load()")

    def reader_schema(self, text: str) -> str:
        # OSS sends schema="" for inference. JSON StructTypes must not be passed to
        # classic .schema(str), whose string overload parses DDL, not JSON.
        if text.lstrip().startswith(("{", "[", '"')):
            try:
                schema = parse_schema(text)
            except FabricResultError:
                raise UnsupportedOperationError(
                    "Unsupported file reader JSON schema."
                ) from None
            if not self.reader_schema_import:
                self.statements.append(
                    "from pyspark.sql.types import StructType as _ReaderStructType"
                )
                self.reader_schema_import = True
            return f".schema(_ReaderStructType.fromJson({schema.jsonValue()!r}))"
        # Spark's schema parser consumes DDL as data, not a SQL statement.
        return f".schema({text!r})"

    def stream_read(self, read: relations.Read) -> str:
        """Compile an opt-in streaming source; Delta table providers are checked at start."""
        from fabric.spark.livy.connect import streaming

        self.streaming_reads += 1
        if read.HasField("named_table"):
            _only(read.named_table, {"unparsed_identifier", "options"})
            name = streaming.stream_table_name(read.named_table.unparsed_identifier)
            options = streaming.source_options(read.named_table.options, "delta")
            self.stream_tables.append(name)
            reader = "spark.readStream" + (f".options(**{options!r})" if options else "")
            return f"{reader}.table({name!r})"
        if not read.HasField("data_source"):
            raise UnsupportedOperationError(
                "Unsupported streaming read: a Delta table or native file source is required."
            )
        value = read.data_source
        _only(value, {"format", "schema", "options", "paths"})
        source_format = value.format.lower()
        if source_format not in streaming.SOURCE_FORMATS:
            raise UnsupportedOperationError(
                "Streaming reads require an explicit delta, parquet, csv, json or text format."
            )
        if len(value.paths) != 1:
            raise UnsupportedOperationError("Streaming file reads require exactly one remote path.")
        path = streaming.remote_path(value.paths[0], "streaming source path")
        options = streaming.source_options(value.options, source_format)
        if source_format == "delta" and value.schema:
            raise UnsupportedOperationError("Delta streaming sources do not accept a schema.")
        if source_format in {"csv", "json", "parquet"} and not value.schema:
            raise UnsupportedOperationError(
                f"Streaming {source_format} sources require an explicit schema."
            )
        code = f"spark.readStream.format({source_format!r})"
        if value.schema:
            code += self.reader_schema(value.schema)
        if options:
            code += f".options(**{options!r})"
        self.stream_paths.append(path)
        return code + f".load({path!r})"

    def join(self, value: relations.Join, depth: int) -> tuple[str, _Scope]:
        _only(value, {"left", "right", "join_condition", "join_type", "using_columns"})
        how = {
            1: "inner",
            2: "full",
            3: "left",
            4: "right",
            5: "left_anti",
            6: "left_semi",
            7: "cross",
        }.get(value.join_type)
        if how is None or (value.using_columns and value.HasField("join_condition")):
            raise UnsupportedOperationError("Unsupported join type/condition options.")
        left = self.relation(value.left, depth + 1)
        right = self.relation(value.right, depth + 1)
        scope = self.scopes[left].merge(self.scopes[right])
        scope.using = set(value.using_columns)
        on = "None"
        if value.using_columns:
            if len(scope.using) != len(value.using_columns) or "" in scope.using:
                raise UnsupportedOperationError("Unsupported join using_columns.")
            on = repr(list(value.using_columns))
        elif value.HasField("join_condition"):
            on = self.expression(value.join_condition, depth + 1, scope)
        if how in {"left_anti", "left_semi"}:
            scope = self.scopes[left].merge(_Scope())
        scope.join_condition = False
        return f"{left}.join({right}, on={on}, how={how!r})", scope

    def set_operation(self, value: relations.SetOperation, depth: int) -> str:
        _only(
            value,
            {
                "left_input",
                "right_input",
                "set_op_type",
                "is_all",
                "by_name",
                "allow_missing_columns",
            },
        )
        left = self.relation(value.left_input, depth + 1)
        right = self.relation(value.right_input, depth + 1)
        if value.set_op_type == relations.SetOperation.SET_OP_TYPE_UNION:
            if value.allow_missing_columns and not value.by_name:
                raise UnsupportedOperationError("Union allow_missing_columns requires by_name.")
            code = (
                f"{left}.unionByName({right}, allowMissingColumns={value.allow_missing_columns})"
                if value.by_name
                else f"{left}.union({right})"
            )
            return code if value.is_all else f"{code}.distinct()"
        if value.by_name or value.allow_missing_columns:
            raise UnsupportedOperationError("Only union supports by_name set_op options.")
        if value.set_op_type == relations.SetOperation.SET_OP_TYPE_INTERSECT:
            method = "intersectAll" if value.is_all else "intersect"
        elif value.set_op_type == relations.SetOperation.SET_OP_TYPE_EXCEPT:
            method = "exceptAll" if value.is_all else "subtract"
        else:
            raise UnsupportedOperationError("Unsupported set_op type.")
        return f"{left}.{method}({right})"

    def aggregate(
        self,
        source: str,
        value: relations.Aggregate,
        depth: int,
        scope: _Scope,
    ) -> str:
        method = {1: "groupBy", 2: "rollup", 3: "cube", 4: "groupBy"}.get(value.group_type)
        if method is None or not value.aggregate_expressions:
            raise UnsupportedOperationError("Unsupported aggregate group type or empty aggregates.")
        groups = ", ".join(
            self.expression(item, depth + 1, scope) for item in value.grouping_expressions
        )
        code = f"{source}.{method}({groups})"
        if value.group_type == relations.Aggregate.GROUP_TYPE_PIVOT:
            pivot = value.pivot
            _only(pivot, {"col", "values"})
            # GroupedData.pivot takes a name, not a Column. Require a direct input
            # column and explicit values to avoid an eager, unbounded distinct job.
            if pivot.col.WhichOneof("expr_type") != "unresolved_attribute" or not pivot.values:
                raise UnsupportedOperationError(
                    "Unsupported pivot: column and explicit values needed."
                )
            self.expression(pivot.col, depth + 1, scope)
            name = pivot.col.unresolved_attribute.unparsed_identifier
            pivot_values = [self.literal_value(item, depth + 1) for item in pivot.values]
            code += f".pivot({name!r}, {pivot_values!r})"
        elif value.HasField("pivot"):
            raise UnsupportedOperationError("Unsupported pivot on a non-pivot aggregate.")
        values = ", ".join(
            self.expression(item, depth + 1, scope) for item in value.aggregate_expressions
        )
        return f"{code}.agg({values})"

    def repartition_by_expression(
        self, source: str, value: relations.RepartitionByExpression, depth: int, scope: _Scope,
    ) -> str:
        if value.HasField("num_partitions") and value.num_partitions <= 0:
            raise UnsupportedOperationError("repartition needs numPartitions > 0.")
        count = [str(value.num_partitions)] if value.HasField("num_partitions") else []
        kinds = {item.WhichOneof("expr_type") for item in value.partition_exprs}
        if kinds == {"direct_shuffle_partition_id"}:
            if len(value.partition_exprs) != 1 or not count:
                raise UnsupportedOperationError(
                    "repartitionById needs numPartitions and one partition ID column."
                )
            item = value.partition_exprs[0]
            _only(item, {"direct_shuffle_partition_id", "common"})
            _only(item.direct_shuffle_partition_id, {"child"})
            child = self.expression(item.direct_shuffle_partition_id.child, depth + 1, scope)
            return f"{source}.repartitionById({count[0]}, {child})"
        if kinds == {"sort_order"}:
            orders = [
                self.sort_order(item.sort_order, depth + 1, scope)
                for item in value.partition_exprs
            ]
            return f"{source}.repartitionByRange({', '.join(count + orders)})"
        if not kinds & {"sort_order", "direct_shuffle_partition_id"}:
            columns = [self.expression(item, depth + 1, scope) for item in value.partition_exprs]
            if not count and not columns:
                raise UnsupportedOperationError("repartition needs numPartitions or columns.")
            return f"{source}.repartition({', '.join(count + columns)})"
        raise UnsupportedOperationError(
            "Unsupported mix of range, ID and hash partitioning expressions."
        )

    def sample(self, source: str, value: relations.Sample) -> str:
        # randomSplit sends lower bounds and deterministic ordering; only sample() is mapped.
        if value.lower_bound != 0.0 or value.deterministic_order:
            raise UnsupportedOperationError(
                "Only DataFrame.sample is supported; randomSplit is not supported."
            )
        fraction = value.upper_bound
        if not math.isfinite(fraction) or fraction < 0 or (
            fraction > 1 and not value.with_replacement
        ):
            raise UnsupportedOperationError(
                "sample needs a finite fraction >= 0, at most 1 without replacement."
            )
        seed = f", seed={value.seed}" if value.HasField("seed") else ""
        return (
            f"{source}.sample(withReplacement={bool(value.with_replacement)!r}, "
            f"fraction={fraction!r}{seed})"
        )

    def unpivot(
        self, source: str, value: relations.Unpivot, depth: int, scope: _Scope,
    ) -> str:
        if not value.variable_column_name or not value.value_column_name:
            raise UnsupportedOperationError("unpivot needs variable and value column names.")
        ids = [self.expression(item, depth + 1, scope) for item in value.ids]
        values = "None"
        if value.HasField("values"):
            _only(value.values, {"values"})
            if not value.values.values:
                raise UnsupportedOperationError("unpivot needs at least one value column.")
            columns = [self.expression(item, depth + 1, scope) for item in value.values.values]
            values = f"[{', '.join(columns)}]"
        return (
            f"{source}.unpivot([{', '.join(ids)}], {values}, "
            f"{value.variable_column_name!r}, {value.value_column_name!r})"
        )

    def null_operation(self, source: str, kind: str, value: Message, depth: int) -> str:
        cols = list(value.cols)  # type: ignore[attr-defined]
        if len(set(cols)) != len(cols):
            raise UnsupportedOperationError(f"Duplicate {kind} columns.")
        subset = repr(cols) if cols else "None"
        if kind == "drop_na":
            if value.HasField("min_non_nulls"):
                minimum = value.min_non_nulls  # type: ignore[attr-defined]
                if minimum < 0:
                    raise UnsupportedOperationError("Unsupported drop_na negative min_non_nulls.")
                return f"{source}.na.drop(thresh={minimum}, subset={subset})"
            return f"{source}.na.drop(how='any', subset={subset})"
        if kind == "fill_na":
            values = [
                self.literal_value(item, depth + 1)
                for item in value.values  # type: ignore[attr-defined]
            ]
            if not values or any(item is None for item in values):
                raise UnsupportedOperationError("Unsupported fill_na values.")
            if len(values) == 1:
                number = values[0]
                if type(number) is int and int(float(number)) != number:
                    # Classic PySpark converts scalar integers to double. Resolve numeric
                    # targets remotely and use its map overload to retain every digit.
                    numeric = (
                        "_type in ('tinyint', 'smallint', 'int', 'bigint', 'float', 'double') "
                        "or _type.startswith('decimal(')"
                    )
                    if cols:
                        targets = (
                            f"for _name in {cols!r} "
                            f"for _, _type in {source}.select(_name).dtypes"
                        )
                        key = "_name"
                    else:
                        targets = f"for _name, _type in {source}.dtypes"
                        key = "'`' + _name.replace('`', '``') + '`'"
                    return (
                        f"{source}.na.fill({{{key}: {number!r} {targets} if {numeric}}})"
                    )
                return f"{source}.na.fill({values[0]!r}, subset={subset})"
            if len(cols) != len(values):
                raise UnsupportedOperationError("Unsupported fill_na column/value counts.")
            return f"{source}.na.fill({dict(zip(cols, values))!r})"
        replacements = {}
        family = set()
        for item in value.replacements:  # type: ignore[attr-defined]
            self._visit(depth + 1)
            _only(item, {"old_value", "new_value"})
            old = self.literal_value(item.old_value, depth + 1)
            new = self.literal_value(item.new_value, depth + 1)
            if old is None or old in replacements:
                raise UnsupportedOperationError("Unsupported replace: null/duplicate old value.")
            for literal in (old, new):
                if literal is not None:
                    family.add(
                        "number" if type(literal) in (float, int) else type(literal).__name__
                    )
            replacements[old] = new
        if len(family) > 1:
            raise UnsupportedOperationError("Unsupported replace: mixed value types.")
        return f"{source}.na.replace({replacements!r}, subset={subset})"

    def alias_name(self, alias: expressions.Expression.Alias) -> str:
        _only(alias, {"expr", "name"})
        if len(alias.name) != 1 or not alias.name[0]:
            raise UnsupportedOperationError("Only a single non-empty column alias is supported.")
        return alias.name[0]

    def bound(self, plan_id: int, scope: _Scope) -> str:
        matches = scope.bindings.get(plan_id, [])
        if len(matches) != 1:
            raise UnsupportedOperationError(
                f"Ambiguous or unresolvable bound column plan_id {plan_id}; use distinct "
                "DataFrame aliases and columns from the immediate inputs."
            )
        return matches[0]

    def attribute(self, value: expressions.Expression.UnresolvedAttribute, scope: _Scope) -> str:
        _only(value, {"unparsed_identifier", "plan_id", "is_metadata_column"})
        name = value.unparsed_identifier
        if value.is_metadata_column or not name:
            raise UnsupportedOperationError(
                "Unsupported unresolved_attribute: metadata/empty name."
            )
        if value.HasField("plan_id"):
            source = self.bound(value.plan_id, scope)
            return f"{source}[{name!r}]"
        if scope.join_condition:
            self.check_join_name(name, scope)
        return f"_f.col({name!r})"

    def check_join_name(self, name: str, scope: _Scope) -> None:
        try:
            statements = sqlglot.parse(name, read="spark")
            parsed = statements[0] if len(statements) == 1 else None
        except SqlglotError:
            parsed = None
        if isinstance(parsed, exp.Column) and parsed.table:
            matches = scope.aliases.get(parsed.table.casefold(), [])
            if len(parsed.parts) == 2 and len(matches) == 1:
                return
        elif isinstance(parsed, exp.Column) and parsed.name in scope.using:
            return
        raise UnsupportedOperationError(
            f"Ambiguous or unresolvable join column {name!r}; use bound columns or unique aliases."
        )

    def expression(
        self,
        node: expressions.Expression,
        depth: int,
        scope: _Scope,
        *,
        star: bool = False,
    ) -> str:
        self._visit(depth)
        kind = node.WhichOneof("expr_type")
        if kind is None:
            raise UnsupportedOperationError("Unsupported DataFrame expression: missing expression.")
        _only(node, {"common", kind})
        if kind == "unresolved_attribute":
            return self.attribute(node.unresolved_attribute, scope)
        if kind == "literal":
            return self.literal(node.literal, depth)
        if kind == "alias":
            alias = node.alias
            if len(alias.name) <= 1:
                names = [self.alias_name(alias)]
            else:
                _only(alias, {"expr", "name"})
                child_kind = alias.expr.WhichOneof("expr_type")
                function_name = ""
                if child_kind in {"unresolved_function", "call_function"}:
                    function_name = getattr(alias.expr, child_kind).function_name.lower()
                # Array/map output width is analyzer-owned; reject impossible counts
                # without requesting the input schema or broadening function support.
                if (
                    len(alias.name) not in _GENERATOR_ALIASES.get(function_name, set())
                    or not all(alias.name)
                ):
                    raise UnsupportedOperationError(
                        "Multiple non-empty aliases require an explode/posexplode generator."
                    )
                names = list(alias.name)
            child = self.expression(alias.expr, depth + 1, scope)
            return f"({child}).alias({', '.join(repr(name) for name in names)})"
        if kind == "expression_string":
            _only(node.expression_string, {"expression"})
            text = node.expression_string.expression
            self.sql_expression(text, depth + 1, scope)
            return f"_f.expr({text!r})"
        if kind == "cast":
            value = node.cast
            _only(value, {"expr", "type", "type_str", "eval_mode"})
            if value.eval_mode != expressions.Expression.Cast.EVAL_MODE_UNSPECIFIED:
                raise UnsupportedOperationError("Unsupported cast eval_mode override.")
            if value.HasField("type"):
                datatype = self.datatype(value.type, depth + 1)
            elif value.HasField("type_str"):
                datatype = value.type_str
                self.type_string(datatype, depth + 1)
            else:
                raise UnsupportedOperationError("Unsupported cast: missing type.")
            return f"({self.expression(value.expr, depth + 1, scope)}).cast({datatype!r})"
        if kind == "unresolved_star" and star:
            value = node.unresolved_star
            _only(value, {"unparsed_target", "plan_id"})
            if value.HasField("plan_id"):
                if value.unparsed_target:
                    raise UnsupportedOperationError("Unsupported bound qualified unresolved_star.")
                return f"{self.bound(value.plan_id, scope)}['*']"
            if value.unparsed_target:
                if not value.unparsed_target.endswith(".*"):
                    raise UnsupportedOperationError("Unsupported unresolved_star target.")
                if scope.join_condition:
                    self.check_join_name(value.unparsed_target, scope)
                return f"_f.col({value.unparsed_target!r})"
            return "'*'"
        if kind == "window":
            return self.window(node.window, depth, scope)
        if kind == "unresolved_extract_value":
            value = node.unresolved_extract_value
            _only(value, {"child", "extraction"})
            child = self.expression(value.child, depth + 1, scope)
            extraction = self.expression(value.extraction, depth + 1, scope)
            return f"({child})[{extraction}]"
        if kind == "unresolved_function":
            return self.function(node.unresolved_function, depth, scope)
        if kind == "call_function":
            _only(node.call_function, {"function_name", "arguments"})
            function = expressions.Expression.UnresolvedFunction(
                function_name=node.call_function.function_name,
                arguments=node.call_function.arguments,
            )
            return self.function(function, depth, scope)
        if kind == "common_inline_user_defined_function":
            value = node.common_inline_user_defined_function
            udf_name = self.python_function(value)
            args = []
            keywords: list[tuple[str, str]] = []
            for item in value.arguments:
                if item.WhichOneof("expr_type") == "named_argument_expression":
                    named = item.named_argument_expression
                    _only(item, {"common", "named_argument_expression"})
                    _only(named, {"key", "value"})
                    if not named.key or named.key in [key for key, _ in keywords]:
                        raise UnsupportedOperationError("Invalid or duplicate Python UDF keyword.")
                    keywords.append((named.key, self.expression(named.value, depth + 1, scope)))
                else:
                    if keywords:
                        raise UnsupportedOperationError("Positional UDF arguments follow keywords.")
                    args.append(self.expression(item, depth + 1, scope))
            if keywords:
                args.append("**{" + ", ".join(f"{k!r}: {v}" for k, v in keywords) + "}")
            return f"{udf_name}({', '.join(args)})"
        raise UnsupportedOperationError(f"Unsupported DataFrame expression: {kind}.")

    def function(
        self,
        function: expressions.Expression.UnresolvedFunction,
        depth: int,
        scope: _Scope,
    ) -> str:
        _only(
            function,
            {
                "function_name",
                "arguments",
                "is_distinct",
                "is_user_defined_function",
                "is_internal",
            },
        )
        name = function.function_name.lower()
        args = function.arguments
        if (
            not function.is_internal and self.allow_python_udfs
            and name in self.registered_python_udfs
        ):
            if function.is_distinct:
                raise UnsupportedOperationError(
                    "Distinct registered Python UDFs are unsupported."
                )
            values = [self.expression(item, depth + 1, scope) for item in args]
            return f"_f.call_udf({function.function_name!r}, {', '.join(values)})"
        if function.is_user_defined_function or function.is_internal:
            raise UnsupportedOperationError(f"Unsupported user-defined/internal function: {name}.")
        if function.is_distinct:
            if name == "count" and args:
                values = [self.expression(item, depth + 1, scope) for item in args]
                return f"_f.count_distinct({', '.join(values)})"
            if name == "sum" and len(args) == 1:
                return f"_f.sum_distinct({self.expression(args[0], depth + 1, scope)})"
            if name not in {"min", "max"}:
                raise UnsupportedOperationError(f"Unsupported distinct function: {name}.")
        if (
            name == "count"
            and len(args) == 1
            and args[0].WhichOneof("expr_type") == "unresolved_star"
        ):
            _only(args[0], {"common", "unresolved_star"})
            _only(args[0].unresolved_star, set())
            self._visit(depth + 1)
            return "_f.count('*')"
        if name in _BINARY and len(args) == 2:
            left = self.expression(args[0], depth + 1, scope)
            right = self.expression(args[1], depth + 1, scope)
            return f"({left} {_BINARY[name]} {right})"
        if name in {"isnull", "isnotnull", "not", "negative", "positive", "~"} and len(args) == 1:
            child = self.expression(args[0], depth + 1, scope)
            if name in {"positive", "~"}:
                method = "positive" if name == "positive" else "bitwise_not"
                return f"_f.{method}({child})"
            if name in {"not", "negative"}:
                operator = {"not": "~", "negative": "-"}[name]
                return f"({operator}{child})"
            method = "isNull" if name == "isnull" else "isNotNull"
            return f"({child}).{method}()"
        if name in {"<=>", "in", "&", "|", "^"}:
            if len(args) < 2 or (name != "in" and len(args) != 2):
                raise UnsupportedOperationError(f"Unsupported function argument count: {name}.")
            values = [self.expression(item, depth + 1, scope) for item in args]
            method = {
                "<=>": "eqNullSafe",
                "in": "isin",
                "&": "bitwiseAND",
                "|": "bitwiseOR",
                "^": "bitwiseXOR",
            }[name]
            return f"({values[0]}).{method}({', '.join(values[1:])})"
        if name == "when" and len(args) >= 2:
            values = [self.expression(item, depth + 1, scope) for item in args]
            code = f"_f.when({values[0]}, {values[1]})"
            for index in range(2, len(values) - 1, 2):
                code += f".when({values[index]}, {values[index + 1]})"
            if len(values) % 2:
                code += f".otherwise({values[-1]})"
            return code
        arity = _FUNCTIONS.get(name)
        if (
            arity is None
            or not arity[0] <= len(args) <= arity[1]
            or (name in {"map", "named_struct"} and len(args) % 2)
        ):
            raise UnsupportedOperationError(
                f"Unsupported DataFrame function or argument count: {name}."
            )
        if name == "approx_count_distinct" and len(args) == 2:
            rsd = args[1]
            if (
                rsd.WhichOneof("expr_type") != "literal"
                or rsd.literal.WhichOneof("literal_type") != "double"
                or not math.isfinite(rsd.literal.double)
            ):
                raise UnsupportedOperationError(
                    "approx_count_distinct rsd must be a finite double literal."
                )
            self.expression(rsd, depth + 1, scope)
            child = self.expression(args[0], depth + 1, scope)
            return f"_f.approx_count_distinct({child}, {rsd.literal.double!r})"
        values = [self.expression(item, depth + 1, scope) for item in args]
        if name in _AGGREGATES:
            return f"_f.{name}({', '.join(values)})"
        suffix = f", {', '.join(values)}" if values else ""
        return f"_f.call_function({name!r}{suffix})"

    def sort_order(
        self,
        order: expressions.Expression.SortOrder,
        depth: int,
        scope: _Scope,
    ) -> str:
        self._visit(depth)
        _only(order, {"child", "direction", "null_ordering"})
        method = {
            (1, 1): "asc_nulls_first",
            (1, 2): "asc_nulls_last",
            (2, 1): "desc_nulls_first",
            (2, 2): "desc_nulls_last",
        }.get((order.direction, order.null_ordering))
        if method is None:
            raise UnsupportedOperationError("An explicit sort direction/null order is required.")
        return f"({self.expression(order.child, depth + 1, scope)}).{method}()"

    def window(
        self,
        value: expressions.Expression.Window,
        depth: int,
        scope: _Scope,
    ) -> str:
        _only(value, {"window_function", "partition_spec", "order_spec", "frame_spec"})
        if not self.window_import:
            self.statements.append("from pyspark.sql import Window as _w")
            self.window_import = True
        partitions = ", ".join(
            self.expression(item, depth + 1, scope) for item in value.partition_spec
        )
        orders = ", ".join(self.sort_order(item, depth + 1, scope) for item in value.order_spec)
        code = f"_w.partitionBy({partitions}).orderBy({orders})"
        if value.HasField("frame_spec"):
            frame = value.frame_spec
            _only(frame, {"frame_type", "lower", "upper"})
            method = {1: "rowsBetween", 2: "rangeBetween"}.get(frame.frame_type)
            if method is None:
                raise UnsupportedOperationError("Unsupported window frame_type.")
            lower = self.frame_boundary(frame.lower, True, depth + 1)
            upper = self.frame_boundary(frame.upper, False, depth + 1)
            code += f".{method}({lower}, {upper})"
        child = self.expression(value.window_function, depth + 1, scope)
        return f"({child}).over({code})"

    def frame_boundary(
        self,
        value: expressions.Expression.Window.WindowFrame.FrameBoundary,
        lower: bool,
        depth: int,
    ) -> str:
        self._visit(depth)
        _only(value, {"current_row", "unbounded", "value"})
        kind = value.WhichOneof("boundary")
        if kind == "current_row" and value.current_row:
            return "_w.currentRow"
        if kind == "unbounded" and value.unbounded:
            return "_w.unboundedPreceding" if lower else "_w.unboundedFollowing"
        if kind == "value":
            _only(value.value, {"literal"})
            literal = self.literal_value(value.value.literal, depth + 1)
            if type(literal) is int and -(2**63) < literal < 2**63 - 1:
                return repr(literal)
        raise UnsupportedOperationError("Unsupported window frame boundary; use integer offsets.")

    def literal_value(
        self,
        value: expressions.Expression.Literal,
        depth: int,
    ) -> str | bool | int | float | None:
        self._visit(depth)
        kind = value.WhichOneof("literal_type")
        if kind in _NUMERIC_TYPES or kind in {"string", "boolean"}:
            result = getattr(value, kind)
            if isinstance(result, float) and not math.isfinite(result):
                raise UnsupportedOperationError("Non-finite numeric literals are not supported.")
            if kind in {"byte", "short"}:
                bits = 8 if kind == "byte" else 16
                if not -(2 ** (bits - 1)) <= result < 2 ** (bits - 1):
                    raise UnsupportedOperationError("Numeric literal is outside its type range.")
            return result
        if kind == "null":
            self.datatype(value.null, depth + 1)
            return None
        raise UnsupportedOperationError(f"Unsupported scalar literal: {kind}.")

    def literal(self, value: expressions.Expression.Literal, depth: int) -> str:
        kind = value.WhichOneof("literal_type")
        if kind in {"float", "double"} and not math.isfinite(getattr(value, kind)):
            self._visit(depth)
            number = getattr(value, kind)
            text = "nan" if math.isnan(number) else "inf" if number > 0 else "-inf"
            return f"_f.lit(float({text!r})).cast({_NUMERIC_TYPES[kind]!r})"
        if kind in _NUMERIC_TYPES:
            return f"_f.lit({self.literal_value(value, depth)!r}).cast({_NUMERIC_TYPES[kind]!r})"
        if kind in {"string", "boolean"}:
            return f"_f.lit({self.literal_value(value, depth)!r})"
        if kind == "null":
            datatype = self.datatype(value.null, depth + 1)
            return "_f.lit(None)" if datatype == "void" else f"_f.lit(None).cast({datatype!r})"
        if kind == "binary":
            return f"_f.lit({value.binary!r})"
        if kind == "date":
            try:
                date = datetime.date(1970, 1, 1) + datetime.timedelta(days=value.date)
            except OverflowError:
                raise UnsupportedOperationError("Unsupported date literal range.") from None
            return f"_f.lit({date.isoformat()!r}).cast('date')"
        if kind == "timestamp":
            return f"_f.timestamp_micros(_f.lit({value.timestamp}))"
        if kind == "timestamp_ntz":
            try:
                timestamp = datetime.datetime(1970, 1, 1) + datetime.timedelta(
                    microseconds=value.timestamp_ntz
                )
            except OverflowError:
                raise UnsupportedOperationError(
                    "Unsupported timestamp_ntz literal range."
                ) from None
            return f"_f.lit({timestamp.isoformat(' ')!r}).cast('timestamp_ntz')"
        if kind == "decimal":
            decimal = value.decimal
            _only(decimal, {"value", "precision", "scale"})
            try:
                number = Decimal(decimal.value)
            except InvalidOperation:
                raise UnsupportedOperationError("Unsupported decimal literal.") from None
            if not number.is_finite() or not 0 <= decimal.scale <= decimal.precision <= 38:
                raise UnsupportedOperationError("Unsupported decimal literal precision/scale.")
            if decimal.precision == 0:
                raise UnsupportedOperationError("Unsupported decimal literal precision.")
            # The pinned client declares every Decimal as decimal(10,0), whatever its digits.
            # Treat that as a minimum and widen it to fit the value, as a Connect server does;
            # casting to the declared type would round 1.23 to 1.
            _, digits, exponent = number.as_tuple()
            assert isinstance(exponent, int)  # Only NaN and infinity have other exponents.
            scale = max(decimal.scale, -exponent)
            precision = max(decimal.precision, max(len(digits) + exponent, 0) + scale)
            if precision > 38:
                raise UnsupportedOperationError(
                    "Decimal literals support at most 38 digits; round the value first, "
                    "for example with Decimal.quantize()."
                )
            return f"_f.lit({decimal.value!r}).cast('decimal({precision},{scale})')"
        if kind == "day_time_interval":
            self._visit(depth)
            # make_dt_interval keeps microsecond precision and Spark's interval day to second.
            # Days and seconds share the interval's sign: floor division would put the most
            # negative values one day below the range Spark multiplies days within.
            micros = value.day_time_interval
            days, rest = divmod(abs(micros), 86_400_000_000)
            sign = -1 if micros < 0 else 1
            seconds = f"{'-' if sign < 0 else ''}{rest // 1_000_000}.{rest % 1_000_000:06d}"
            return (
                f"_f.make_dt_interval(_f.lit({sign * days}), _f.lit(0), _f.lit(0), "
                f"_f.lit({seconds!r}).cast('decimal(18,6)'))"
            )
        raise UnsupportedOperationError(f"Unsupported DataFrame literal: {kind}.")

    def datatype(self, value: types.DataType, depth: int) -> str:
        self._visit(depth)
        kind = value.WhichOneof("kind")
        if kind in _PRIMITIVE_TYPES:
            _only(getattr(value, kind), {"collation"} if kind == "string" else set())
            if kind == "string" and value.string.collation not in {"", "UTF8_BINARY"}:
                raise UnsupportedOperationError("Unsupported string datatype collation.")
            return _PRIMITIVE_TYPES[kind]
        if kind == "decimal":
            _only(value.decimal, {"precision", "scale"})
            precision = value.decimal.precision if value.decimal.HasField("precision") else 10
            scale = value.decimal.scale
            if not 0 <= scale <= precision <= 38 or precision == 0:
                raise UnsupportedOperationError("Unsupported decimal datatype.")
            return f"decimal({precision},{scale})"
        if kind == "array":
            _only(value.array, {"element_type", "contains_null"})
            if not value.array.contains_null:
                raise UnsupportedOperationError("Unsupported non-nullable array cast datatype.")
            return f"array<{self.datatype(value.array.element_type, depth + 1)}>"
        if kind == "map":
            _only(value.map, {"key_type", "value_type", "value_contains_null"})
            if not value.map.value_contains_null:
                raise UnsupportedOperationError("Unsupported non-nullable map cast datatype.")
            key = self.datatype(value.map.key_type, depth + 1)
            item = self.datatype(value.map.value_type, depth + 1)
            return f"map<{key},{item}>"
        # Struct nullability and field metadata cannot be represented by a cast DDL.
        raise UnsupportedOperationError(f"Unsupported cast/null datatype: {kind}.")

    def type_string(self, text: str, depth: int) -> None:
        try:
            parsed = sqlglot.Dialect.get_or_raise("spark").parse_into(exp.DataType, text)
        except (SqlglotError, RecursionError):
            raise UnsupportedOperationError(f"Unsupported cast datatype: {text!r}.") from None
        if len(parsed) != 1 or not isinstance(parsed[0], exp.DataType):
            raise UnsupportedOperationError("Unsupported cast datatype.")
        self.sql_tree(parsed[0], depth, _Scope(), datatype=True)

    def sql_expression(self, text: str, depth: int, scope: _Scope) -> None:
        try:
            parsed = sqlglot.parse(text, read="spark")
        except (SqlglotError, RecursionError):
            raise UnsupportedOperationError("Unsupported SQL expression syntax.") from None
        if len(parsed) != 1 or parsed[0] is None:
            raise UnsupportedOperationError("Supply exactly one SQL expression, not statements.")
        self.sql_tree(parsed[0], depth, scope)

    def sql_tree(
        self,
        root: exp.Expression,
        depth: int,
        scope: _Scope,
        *,
        datatype: bool = False,
    ) -> None:
        stack = [(root, depth)]
        while stack:
            node, current = stack.pop()
            self._visit(current)
            if isinstance(node, exp.DataType):
                if node.this.value not in _SQL_TYPES:
                    raise UnsupportedOperationError(f"Unsupported SQL datatype: {node.this.value}.")
            elif isinstance(node, exp.Func):
                self.sql_function(node)
            elif type(node).__name__ not in _SQL_NODES:
                raise UnsupportedOperationError(
                    f"Unsupported SQL expression node: {type(node).__name__}."
                )
            if datatype and not isinstance(node, (exp.DataType, exp.DataTypeParam, exp.Literal)):
                raise UnsupportedOperationError("Unsupported cast datatype options.")
            if isinstance(node, exp.Column) and scope.join_condition:
                self.check_join_name(node.sql(dialect="spark"), scope)
            stack.extend((child, current + 1) for child in node.iter_expressions())

    def sql_function(self, node: exp.Expression) -> None:
        # sqlglot models AND/OR/RLIKE as Func subclasses; they are allowlisted operators,
        # and their operands are still validated as separate nodes.
        if isinstance(node, exp.Func) and type(node).__name__ not in _SQL_NODES:
            name = node.name if isinstance(node, exp.Anonymous) else node.sql_name()
            if name.lower() not in _SQL_FUNCTIONS and not (
                self.allow_python_udfs and name.lower() in self.registered_python_udfs
            ):
                raise UnsupportedOperationError(f"Unsupported SQL expression function: {name}.")
        if isinstance(node, exp.Dot) and isinstance(node.expression, exp.Func):
            raise UnsupportedOperationError("Unsupported qualified SQL function.")
