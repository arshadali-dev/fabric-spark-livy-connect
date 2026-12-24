"""Authenticated, application-owned Spark Connect bridge for bounded previews."""

import hashlib
import json
import re
import secrets
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import Any, Protocol
from uuid import UUID, uuid4

import grpc
import pyarrow as pa
from google.protobuf import any_pb2
from google.protobuf.message import DecodeError
from google.rpc import code_pb2, error_details_pb2, status_pb2
from grpc_status import rpc_status
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from pyspark.sql.connect.proto.commands_pb2 import Command
from pyspark.sql.connect.proto.common_pb2 import StorageLevel
from pyspark.sql.connect.proto.relations_pb2 import Relation
from pyspark.sql.connect.types import pyspark_types_to_proto_types
from pyspark.sql.types import DataType

from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.catalog import CatalogPlan, compile_catalog, compile_namespace_sql
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import (
    DataFramePreview,
    compile_dataframe,
    compile_python_udf_registration,
    contains_streaming_read,
    validate_datatype,
)
from fabric.spark.livy.connect.errors import (
    FabricAuthenticationError,
    FabricPythonError,
    FabricReattachError,
    FabricRemoteError,
    FabricResultError,
    FabricSparkError,
    FabricStreamingQueryError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
    UnsupportedOperationError,
)
from fabric.spark.livy.connect.lifecycle import compile_lifecycle_sql, compile_view_command
from fabric.spark.livy.connect.materialized_views import compile_materialized_view_sql
from fabric.spark.livy.connect.ml import MlHelper, compile_ml_helper, ml_helper_result
from fabric.spark.livy.connect.passthrough import compile_passthrough_sql
from fabric.spark.livy.connect.pipelines import (
    CompiledPipelineRun,
    PipelineControl,
    PipelineGraphs,
    event_message,
    has_analysis_context,
    pipeline_only_statement,
    validate_pipeline_query,
)
from fabric.spark.livy.connect.query import (
    is_sql_write_candidate,
    query_from_relation,
    validate_read_query,
)
from fabric.spark.livy.connect.remote_state import (
    RemoteObject,
    RemoteState,
    storage_tuple,
    validate_protocol,
)
from fabric.spark.livy.connect.results import DataFrameResult, parse_schema
from fabric.spark.livy.connect.runtime_config import (
    MUTABLE_SQL_CONFIG_KEYS,
    validate_config_updates,
)
from fabric.spark.livy.connect.session_reattach import ReattachSnapshot
from fabric.spark.livy.connect.streaming import (
    AWAIT_SLICE_MS,
    MAX_STREAM_RUNS,
    STREAMING_EXCEPTION_CLASS,
    CompiledStreamStart,
    StreamCommand,
    compile_manager_command,
    compile_query_command,
    compile_stream_start,
)
from fabric.spark.livy.connect.streaming_tables import (
    compile_streaming_table_sql,
    is_streaming_table_sql,
    is_streaming_table_statement,
)
from fabric.spark.livy.connect.writes import CompiledWrite, compile_write, validate_sql_write

_RESULT_CONFIG_KEYS = {
    "spark.sql.execution.arrow.pyspark.selfDestruct.enabled",
    "spark.sql.execution.pyspark.binaryAsBytes",
    "spark.sql.session.timeZone",
    "spark.sql.execution.pandas.structHandlingMode",
    "spark.sql.repl.eagerEval.enabled",
    "spark.sql.repl.eagerEval.maxNumRows",
    "spark.sql.repl.eagerEval.truncate",
    "spark.sql.timestampType",
    "spark.sql.session.localRelationCacheThreshold",
    "spark.sql.session.localRelationChunkSizeRows",
    "spark.sql.session.localRelationChunkSizeBytes",
    "spark.sql.session.localRelationBatchOfChunksSizeBytes",
    "spark.sql.execution.pandas.convertToArrowArraySafely",
    "spark.sql.execution.pandas.inferPandasDictAsMap",
    "spark.sql.pyspark.inferNestedDictAsStruct.enabled",
    "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled",
    "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled",
    "spark.sql.execution.arrow.useLargeVarTypes",
    "spark.python.sql.dataFrameDebugging.enabled",
    "spark.connect.session.planCompression.threshold",
    "spark.connect.session.planCompression.defaultAlgorithm",
}


class PreviewBackend(Protocol):
    def register_python_function(self, name: str, plan: DataFramePreview) -> None: ...

    def execute_ml_helper(self, plan: MlHelper) -> str: ...

    def remote_state(
        self, action: str, obj: RemoteObject, plan: DataFramePreview | None = None, *,
        level: tuple[bool, bool, bool, bool, int] | None = None,
        blocking: bool = False, local: bool = False, eager: bool = True,
    ) -> tuple[bool, bool, bool, bool, int] | None: ...

    def execute_write(self, command: CompiledWrite) -> None: ...

    def execute_sql_write(self, query: str) -> DataFrameResult: ...

    def parse_ddl(self, ddl: str) -> DataType: ...

    def show_sql(self, query: str, n: int, truncate: int, vertical: bool) -> str: ...

    def show_dataframe(
        self, plan: DataFramePreview, n: int, truncate: int, vertical: bool,
    ) -> str: ...

    def collect_dataframe(self, plan: DataFramePreview) -> DataFrameResult: ...

    def collect_catalog(self, plan: CatalogPlan) -> DataFrameResult: ...

    def analyze_dataframe(
        self, plan: DataFramePreview, kind: str, mode: str = "simple", *,
        level: int | None = None,
    ) -> str: ...

    def get_configs(
        self, items: tuple[tuple[str, str | None], ...], *, use_defaults: bool = False,
    ) -> tuple[str | None, ...]: ...

    def update_configs(self, items: tuple[tuple[str, str | None], ...]) -> None: ...

    def modifiable_configs(self, keys: tuple[str, ...]) -> tuple[str, ...]: ...

    def start_stream(self, plan: CompiledStreamStart) -> tuple[str, str, str | None]: ...

    def stream_command(self, command: StreamCommand) -> dict[str, Any]: ...

    def start_pipeline(self, plan: CompiledPipelineRun) -> dict[str, Any]: ...

    def pipeline_command(self, command: PipelineControl) -> dict[str, Any]: ...

    def close(self) -> None: ...


_STREAMING_COMMANDS = frozenset({
    "write_stream_operation_start", "streaming_query_command",
    "streaming_query_manager_command", "streaming_query_listener_bus_command",
})
_STREAMING_ANALYSIS = frozenset({"schema", "explain", "tree_string", "is_streaming"})
# Client-side-only settings that the bridge already honors (it never returns server
# stack traces); pyspark.pipelines.cli sets one silently while creating its session.
_CLIENT_ONLY_CONFIG_KEYS = frozenset({"spark.sql.connect.serverStacktrace.enabled"})
_PIPELINE_ONLY_SQL = (
    "CREATE MATERIALIZED VIEW, CREATE STREAMING TABLE and CREATE FLOW define Spark "
    "Declarative Pipeline datasets and run only inside a pipeline (allow_pipelines=True "
    "with spark-pipelines or fabric.spark.livy.connect.pipeline_cli.run_pipeline). "
    "Fabric materialized lake views use CREATE MATERIALIZED LAKE VIEW."
)
_PASSTHROUGH_STREAMING_TABLES = (
    "SQL pass-through does not run streaming table statements; Fabric streaming tables "
    "need allow_fabric_streaming_tables=True, and pipeline datasets run inside a pipeline."
)
# Commands a pyspark.pipelines definition may send; OSS blocks the rest while defining.
_PIPELINE_DEFINITION_COMMANDS = frozenset({"pipeline_command", "sql_command", "register_function"})
_PIPELINE_DEFINITION_ONLY = (
    "Pipeline definitions are declarative: while pyspark.pipelines registers a graph, "
    "spark.sql() accepts only read queries and other commands are rejected."
)
# Adaptive event relay: wait up to the slice for new events, then linger briefly so
# bursts batch into one Livy statement; quiet runs long-poll on the driver.
_PIPELINE_SLICE_MS = 5000
_PIPELINE_LINGER_MS = (0, 100, 1000)
_PIPELINE_DIAGNOSTICS = 32


@dataclass
class _Operation:
    digest: bytes
    ready: threading.Event = field(default_factory=threading.Event)
    responses: tuple[pb.ExecutePlanResponse, ...] = ()
    error: tuple[grpc.StatusCode, str] | None = None
    status: grpc.Status | None = None
    released: bool = False
    released_until: str = ""
    # Responses removed from the front by release_until; streams keep absolute positions.
    trimmed: int = 0
    interrupted: bool = False


def _streaming_status(error: FabricStreamingQueryError) -> grpc.Status:
    """Carry a sanitized StreamingQueryException as Spark Connect ErrorInfo."""
    metadata = {"classes": json.dumps([STREAMING_EXCEPTION_CLASS])}
    if error.error_class is not None:
        metadata["errorClass"] = error.error_class
        metadata["messageParameters"] = "{}"
    detail = any_pb2.Any()
    detail.Pack(error_details_pb2.ErrorInfo(
        reason=STREAMING_EXCEPTION_CLASS, domain="org.apache.spark", metadata=metadata,
    ))
    return rpc_status.to_status(status_pb2.Status(
        code=code_pb2.INTERNAL, message=str(error), details=[detail],
    ))


_TOO_DEEP = (
    "The plan nests more deeply than the local bridge can decode (protobuf allows about "
    "100 levels, roughly 48 chained DataFrame transformations). Combine steps with "
    "withColumns/select, or materialize an intermediate result with localCheckpoint() "
    "or a table, and continue from it."
)
_UNDECODABLE = (
    "The Spark Connect request could not be decoded by the local bridge; nothing was run."
)


class _Undecodable:
    """Stands in for a request the bridge could not parse, so the RPC fails clearly."""

    def __init__(self, message: str) -> None:
        self.message = message


class _DecodeGuard(grpc.ServerInterceptor):
    """Replace gRPC's opaque 'Exception deserializing request!' with an actionable status."""

    def intercept_service(
        self, continuation: Callable[[Any], Any], handler_call_details: Any,
    ) -> Any:
        handler = continuation(handler_call_details)
        if handler is None or handler.request_streaming or handler.request_deserializer is None:
            return handler
        deserialize = handler.request_deserializer

        def guarded(data: bytes) -> Any:
            try:
                return deserialize(data)
            except DecodeError as error:
                depth = "MaxDepth" in str(error) or "recursion" in str(error).lower()
                return _Undecodable(_TOO_DEEP if depth else _UNDECODABLE)

        def wrap(behavior: Callable[[Any, Any], Any]) -> Callable[[Any, Any], Any]:
            def run(request: Any, context: grpc.ServicerContext) -> Any:
                if isinstance(request, _Undecodable):
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, request.message)
                return behavior(request, context)

            return run

        if handler.response_streaming:
            return grpc.unary_stream_rpc_method_handler(
                wrap(handler.unary_stream), request_deserializer=guarded,
                response_serializer=handler.response_serializer,
            )
        return grpc.unary_unary_rpc_method_handler(
            wrap(handler.unary_unary), request_deserializer=guarded,
            response_serializer=handler.response_serializer,
        )


_SPARK_EXCEPTION_CLASSES = {
    "AnalysisException": "org.apache.spark.sql.AnalysisException",
    "ParseException": "org.apache.spark.sql.catalyst.parser.ParseException",
    "QueryExecutionException": "org.apache.spark.sql.execution.QueryExecutionException",
    "ArithmeticException": "java.lang.ArithmeticException",
    "NumberFormatException": "java.lang.NumberFormatException",
    "IllegalArgumentException": "java.lang.IllegalArgumentException",
    "SparkRuntimeException": "org.apache.spark.SparkRuntimeException",
    "PythonException": "org.apache.spark.api.python.PythonException",
}
# SQLSTATEs of the analysis conditions the connector relays (Spark error-conditions.json).
_SQL_STATES = {
    "TABLE_OR_VIEW_NOT_FOUND": "42P01",
    "SCHEMA_NOT_FOUND": "42704",
    "UNRESOLVED_COLUMN.WITH_SUGGESTION": "42703",
    "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION": "42703",
    "AMBIGUOUS_REFERENCE": "42704",
    "UNRESOLVED_ROUTINE": "42883",
}


def _typed_status(error: FabricSparkError) -> grpc.Status | None:
    """Let the client raise AnalysisException etc. from allowlisted identifiers only.

    The message stays the connector's own text; no remote message, parameters, stack
    trace or errorId is sent, so the client never calls FetchErrorDetails.
    """
    if not isinstance(error, FabricRemoteError) or isinstance(error, FabricStreamingQueryError):
        return None
    qualified = _SPARK_EXCEPTION_CLASSES.get(error.spark_exception or "")
    if qualified is None:
        return None
    metadata = {"classes": json.dumps([qualified])}
    if error.condition is not None:
        metadata["errorClass"] = error.condition
        metadata["messageParameters"] = "{}"
        if error.condition in _SQL_STATES:
            metadata["sqlState"] = _SQL_STATES[error.condition]
    detail = any_pb2.Any()
    detail.Pack(error_details_pb2.ErrorInfo(
        reason=qualified, domain="org.apache.spark", metadata=metadata,
    ))
    code, message = _failure(error)
    return rpc_status.to_status(status_pb2.Status(
        code=code.value[0], message=message, details=[detail],
    ))


def _abort(context: grpc.ServicerContext, error: FabricSparkError) -> None:
    status = _typed_status(error)
    if status is not None:
        context.abort_with_status(status)
    context.abort(*_failure(error))


def _failure(error: FabricSparkError) -> tuple[grpc.StatusCode, str]:
    if isinstance(error, FabricPythonError):
        return grpc.StatusCode.FAILED_PRECONDITION, str(error)
    if isinstance(error, UnsupportedOperationError):
        return grpc.StatusCode.UNIMPLEMENTED, str(error)
    if isinstance(error, FabricAuthenticationError):
        return grpc.StatusCode.UNAUTHENTICATED, str(error)
    if isinstance(error, FabricTimeoutError):
        return grpc.StatusCode.DEADLINE_EXCEEDED, str(error)
    if isinstance(error, FabricResultError):
        return grpc.StatusCode.DATA_LOSS, str(error)
    if isinstance(error, FabricUnknownOutcomeError):
        return grpc.StatusCode.FAILED_PRECONDITION, str(error)
    return grpc.StatusCode.INTERNAL, str(error)


def _resolved(target: Any, name: tuple[str, ...]) -> None:
    """Report a pipeline definition's name as written (Fabric encodes it on the driver)."""
    target.table_name = name[-1]
    if len(name) == 3:
        target.catalog_name = name[0]
    if len(name) >= 2:
        target.namespace.append(name[-2])


class _Service(rpc.SparkConnectServiceServicer):
    def __init__(
        self, backend: PreviewBackend, config: FabricConfig, token: str,
        adapter_log: AdapterLog,
    ) -> None:
        self.backend = backend
        self.adapter_log = adapter_log
        self.config = config
        self.default_schema = config.default_schema
        self.token = token
        self.server_session_id = str(uuid4())
        self.session_id: str | None = None
        self.released = False
        self.operations: dict[str, _Operation] = {}
        self.lock = threading.RLock()
        self.execution_lock = threading.Lock()
        self.remote = RemoteState(config.max_remote_objects, config.max_remote_plan_bytes)
        self.registered_python_udfs: set[str] = set()
        self.streams: dict[tuple[str, str], str | None] = {}
        self.pipelines = PipelineGraphs()
        self.pipeline_diagnostics: list[dict[str, Any]] = []

    def install(self, snapshot: ReattachSnapshot) -> None:
        """Adopt verified reattach state; restored objects count against the cap."""
        with self.execution_lock:
            if snapshot.default_schema is not None:
                self.default_schema = snapshot.default_schema
            self.registered_python_udfs = set(snapshot.functions)
            self.streams = {(query, run): name for query, run, name in snapshot.streams}
            self.remote.created += snapshot.objects

    def quiesce(self, operation: Callable[[], None]) -> None:
        """Run a detach once no RPC executes; revert only if the session stays usable."""
        timeout = self.config.session_timeout + self.config.execution_timeout
        if not self.execution_lock.acquire(timeout=timeout):
            raise FabricTimeoutError("Timed out waiting for the running operation to detach.")
        try:
            with self.lock:
                if self.released:
                    raise FabricReattachError("closed")
                self.released = True
            try:
                operation()
            except BaseException as error:
                if not isinstance(error, FabricReattachError) or error.reason != "keeper_failed":
                    with self.lock:
                        self.released = False
                raise
            with self.lock:
                self.operations.clear()
        finally:
            self.execution_lock.release()

    def _check(
        self,
        context: grpc.ServicerContext,
        session_id: str,
        observed_id: str,
        *,
        allow_released: bool = False,
    ) -> None:
        supplied = dict(context.invocation_metadata()).get("authorization", "")
        if not isinstance(supplied, str) or not secrets.compare_digest(
            supplied, f"Bearer {self.token}"
        ):
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid local bridge credential.")
        with self.lock:
            if not session_id:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "A session ID is required.")
            if self.session_id is None:
                self.session_id = session_id
            if self.session_id != session_id:
                context.abort(
                    grpc.StatusCode.PERMISSION_DENIED,
                    "This bridge belongs to a different application session.",
                )
            if observed_id and observed_id != self.server_session_id:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, "Session identity has changed.")
            if self.released and not allow_released:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, "The session is closed.")

    def _response(self, operation_id: str) -> pb.ExecutePlanResponse:
        assert self.session_id is not None
        return pb.ExecutePlanResponse(
            session_id=self.session_id,
            server_side_session_id=self.server_session_id,
            operation_id=operation_id,
            response_id=str(uuid4()),
        )

    def _compile(
        self, relation: Relation, *, allow_streaming_reads: bool = False,
    ) -> DataFramePreview:
        return compile_dataframe(
            self.remote.resolve(relation), max_local_rows=self.config.max_local_rows,
            max_local_bytes=self.config.max_local_bytes,
            remote_relations=self.remote.variables,
            allow_python_udfs=self.config.allow_python_udfs,
            max_python_udf_bytes=self.config.max_python_udf_bytes,
            registered_python_udfs=frozenset(self.registered_python_udfs),
            allow_streaming_reads=allow_streaming_reads,
        )

    def _execute(
        self, request: pb.ExecutePlanRequest,
        interrupted: Callable[[], bool] = lambda: False,
        publish: Callable[[tuple[pb.ExecutePlanResponse, ...]], None] | None = None,
    ) -> tuple[pb.ExecutePlanResponse, ...]:
        published: list[pb.ExecutePlanResponse] = []
        emit = publish if publish is not None else published.extend
        response = self._response(request.operation_id)
        obj: RemoteObject | None
        kind = request.plan.WhichOneof("op_type")
        if kind == "command":
            known = pb.Plan()
            known.CopyFrom(request.plan)
            known.DiscardUnknownFields()
            if known.SerializeToString(deterministic=True) != request.plan.SerializeToString(
                deterministic=True,
            ):
                raise UnsupportedOperationError("Unknown fields in the command protocol version.")
        command_kind = (
            request.plan.command.WhichOneof("command_type") if kind == "command" else None
        )
        definition = self.config.allow_pipelines and has_analysis_context(request.user_context)
        if definition and kind == "command" and command_kind not in _PIPELINE_DEFINITION_COMMANDS:
            raise UnsupportedOperationError(_PIPELINE_DEFINITION_ONLY)
        if command_kind in {"checkpoint_command", "remove_cached_remote_relation_command"}:
            validate_protocol(request)
        if command_kind == "register_function":
            registration = compile_python_udf_registration(
                request.plan.command, allow_python_udfs=self.config.allow_python_udfs,
                max_python_udf_bytes=self.config.max_python_udf_bytes,
            )
            name = request.plan.command.register_function.function_name
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", name):
                raise UnsupportedOperationError(
                    "Registered Python functions require an unqualified identifier "
                    "of at most 128 ASCII characters."
                )
            if (
                name.lower() not in self.registered_python_udfs
                and len(self.registered_python_udfs) >= self.config.max_remote_objects
            ):
                raise UnsupportedOperationError("The owned Python function limit was reached.")
            self.backend.register_python_function(name, registration)
            self.registered_python_udfs.add(name.lower())
        elif command_kind == "ml_command":
            helper = compile_ml_helper(request.plan.command.ml_command)
            text = self.backend.execute_ml_helper(helper)
            if (
                not isinstance(text, str)
                or len(text.encode("utf-8")) > self.config.max_result_bytes
            ):
                raise FabricResultError("The ML helper result exceeds the configured byte limit.")
            response.ml_command_result.param.CopyFrom(ml_helper_result(helper, text))
        elif command_kind == "checkpoint_command":
            command = request.plan.command.checkpoint_command
            if not command.HasField("relation"):
                raise UnsupportedOperationError("Checkpoint requires an input relation.")
            level = (
                storage_tuple(command.storage_level) if command.HasField("storage_level") else None
            )
            if level is not None and not command.local:
                raise UnsupportedOperationError("Storage levels apply only to local checkpoints.")
            if not command.local:
                if self.config.checkpoint_storage_root is None:
                    raise UnsupportedOperationError(
                        "Durable checkpoint requires an explicit checkpoint_storage_root."
                    )
                if self.config.high_concurrency:
                    raise UnsupportedOperationError(
                        "Durable checkpoint is unsupported in HC: shared checkpoint "
                        "directory mutation is forbidden. Use localCheckpoint()."
                    )
            compiled = self._compile(command.relation)
            obj = self.remote.reserve(command.relation, checkpoint=True, local=command.local)
            self.backend.remote_state(
                "checkpoint", obj, compiled, local=command.local, eager=command.eager, level=level,
            )
            self.remote.confirm(obj)
            response.checkpoint_command_result.relation.relation_id = obj.handle
        elif command_kind == "remove_cached_remote_relation_command":
            relation = Relation()
            relation.cached_remote_relation.CopyFrom(
                request.plan.command.remove_cached_remote_relation_command.relation
            )
            obj = self.remote.find(relation)
            assert obj is not None
            self.remote.pending.add(obj.handle)
            self.backend.remote_state("remove", obj, blocking=True)
            self.remote.objects.pop(obj.handle)
            self.remote.pending.discard(obj.handle)
        elif command_kind == "sql_command" and definition:
            self._pipeline_sql(request.plan.command.sql_command, response)
        elif command_kind == "sql_command":
            command = request.plan.command.sql_command
            if not command.HasField("input") or any(
                field.name != "input" and bool(value) for field, value in command.ListFields()
            ):
                raise UnsupportedOperationError("Only non-parameterized SQL is supported.")
            if command.input.WhichOneof("rel_type") != "sql" or any(
                field.name != "query" for field, _ in command.input.sql.ListFields()
            ):
                raise UnsupportedOperationError("Only non-parameterized SQL is supported.")
            query = command.input.sql.query
            try:
                validate_read_query(query)
            except UnsupportedOperationError as read_error:
                namespace = compile_namespace_sql(query)
                if namespace is not None:
                    result = self.backend.collect_catalog(namespace)
                    if namespace.database is not None:
                        self.default_schema = namespace.database
                else:
                    plan: CatalogPlan | None = None
                    write_query: str | None = None
                    # Only local validation may fall back to pass-through; execution
                    # happens once below, so a failed write is never replayed. With
                    # the sql_passthrough opt-in, MLV statements the grammar rejects
                    # fall back too; otherwise every rejection here is final.
                    try:
                        if (
                            self.config.allow_pipelines and pipeline_only_statement(query)
                            and not is_streaming_table_sql(query)
                        ):
                            raise UnsupportedOperationError(_PIPELINE_ONLY_SQL)
                        lifecycle = compile_lifecycle_sql(query)
                        journal = "write"
                        if lifecycle is None:
                            lifecycle = compile_materialized_view_sql(query)
                            journal = "mlv"
                        if lifecycle is None and self.config.allow_fabric_streaming_tables:
                            lifecycle = compile_streaming_table_sql(query)
                            journal = "write"
                        if lifecycle is not None:
                            plan = CatalogPlan(
                                lifecycle.statements, lifecycle.result,
                                apply_default_schema=True, write=True, journal=journal,
                            )
                        else:
                            if not is_sql_write_candidate(query):
                                raise read_error
                            validate_sql_write(query)
                            write_query = query
                    except UnsupportedOperationError:
                        if not self.config.sql_passthrough or (
                            self.config.allow_fabric_streaming_tables
                            and is_streaming_table_sql(query)
                        ):
                            raise
                        plan = compile_passthrough_sql(query)
                        # Fabric streaming tables start Fabric-managed jobs: only the
                        # validated grammar behind allow_fabric_streaming_tables runs them.
                        if is_streaming_table_statement(query):
                            raise UnsupportedOperationError(_PASSTHROUGH_STREAMING_TABLES) from None
                    if write_query is not None:
                        result = self.backend.execute_sql_write(write_query)
                    else:
                        assert plan is not None
                        result = self.backend.collect_catalog(plan)
                if (
                    not 0 <= result.row_count <= self.config.max_result_rows
                    or len(result.arrow) > self.config.max_result_bytes
                ):
                    raise FabricResultError("The SQL command result exceeds the configured bounds.")
                relation = response.sql_command_result.relation.local_relation
                relation.data = result.arrow
                relation.schema = result.schema.json()
            else:
                response.sql_command_result.relation.CopyFrom(command.input)
        elif command_kind in _STREAMING_COMMANDS:
            self._streaming(request.plan.command, response, interrupted)
        elif command_kind == "pipeline_command":
            self._pipeline(request.plan.command, response, emit, interrupted, request.operation_id)
        elif kind == "command":
            command = type(request.plan.command)()
            command.CopyFrom(request.plan.command)
            if command_kind in {
                "write_operation", "write_operation_v2", "create_dataframe_view",
            }:
                source = getattr(command, command_kind).input
                source.CopyFrom(self.remote.resolve(source))
            write = compile_view_command(
                command, max_local_rows=self.config.max_local_rows,
                max_local_bytes=self.config.max_local_bytes,
                remote_relations=self.remote.variables,
                allow_python_udfs=self.config.allow_python_udfs,
                max_python_udf_bytes=self.config.max_python_udf_bytes,
                registered_python_udfs=frozenset(self.registered_python_udfs),
            )
            if write is None:
                write = compile_write(
                    command, max_local_rows=self.config.max_local_rows,
                    max_local_bytes=self.config.max_local_bytes,
                    remote_relations=self.remote.variables,
                    allow_python_udfs=self.config.allow_python_udfs,
                    max_python_udf_bytes=self.config.max_python_udf_bytes,
                    registered_python_udfs=frozenset(self.registered_python_udfs),
                )
            self.backend.execute_write(write)
        elif kind == "root" and request.plan.root.WhichOneof("rel_type") == "show_string":
            show = request.plan.root.show_string
            if show.num_rows < 0 or show.num_rows > self.config.max_display_rows:
                raise UnsupportedOperationError(
                    f"show() requires between 0 and {self.config.max_display_rows} rows."
                )
            if not 0 <= show.truncate <= self.config.max_display_bytes:
                raise UnsupportedOperationError("show() truncation exceeds the configured bounds.")
            if (
                show.input.WhichOneof("rel_type") == "sql"
                and self.remote.find(show.input) is None
            ):
                text = self.backend.show_sql(
                    query_from_relation(show.input), show.num_rows, show.truncate, show.vertical,
                )
            else:
                text = self.backend.show_dataframe(
                    self._compile(show.input), show.num_rows, show.truncate, show.vertical,
                )
            if len(text.encode("utf-8")) > self.config.max_display_bytes:
                raise FabricResultError("The formatted preview exceeds the configured byte limit.")
            schema = pa.schema([pa.field("show_string", pa.string(), nullable=False)])
            table = pa.Table.from_arrays([pa.array([text], type=pa.string())], schema=schema)
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, schema) as writer:
                writer.write_table(table)
            response.arrow_batch.data = sink.getvalue().to_pybytes()
            response.arrow_batch.row_count = 1
            response.arrow_batch.start_offset = 0
            field = response.schema.struct.fields.add(name="show_string", nullable=False)
            field.data_type.string.SetInParent()
        elif kind == "root":
            if request.plan.root.WhichOneof("rel_type") == "catalog":
                plan = compile_catalog(
                    request.plan.root, default_schema=self.default_schema,
                    max_rows=self.config.max_result_rows,
                )
                result = self.backend.collect_catalog(plan)
                if plan.database is not None:
                    self.default_schema = plan.database
            else:
                result = self.backend.collect_dataframe(self._compile(request.plan.root))
            if (
                not 0 <= result.row_count <= self.config.max_result_rows
                or len(result.arrow) > self.config.max_result_bytes
            ):
                raise FabricResultError("The typed result exceeds the configured bounds.")
            response.schema.CopyFrom(pyspark_types_to_proto_types(result.schema))
            # Spark 4.1 expects one record batch per Arrow response, not a multi-batch stream.
            with pa.ipc.open_stream(result.arrow) as reader:
                table = reader.read_all().combine_chunks()
            if table.num_rows != result.row_count:
                raise FabricResultError("The typed result row count does not match its Arrow data.")
            batches = table.to_batches()
            if len(batches) > 1:
                raise FabricResultError("The typed result cannot fit in one Arrow record batch.")
            batch = batches[0] if batches else pa.RecordBatch.from_arrays(
                [pa.array([], type=field.type) for field in table.schema], schema=table.schema,
            )
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, table.schema) as writer:
                writer.write_batch(batch)
            response.arrow_batch.data = sink.getvalue().to_pybytes()
            if len(response.arrow_batch.data) > self.config.max_result_bytes:
                raise FabricResultError("The typed result exceeds the configured bounds.")
            response.arrow_batch.row_count = result.row_count
            response.arrow_batch.start_offset = 0
        else:
            raise UnsupportedOperationError(
                "Only supported SQL and batch DataFrame operations are available; "
                "this command is not implemented."
            )
        complete = self._response(request.operation_id)
        complete.result_complete.SetInParent()
        return (*published, response, complete)

    def _pipeline(
        self, command: Command, response: pb.ExecutePlanResponse,
        publish: Callable[[tuple[pb.ExecutePlanResponse, ...]], None],
        interrupted: Callable[[], bool], operation_id: str,
    ) -> None:
        if self.config.high_concurrency:
            raise UnsupportedOperationError(
                "Spark Declarative Pipelines are unsupported in high-concurrency (HC) sessions: "
                "a pipeline run would outlive or affect other clients."
            )
        if not self.config.allow_pipelines:
            raise UnsupportedOperationError(
                "Spark Declarative Pipelines require allow_pipelines=True on a dedicated session."
            )
        pipeline = command.pipeline_command
        kind = pipeline.WhichOneof("command_type")
        result = response.pipeline_command_result
        if kind == "create_dataflow_graph":
            graph_id = self.pipelines.create(pipeline.create_dataflow_graph)
            result.create_dataflow_graph_result.dataflow_graph_id = graph_id
        elif kind == "define_sql_graph_elements":
            self.pipelines.define_sql(pipeline.define_sql_graph_elements)
            result.SetInParent()
        elif kind == "drop_dataflow_graph":
            self.pipelines.drop(pipeline.drop_dataflow_graph)
            result.SetInParent()
        elif kind == "define_output":
            name = self.pipelines.define_output(pipeline.define_output, validate_datatype)
            _resolved(result.define_output_result.resolved_identifier, name)
        elif kind == "define_flow":
            name = self.pipelines.define_flow(pipeline.define_flow, self._pipeline_relation)
            _resolved(result.define_flow_result.resolved_identifier, name)
        elif kind == "start_run":
            plan = self.pipelines.compile_start(
                pipeline.start_run, default_schema=self.default_schema,
                error_detail=self.config.pipeline_error_detail,
            )
            started = self.backend.start_pipeline(plan)
            diagnostics = {key: started[key] for key in ("run", "parsers", "truncate", "timings")}
            self.pipeline_diagnostics = [
                *self.pipeline_diagnostics[-(_PIPELINE_DIAGNOSTICS - 1):], diagnostics,
            ]
            self._pipeline_events(
                started["run"], publish, interrupted, operation_id, diagnostics,
            )
            result.SetInParent()
        else:
            raise UnsupportedOperationError(f"The pipeline command {kind} is not supported.")

    def _pipeline_sql(self, command: Any, response: pb.ExecutePlanResponse) -> None:
        """``spark.sql`` while pyspark.pipelines defines a graph: lazy, read-only."""
        if not command.HasField("input") or any(
            field.name != "input" and bool(value) for field, value in command.ListFields()
        ) or command.input.WhichOneof("rel_type") != "sql" or any(
            field.name != "query" for field, _ in command.input.sql.ListFields()
        ):
            raise UnsupportedOperationError("Only non-parameterized SQL is supported.")
        query = command.input.sql.query
        try:
            validate_read_query(query)
        except UnsupportedOperationError:
            try:
                validate_pipeline_query(query)
            except UnsupportedOperationError as error:
                raise UnsupportedOperationError(
                    f"{_PIPELINE_DEFINITION_ONLY} {error}"
                ) from None
        response.sql_command_result.relation.CopyFrom(command.input)

    def _pipeline_relation(self, relation: Relation) -> None:
        """Validate a flow's query with the connector's allowlists (pipeline mode)."""
        compile_dataframe(
            relation, max_local_rows=self.config.max_local_rows,
            max_local_bytes=self.config.max_local_bytes, remote_relations={},
            allow_python_udfs=self.config.allow_python_udfs,
            max_python_udf_bytes=self.config.max_python_udf_bytes,
            registered_python_udfs=frozenset(self.registered_python_udfs),
            allow_streaming_reads=True, pipeline=True,
        )

    def _pipeline_events(
        self, run: str, publish: Callable[[tuple[pb.ExecutePlanResponse, ...]], None],
        interrupted: Callable[[], bool], operation_id: str, diagnostics: dict[str, Any],
    ) -> None:
        """Relay events until the run terminates; an interrupt stops it on the driver."""
        slice_ms = max(1, min(_PIPELINE_SLICE_MS, int(self.config.execution_timeout * 500)))
        linger = _PIPELINE_LINGER_MS[1]
        cursor = polls = 0
        failure: dict[str, Any] | None = None
        flow_failure: dict[str, Any] | None = None
        while True:
            if interrupted():
                self._stop_pipeline(run, slice_ms)
            data = self.backend.pipeline_command(
                PipelineControl("poll", run, cursor, slice_ms, linger),
            )
            polls += 1
            cursor = data["next"]
            count = len(data["events"])
            # Drain fast when a full budget arrived, batch steady trickles, reset when idle.
            linger = (
                _PIPELINE_LINGER_MS[0] if count >= 64
                else min(_PIPELINE_LINGER_MS[2], linger * 2) if count
                else _PIPELINE_LINGER_MS[1]
            )
            batch = []
            for item in data["events"]:
                if item["kind"] == "RunProgress" and item["state"] in {"FAILED", "CANCELED"}:
                    # Surfaced once as the StartRun error, as Spark Connect does.
                    failure = item
                    continue
                if (
                    flow_failure is None and item["kind"] == "FlowProgress"
                    and item["state"] == "FAILED" and item["condition"]
                ):
                    flow_failure = item
                event = self._response(operation_id)
                details = event.pipeline_event_result.event
                details.timestamp.seconds = item["seconds"]
                details.timestamp.nanos = item["nanos"]
                details.message = event_message(item)
                batch.append(event)
            if data["done"] and data["dropped"]:
                event = self._response(operation_id)
                event.pipeline_event_result.event.message = (
                    f"{data['dropped']} pipeline progress events exceeded the event limit "
                    "and were not relayed."
                )
                batch.append(event)
            if batch:
                publish(tuple(batch))
            if data["done"]:
                diagnostics.update(polls=polls, truncations=data["truncations"])
                if data["state"] == "COMPLETED":
                    return
                if data["state"] == "CANCELED":
                    raise FabricRemoteError("The pipeline run was canceled.")
                # A resolution failure carries its condition on the first failed flow.
                conditions = (
                    (data["condition"], data["cause"]) if data["condition"] or flow_failure is None
                    else (flow_failure["condition"], flow_failure["cause"])
                )
                detail = event_message({
                    "message": "", "error": failure["error"] if failure is not None else None,
                    "condition": conditions[0], "cause": conditions[1],
                })
                full = data["detail"] or (failure["message"] if failure is not None else "")
                raise FabricRemoteError(
                    f"The pipeline run failed{detail}. Check the pipeline events above"
                    + (
                        f".\n{full}" if self.config.pipeline_error_detail == "full" and full
                        else "; see the Fabric Spark driver logs for full diagnostics, or set "
                        "pipeline_error_detail='full'."
                    )
                )
            if interrupted():
                self._stop_pipeline(run, slice_ms)

    def _stop_pipeline(self, run: str, slice_ms: int) -> None:
        try:
            stopped = self.backend.pipeline_command(
                PipelineControl("stop", run, 0, max(slice_ms, 30_000)),
            )["stopped"]
        except FabricSparkError:
            stopped = False
        raise FabricSparkError(
            "The pipeline run was interrupted and "
            + ("stopped on the Fabric driver." if stopped
               else "asked to stop, but the stop was not confirmed; it may still be running.")
        )

    def _streaming(
        self, command: Command, response: pb.ExecutePlanResponse,
        interrupted: Callable[[], bool],
    ) -> None:
        kind = command.WhichOneof("command_type")
        if self.config.high_concurrency:
            raise UnsupportedOperationError(
                "Structured Streaming is unsupported in high-concurrency (HC) sessions: "
                "a background query would outlive or affect other clients."
            )
        if not self.config.allow_streaming:
            raise UnsupportedOperationError(
                "Structured Streaming requires allow_streaming=True on a dedicated session."
            )
        if kind == "streaming_query_listener_bus_command":
            raise UnsupportedOperationError(
                "Streaming query listeners are not implemented; poll query status and progress."
            )
        if kind == "write_stream_operation_start":
            if len(self.streams) >= MAX_STREAM_RUNS:
                raise UnsupportedOperationError(
                    f"The owned limit of {MAX_STREAM_RUNS} streaming query runs per session "
                    "was reached; close this session and create a new one."
                )
            start = type(command)()
            start.CopyFrom(command)
            start.write_stream_operation_start.input.CopyFrom(
                self.remote.resolve(command.write_stream_operation_start.input),
            )
            plan = compile_stream_start(
                start, max_local_rows=self.config.max_local_rows,
                max_local_bytes=self.config.max_local_bytes,
                allow_python_udfs=self.config.allow_python_udfs,
                max_python_udf_bytes=self.config.max_python_udf_bytes,
                remote_relations=self.remote.variables,
                registered_python_udfs=frozenset(self.registered_python_udfs),
            )
            query_id, run_id, name = self.backend.start_stream(plan)
            self.streams[(query_id, run_id)] = name
            started = response.write_stream_operation_start_result
            started.query_id.id, started.query_id.run_id = query_id, run_id
            if name is not None:
                started.name = name
            return
        if kind == "streaming_query_command":
            value = compile_query_command(command.streaming_query_command)
            assert value.query is not None
            if value.query not in self.streams:
                raise UnsupportedOperationError("Unknown streaming query handle for this session.")
            result = response.streaming_query_command_result
            result.query_id.id, result.query_id.run_id = value.query
            if value.operation == "await_termination":
                result.await_termination.terminated = self._await(value, interrupted)
                return
            data = self.backend.stream_command(value)
            if value.operation == "status":
                result.status.status_message = data["message"]
                result.status.is_data_available = data["data"]
                result.status.is_trigger_active = data["trigger"]
                result.status.is_active = data["active"]
            elif value.operation in {"last_progress", "recent_progress"}:
                result.recent_progress.recent_progress_json.extend(data["progress"])
            elif value.operation == "explain":
                result.explain.result = data["text"]
            elif value.operation == "exception":
                result.exception.SetInParent()
                if data["failed"]:
                    error = FabricStreamingQueryError(data["error_class"], data["cause"])
                    result.exception.exception_message = f"StreamingQueryException: {error}"
                    if data["error_class"] is not None:
                        result.exception.error_class = data["error_class"]
            return
        value = compile_manager_command(command.streaming_query_manager_command)
        manager = response.streaming_query_manager_command_result
        manager.SetInParent()
        if value.operation == "await_any_termination":
            if not self.streams:
                raise UnsupportedOperationError(
                    "awaitAnyTermination requires a streaming query started in this session."
                )
            manager.await_any_termination.terminated = self._await(value, interrupted)
            return
        owned = {query_id for query_id, _ in self.streams}
        if not self.streams or (value.operation == "get_query" and value.query_id not in owned):
            data = {"queries": []}
        else:
            data = self.backend.stream_command(value)
        if value.operation == "reset_terminated":
            manager.reset_terminated = True
        elif value.operation == "active":
            manager.active.SetInParent()
            for query_id, run_id, name in data["queries"]:
                instance = manager.active.active_queries.add()
                instance.id.id, instance.id.run_id = query_id, run_id
                if name is not None:
                    instance.name = name
        elif data["queries"]:
            query_id, run_id, name = data["queries"][0]
            manager.query.id.id, manager.query.id.run_id = query_id, run_id
            if name is not None:
                manager.query.name = name

    def _await(self, command: StreamCommand, interrupted: Callable[[], bool]) -> bool:
        """Await in short remote slices under one monotonic budget; drain each slice."""
        slice_ms = max(1, min(AWAIT_SLICE_MS, int(self.config.execution_timeout * 500)))
        deadline = (
            None if command.timeout_ms is None
            else time.monotonic() + command.timeout_ms / 1000
        )
        while True:
            wait = slice_ms
            if deadline is not None:
                remaining = int((deadline - time.monotonic()) * 1000)
                if remaining <= 0:
                    return False
                wait = min(slice_ms, remaining)
            if self.backend.stream_command(replace(command, timeout_ms=wait))["terminated"]:
                return True
            if interrupted():
                raise FabricSparkError(
                    "The streaming wait was interrupted; the query was not stopped."
                )

    def _stream(
        self, operation: _Operation, context: grpc.ServicerContext, last_response_id: str = ""
    ) -> Iterator[pb.ExecutePlanResponse]:
        """Yield retained responses; published pipeline events stream before completion.

        Only pipeline runs publish before ``ready``. Every other operation still yields
        nothing until it completes, and a failed operation aborts after any events.
        Positions are absolute (trimmed + index), so a concurrent release_until that drops
        acknowledged responses never shifts what this stream yields next.
        """
        position: int | None = None
        while True:
            ready = operation.ready.wait(0.1)
            with self.lock:
                if operation.released:
                    context.abort(grpc.StatusCode.NOT_FOUND, "The retained result was released.")
                responses = operation.responses
                trimmed = operation.trimmed
                status, error = operation.status, operation.error
                released_until = operation.released_until
            if position is None:
                if not last_response_id or last_response_id == released_until:
                    position = trimmed
                else:
                    for offset, response in enumerate(responses):
                        if response.response_id == last_response_id:
                            position = trimmed + offset + 1
                            break
                    else:
                        if not ready:
                            if not context.is_active():
                                return
                            continue
                        context.abort(
                            grpc.StatusCode.NOT_FOUND, "The response position is not retained.",
                        )
                assert position is not None
            start = max(0, position - trimmed)
            if start < len(responses):
                yield from responses[start:]
                position = trimmed + len(responses)
            if ready:
                if status is not None:
                    context.abort_with_status(status)
                if error is not None:
                    context.abort(*error)
                return
            if not context.is_active():
                return

    def ExecutePlan(
        self, request: pb.ExecutePlanRequest, context: grpc.ServicerContext
    ) -> Iterator[pb.ExecutePlanResponse]:
        self._check(context, request.session_id, request.client_observed_server_side_session_id)
        finalizer = False
        if not request.operation_id:
            if (
                request.plan.WhichOneof("op_type") == "command"
                and request.plan.command.WhichOneof("command_type")
                == "remove_cached_remote_relation_command"
            ):
                finalizer = True
                # The pinned client's destructor bypasses execute_command metadata.
                # A stable ID makes its retry an acknowledgement replay, not a second drop.
                request.operation_id = str(UUID(bytes=hashlib.sha256(
                    request.plan.SerializeToString(deterministic=True)
                ).digest()[:16]))
            else:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "An operation ID is required.")
        digest = hashlib.sha256(request.plan.SerializeToString(deterministic=True)).digest()
        with self.lock:
            operation = self.operations.get(request.operation_id)
            owner = operation is None
            if operation is None:
                if len(self.operations) >= 4096:
                    context.abort(
                        grpc.StatusCode.RESOURCE_EXHAUSTED,
                        "MVP session operation limit reached; close it and create a new session.",
                    )
                retained = sum(
                    response.ByteSize()
                    for item in self.operations.values()
                    for response in item.responses
                )
                if retained >= 4 * (
                    max(self.config.max_display_bytes, self.config.max_result_bytes) + 256_000
                ):
                    context.abort(
                        grpc.StatusCode.RESOURCE_EXHAUSTED,
                        "Release retained results before starting another operation.",
                    )
                operation = _Operation(digest)
                self.operations[request.operation_id] = operation
            elif operation.digest != digest:
                context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT, "Operation ID reused with new work."
                )
        assert operation is not None
        if owner:
            if not self.execution_lock.acquire(blocking=False):
                operation.error = (
                    grpc.StatusCode.RESOURCE_EXHAUSTED,
                    "Concurrent execution on one MVP session is not supported.",
                )
                operation.ready.set()
            else:
                current: _Operation = operation

                def run() -> None:
                    try:
                        if self.released:
                            raise UnsupportedOperationError("The session is closed.")
                        with self.adapter_log.operation(request.session_id, request.operation_id):
                            self.adapter_log.logical_plan(request.plan)

                            def publish(items: tuple[pb.ExecutePlanResponse, ...]) -> None:
                                # Pipeline events stream before completion; see _stream.
                                with self.lock:
                                    if not current.released:
                                        current.responses = (*current.responses, *items)

                            responses = self._execute(
                                request,
                                lambda: (
                                    self.released or current.released or current.interrupted
                                    or not context.is_active()
                                ),
                                publish,
                            )
                        with self.lock:
                            if not current.released:
                                current.responses = (*current.responses, *responses)
                    except FabricStreamingQueryError as error:
                        current.error = _failure(error)
                        current.status = _streaming_status(error)
                    except FabricSparkError as error:
                        current.error = _failure(error)
                        current.status = _typed_status(error)
                    except Exception:
                        current.error = (
                            grpc.StatusCode.INTERNAL,
                            "Local execution failed; the operation will not be repeated.",
                        )
                    finally:
                        if not current.responses and current.error is None:
                            current.error = (
                                grpc.StatusCode.INTERNAL,
                                "Local execution failed; the operation will not be repeated.",
                            )
                        # Release first: a client that saw completion may start at once.
                        self.execution_lock.release()
                        current.ready.set()

                if (
                    request.plan.WhichOneof("op_type") == "command"
                    and request.plan.command.WhichOneof("command_type") == "pipeline_command"
                    and request.plan.command.pipeline_command.WhichOneof("command_type")
                    == "start_run"
                ):
                    # A pipeline run relays its events while it executes; every other
                    # operation completes before its responses are streamed.
                    threading.Thread(
                        target=run, name="fabric-connect-pipeline", daemon=True,
                    ).start()
                else:
                    run()
        if finalizer:
            for response in self._stream(operation, context):
                yield response
                return
        else:
            yield from self._stream(operation, context)

    @contextmanager
    def _backend_operation(self, plan: pb.Plan | None = None) -> Iterator[None]:
        assert self.session_id is not None
        if not self.execution_lock.acquire(blocking=False):
            raise UnsupportedOperationError("Concurrent operations on one session are unsupported.")
        try:
            if self.released:
                raise UnsupportedOperationError("The session is closed.")
            with self.adapter_log.operation(self.session_id, str(uuid4())):
                if plan is not None:
                    self.adapter_log.logical_plan(plan)
                yield
        finally:
            self.execution_lock.release()

    def AnalyzePlan(
        self, request: pb.AnalyzePlanRequest, context: grpc.ServicerContext,
    ) -> pb.AnalyzePlanResponse:
        self._check(context, request.session_id, request.client_observed_server_side_session_id)
        try:
            return self._analyze(request)
        except FabricSparkError as error:
            _abort(context, error)
            raise
        except Exception:
            context.abort(grpc.StatusCode.INTERNAL, "Local analysis failed.")
            raise

    def _analyze(self, request: pb.AnalyzePlanRequest) -> pb.AnalyzePlanResponse:
        kind = request.WhichOneof("analyze")
        if kind in {"persist", "unpersist", "get_storage_level"}:
            validate_protocol(request)
            if self.config.high_concurrency:
                raise UnsupportedOperationError(
                    "Cache/persist/unpersist and storage-level analysis are classic-session-only; "
                    "HC uses shared Spark cache state."
                )
            options = getattr(request, kind)
            if not options.HasField("relation"):
                raise UnsupportedOperationError("Remote-state analysis requires a relation.")
            level = None
            if kind == "persist":
                level = (
                    storage_tuple(options.storage_level)
                    if options.HasField("storage_level") else (True, True, False, True, 1)
                )
            response = pb.AnalyzePlanResponse(
                session_id=request.session_id, server_side_session_id=self.server_session_id,
            )
            with self._backend_operation():
                compiled = self._compile(options.relation)
                obj = self.remote.find(options.relation)
                if kind == "persist":
                    if obj is None:
                        obj = self.remote.reserve(options.relation)
                    self.remote.pending.add(obj.handle)
                    self.backend.remote_state("persist", obj, compiled, level=level)
                    self.remote.confirm(obj)
                    response.persist.SetInParent()
                elif kind == "unpersist":
                    if obj is not None:
                        self.remote.pending.add(obj.handle)
                        if obj.checkpoint:
                            self.backend.remote_state("unpersist", obj, blocking=options.blocking)
                            self.remote.confirm(obj)
                        else:
                            self.backend.remote_state("remove", obj, blocking=options.blocking)
                            self.remote.objects.pop(obj.handle)
                            self.remote.pending.discard(obj.handle)
                    response.unpersist.SetInParent()
                else:
                    actual = (
                        self.backend.remote_state("storage", obj)
                        if obj is not None else (False, False, False, False, 1)
                    )
                    if actual is None:
                        raise FabricResultError("Missing remote storage level.")
                    response.get_storage_level.storage_level.CopyFrom(StorageLevel(
                        use_disk=actual[0], use_memory=actual[1], use_off_heap=actual[2],
                        deserialized=actual[3], replication=actual[4],
                    ))
            return response
        if kind == "ddl_parse":
            with self._backend_operation():
                data_type = self.backend.parse_ddl(request.ddl_parse.ddl_string)
            response = pb.AnalyzePlanResponse(
                session_id=request.session_id, server_side_session_id=self.server_session_id,
            )
            response.ddl_parse.parsed.CopyFrom(pyspark_types_to_proto_types(data_type))
            return response
        if kind not in {
            "schema", "explain", "tree_string", "is_local", "is_streaming",
            "input_files", "spark_version",
        }:
            raise UnsupportedOperationError(f"Analysis request {kind!r} is not implemented.")
        options = getattr(request, kind)
        if kind == "spark_version":
            plan = pb.Plan()
            plan.root.sql.query = "SELECT 1"
        else:
            plan = options.plan
            if plan.WhichOneof("op_type") != "root":
                raise UnsupportedOperationError("Analysis requires a read-only DataFrame plan.")
        mode = "simple"
        if kind == "explain":
            modes = {1: "simple", 2: "extended", 3: "codegen", 4: "cost", 5: "formatted"}
            if options.explain_mode not in modes:
                raise UnsupportedOperationError("An explicit supported explain mode is required.")
            mode = modes[options.explain_mode]
        level = None
        if kind == "tree_string" and options.HasField("level"):
            level = options.level
            if level < 0:
                raise UnsupportedOperationError("Schema tree depth must be non-negative.")
        with self._backend_operation(plan):
            compiled = self._compile(
                plan.root,
                allow_streaming_reads=(
                    self.config.allow_streaming and kind in _STREAMING_ANALYSIS
                    and contains_streaming_read(plan.root)
                ),
            )
            text = self.backend.analyze_dataframe(compiled, kind, mode, level=level)
        if len(text.encode("utf-8")) > self.config.max_result_bytes:
            raise FabricResultError("Analysis output exceeds the configured byte limit.")
        response = pb.AnalyzePlanResponse(
            session_id=request.session_id, server_side_session_id=self.server_session_id,
        )
        if kind == "schema":
            response.schema.schema.CopyFrom(pyspark_types_to_proto_types(parse_schema(text)))
        elif kind == "explain":
            response.explain.explain_string = text
        elif kind == "tree_string":
            response.tree_string.tree_string = text
        elif kind == "spark_version":
            response.spark_version.version = text
        else:
            try:
                value = json.loads(text)
            except (ValueError, RecursionError):
                raise FabricResultError("Invalid analysis response encoding.") from None
            if kind in {"is_local", "is_streaming"}:
                if type(value) is not bool:
                    raise FabricResultError("Invalid boolean analysis response.")
                setattr(getattr(response, kind), kind, value)
            else:
                if not isinstance(value, list) or any(not isinstance(v, str) for v in value):
                    raise FabricResultError("Invalid input-files analysis response.")
                response.input_files.files.extend(value)
        return response

    def Config(
        self, request: pb.ConfigRequest, context: grpc.ServicerContext,
    ) -> pb.ConfigResponse:
        self._check(context, request.session_id, request.client_observed_server_side_session_id)
        try:
            known = pb.ConfigRequest()
            known.CopyFrom(request)
            known.DiscardUnknownFields()
            if known.SerializeToString(deterministic=True) != request.SerializeToString(
                deterministic=True,
            ):
                raise UnsupportedOperationError("Unknown fields in the configuration protocol.")
            kind = request.operation.WhichOneof("op_type")
            if kind in {"set", "unset", "is_modifiable"}:
                operation = getattr(request.operation, kind)
                if kind == "set":
                    if operation.HasField("silent") and operation.silent:
                        if self.config.allow_pipelines and operation.pairs and all(
                            pair.key in _CLIENT_ONLY_CONFIG_KEYS and pair.HasField("value")
                            and pair.value.lower() in {"true", "false"}
                            for pair in operation.pairs
                        ):
                            return pb.ConfigResponse(
                                session_id=request.session_id,
                                server_side_session_id=self.server_session_id,
                            )
                        raise UnsupportedOperationError(
                            "Silent configuration updates are unsupported."
                        )
                    if any(not pair.HasField("value") for pair in operation.pairs):
                        raise UnsupportedOperationError("Configuration set requires values.")
                    updates = tuple((pair.key, pair.value) for pair in operation.pairs)
                else:
                    updates = tuple((key, None) for key in operation.keys)
                validate_config_updates(updates)
                response = pb.ConfigResponse(
                    session_id=request.session_id, server_side_session_id=self.server_session_id,
                )
                with self._backend_operation():
                    if kind == "is_modifiable":
                        modifiable = self.backend.modifiable_configs(
                            tuple(key for key, _ in updates),
                        )
                        if len(modifiable) != len(updates) or any(
                            value not in {"true", "false"} for value in modifiable
                        ):
                            raise FabricResultError("Invalid configuration modifiability response.")
                        for (key, _), modifiable_value in zip(updates, modifiable, strict=True):
                            response.pairs.add(key=key, value=modifiable_value)
                    else:
                        self.backend.update_configs(updates)
                return response
            if kind == "get":
                items = tuple((key, None) for key in getattr(request.operation, kind).keys)
            elif kind == "get_with_default":
                items = tuple(
                    (pair.key, pair.value if pair.HasField("value") else None)
                    for pair in request.operation.get_with_default.pairs
                )
            else:
                raise UnsupportedOperationError(
                    "Only allowlisted configuration get/set/unset/isModifiable requests "
                    "are supported."
                )
            python_key = "spark.sql.execution.pythonUDF.arrow.enabled"
            if not self.config.allow_python_udfs and any(key == python_key for key, _ in items):
                raise UnsupportedOperationError(
                    "Python UDFs are unsupported by the Fabric adapter. Active-session "
                    "discovery does not enable UDF execution."
                )
            if len(items) > 64 or any(
                key not in (
                    _RESULT_CONFIG_KEYS | MUTABLE_SQL_CONFIG_KEYS
                    | ({python_key} if self.config.allow_python_udfs else set())
                ) for key, _ in items
            ):
                raise UnsupportedOperationError(
                    "Only allowlisted SQL and result-conversion settings can be read."
                )
            cache_key = "spark.sql.session.localRelationCacheThreshold"
            debug_key = "spark.python.sql.dataFrameDebugging.enabled"
            local_values = {
                cache_key: str(2**63 - 1), debug_key: "false",
                "spark.connect.session.planCompression.threshold": "-1",
                "spark.connect.session.planCompression.defaultAlgorithm": "NONE",
            }
            remote_items = tuple(item for item in items if item[0] not in local_values)
            remote_values: tuple[str | None, ...] = ()
            if remote_items:
                with self._backend_operation():
                    remote_values = self.backend.get_configs(
                        remote_items, use_defaults=kind == "get_with_default",
                    )
            if len(remote_values) != len(remote_items):
                raise FabricResultError("The configuration response is incomplete.")
            remote = iter(remote_values)
            # Inline input is bounded independently; artifact uploads are not supported.
            values = tuple(
                local_values[key] if key in local_values else next(remote) for key, _ in items
            )
            if len(values) != len(items):
                raise FabricResultError("The configuration response is incomplete.")
            response = pb.ConfigResponse(
                session_id=request.session_id, server_side_session_id=self.server_session_id,
            )
            for (key, _), value in zip(items, values, strict=True):
                pair = response.pairs.add(key=key)
                if value is not None:
                    pair.value = value
            return response
        except FabricSparkError as error:
            _abort(context, error)
            raise
        except Exception:
            context.abort(grpc.StatusCode.INTERNAL, "Local configuration request failed.")
            raise

    def ReattachExecute(
        self, request: pb.ReattachExecuteRequest, context: grpc.ServicerContext
    ) -> Iterator[pb.ExecutePlanResponse]:
        self._check(context, request.session_id, request.client_observed_server_side_session_id)
        with self.lock:
            operation = self.operations.get(request.operation_id)
        if operation is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "Operation is not retained; it was not rerun.")
            return
        yield from self._stream(operation, context, request.last_response_id)

    def Interrupt(
        self, request: pb.InterruptRequest, context: grpc.ServicerContext
    ) -> pb.InterruptResponse:
        """Ask running operations to stop; waits (bounded) until they finish.

        Pipeline runs and streaming waits observe the request and stop their remote work;
        other operations complete normally. Operation tags are not tracked, so a tag
        interrupt matches nothing.
        """
        self._check(context, request.session_id, request.client_observed_server_side_session_id)
        kind = request.interrupt_type
        with self.lock:
            targets = [
                (operation_id, operation) for operation_id, operation in self.operations.items()
                if not operation.ready.is_set() and (
                    kind == pb.InterruptRequest.INTERRUPT_TYPE_ALL
                    or (
                        kind == pb.InterruptRequest.INTERRUPT_TYPE_OPERATION_ID
                        and request.operation_id == operation_id
                    )
                )
            ]
            for _, operation in targets:
                operation.interrupted = True
        deadline = time.monotonic() + max(1.0, min(self.config.execution_timeout, 120.0))
        for _, operation in targets:
            operation.ready.wait(max(0.0, deadline - time.monotonic()))
        return pb.InterruptResponse(
            session_id=request.session_id,
            server_side_session_id=self.server_session_id,
            interrupted_ids=[operation_id for operation_id, _ in targets],
        )

    def ReleaseExecute(
        self, request: pb.ReleaseExecuteRequest, context: grpc.ServicerContext
    ) -> pb.ReleaseExecuteResponse:
        """Discard retained or pending results without permitting execution replay."""
        self._check(
            context,
            request.session_id,
            request.client_observed_server_side_session_id,
            allow_released=True,
        )
        with self.lock:
            operation = self.operations.get(request.operation_id)
            if operation is not None:
                if request.HasField("release_all"):
                    operation.responses = ()
                    operation.released = True
                elif operation.ready.is_set() and request.HasField("release_until"):
                    response_id = request.release_until.response_id
                    for index, response in enumerate(operation.responses):
                        if response.response_id == response_id:
                            operation.responses = operation.responses[index + 1 :]
                            operation.released_until = response_id
                            operation.trimmed += index + 1
                            break
        return pb.ReleaseExecuteResponse(
            session_id=request.session_id,
            server_side_session_id=self.server_session_id,
            operation_id=request.operation_id,
        )

    def ReleaseSession(
        self, request: pb.ReleaseSessionRequest, context: grpc.ServicerContext
    ) -> pb.ReleaseSessionResponse:
        self._check(
            context,
            request.session_id,
            "",
            allow_released=True,
        )
        if request.allow_reconnect:
            context.abort(
                grpc.StatusCode.UNIMPLEMENTED,
                "Session reconnection after close is not supported by this MVP.",
            )
        try:
            with self.lock:
                self.released = True
            self.backend.close()
        except FabricSparkError as error:
            _abort(context, error)
        except Exception:
            context.abort(grpc.StatusCode.INTERNAL, "Local session cleanup failed.")
        with self.lock:
            self.released = True
            self.operations.clear()
        return pb.ReleaseSessionResponse(
            session_id=request.session_id, server_side_session_id=self.server_session_id
        )


class LocalBridge:
    """One authenticated loopback endpoint, owned by exactly one client session."""

    def __init__(
        self, backend: PreviewBackend, config: FabricConfig, *,
        adapter_log: AdapterLog | None = None, snapshot: ReattachSnapshot | None = None,
    ) -> None:
        self._executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="fabric-connect")
        self._server = grpc.server(
            self._executor,
            interceptors=[_DecodeGuard()],
            options=[
                (
                    "grpc.max_receive_message_length",
                    config.max_local_bytes + config.max_python_udf_bytes + 1_048_576,
                ),
                (
                    "grpc.max_send_message_length",
                    max(config.max_display_bytes, config.max_result_bytes) + 1_048_576,
                ),
            ],
        )
        self._token = secrets.token_urlsafe(32)
        self._service = _Service(backend, config, self._token, adapter_log or AdapterLog())
        if snapshot is not None:
            # Installed before the server starts, so no RPC observes pre-attach state.
            self._service.install(snapshot)
        rpc.add_SparkConnectServiceServicer_to_server(self._service, self._server)
        self._port = self._server.add_secure_port("127.0.0.1:0", grpc.local_server_credentials())
        if self._port == 0:
            self._executor.shutdown(wait=False, cancel_futures=True)
            raise FabricSparkError("Could not bind the local Spark Connect bridge.")
        self._server.start()
        self._closed = False

    @property
    def connection(self) -> str:
        return f"sc://localhost:{self._port}/;token={self._token}"

    def detach(self, keep_alive_for: float | None = None) -> None:
        """Quiesce, keep the remote session via the backend, and stop serving.

        Never runs the destructive ReleaseSession handling. If the backend cannot detach,
        the bridge keeps serving and the session remains usable.
        """
        detach = getattr(self._service.backend, "detach", None)
        if not callable(detach):
            raise UnsupportedOperationError("This backend cannot detach.")
        try:
            self._service.quiesce(
                detach if keep_alive_for is None else lambda: detach(keep_alive_for),
            )
        finally:
            if self._service.released:
                self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._server.stop(grace=0).wait(timeout=5)
        self._executor.shutdown(wait=False, cancel_futures=True)
