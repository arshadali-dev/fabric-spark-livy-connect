"""Bounded, application-owned Livy execution of Spark previews and typed analytics."""

from __future__ import annotations

import base64
import binascii
import json
import math
import re
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID, uuid4

import requests
from azure.core.exceptions import AzureError
from pyspark.sql.types import DataType

from .adapter_logging import AdapterLog
from .auth import BearerTokenProvider
from .catalog import CatalogPlan
from .config import FabricConfig
from .dataframe import DataFramePreview
from .errors import (
    FabricAuthenticationError,
    FabricLivyError,
    FabricLivyRequestError,
    FabricPythonError,
    FabricReattachError,
    FabricRemoteAnalysisError,
    FabricRemoteError,
    FabricResultError,
    FabricResultLimitError,
    FabricSparkError,
    FabricStreamingQueryError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
    UnsupportedOperationError,
)
from .keeper import (
    DEFAULT_INTERVAL,
    KeeperCredential,
    await_keeper,
    deadline_after,
    start_keeper,
)
from .ml import MlHelper
from .pipelines import (
    CompiledPipelineRun,
    PipelineControl,
    control_body,
    start_body,
    start_rejection,
    validate_poll,
    validate_start,
    validate_stop,
)
from .python_execution import PYTHON_CONTROLLED_ERRORS
from .remote_state import RemoteObject
from .results import DataFrameResult, decode_dataframe_result, load_json, parse_schema
from .session_reattach import (
    KEEPER_EXITS,
    NON_MUTATIONS,
    Binding,
    Disposition,
    HcIds,
    Keeper,
    Operation,
    PreviousOperation,
    Probe,
    ReattachInfo,
    ReattachSnapshot,
    Record,
    RecordStore,
    RestoredState,
    SlotGuard,
    marker_probe,
    now_timestamp,
    parse_probe,
    reattach_key,
    registry_cleared,
    registry_function,
    registry_object,
    registry_object_removed,
    registry_stream,
    registry_stream_stopped,
    validate_keep_alive_for,
)
from .session_reuse import SessionLease, reuse_key
from .streaming import (
    MAX_STREAM_RUNS,
    STREAM_HELPERS,
    STREAMING_PYTHON_ERRORS,
    STREAMING_REJECTIONS,
    STREAMING_START_REJECTED,
    CompiledStreamStart,
    StreamCommand,
    command_body,
    condition,
    exception_name,
    validate_result,
)
from .writes import CompiledWrite, validate_sql_write

if TYPE_CHECKING:
    from .sdk_service import SdkLivyService

_MAX_QUERY_BYTES = 1_000_000
_MAX_GET_RETRIES = 3
_TRANSIENT_STATUS = {408, 429, 500, 502, 503, 504}
_IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_GONE_STATES = frozenset({"dead", "killed", "error", "success"})
_HC_GONE_STATES = frozenset({"failed", "deleting", "deleted", "dead", "killed", "error"})
_HC_LIVE_STATES = frozenset({
    "notstarted", "acquiringhighconcurrencysession", "starting", "idle", "busy",
})
_LIVE_STATES = frozenset({"not_started", "starting", "idle", "busy", "recovering"})
_LIST_PAGE = 100
_MAX_LIST_PAGES = 50
_FENCED = (
    "This reattached session is fenced: a previous operation's outcome is failed or unknown, "
    "or the previous client was unhealthy (see reattach_info). Check the affected "
    "destination, then call acknowledge_reattach() before running more work."
)
# Envelope markers each journaled kind may use; re-decoding still requires the exact nonce.
_JOURNAL_ENVELOPES = {
    "read": ("SHOW", "RESULT", "ANALYZE", "SCHEMA", "CONFIG", "ML_HELPER", "STATE"),
    "write": ("WRITE", "RESULT", "CONFIG_WRITE"),
    "cache": ("STATE",),
    "function": ("PYTHON_REGISTER",),
    "passthrough": ("RESULT",),
    "mlv": ("RESULT",),
    "verify": ("REATTACH",),
}
_ANALYSIS_ERRORS = {
    "TABLE_OR_VIEW_NOT_FOUND": "Check the table or view name and current catalog/schema.",
    "SCHEMA_NOT_FOUND": "Check the schema name and current catalog.",
    "UNRESOLVED_COLUMN.WITH_SUGGESTION": "Check column names against the input schema.",
    "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION": "Check column names against the input schema.",
    "AMBIGUOUS_REFERENCE": "Qualify ambiguous column references.",
    "UNRESOLVED_ROUTINE": "Check the function name and its availability in the remote runtime.",
}
_ANALYSIS_EXCEPTION_NAMES = {
    "AnalysisException",
    "pyspark.errors.exceptions.captured.AnalysisException",
    "org.apache.spark.sql.AnalysisException",
}
# Fabric materialized lake view and streaming-table failures keep only Fabric's
# condition identifier; the message can name workspaces, tables, paths and options.
_FABRIC_MLV_EXCEPTION_NAMES = _ANALYSIS_EXCEPTION_NAMES | {
    "QueryExecutionException",
    "pyspark.errors.exceptions.captured.QueryExecutionException",
}
_FABRIC_MLV_CONDITION = re.compile(r"\[(MLV_[A-Z0-9_]{1,64})\]")
# Spark 4.1's parser rejects unregistered error classes, so Fabric reports parse-time MLV
# conditions as the unquoted token of a syntax error; Spark quotes genuine SQL tokens.
_PARSE_EXCEPTION_NAMES = {
    "ParseException",
    "pyspark.errors.exceptions.captured.ParseException",
    "org.apache.spark.sql.catalyst.parser.ParseException",
}
_FABRIC_PARSE_MLV_CONDITION = re.compile(
    r"\[PARSE_SYNTAX_ERROR\] Syntax error at or near (MLV_[A-Z0-9_]{1,64}):"
)
_FABRIC_MLV_HINTS = {
    "MLV_CONSTRAINT_VIOLATION": "Rows violated an ON MISMATCH FAIL constraint.",
    "MLV_SOURCE_ENTITY_NOT_FOUND":
        "A source of the materialized lake view is missing or inaccessible.",
    "MLV_NOT_FOUND": "Check the materialized lake view name, schema and lakehouse.",
    "MLV_SCHEMA_MISMATCH":
        "The query's output schema differs from the existing view; to change its columns, "
        "drop the view and create it again.",
    "MLV_INGEST_CHANGES_REQUIRED":
        "From a Spark session, refresh this file-ingesting view with REFRESH ... FULL.",
    "MLV_INGEST_SCHEMA_DRIFT": "The source files no longer match this FIXED-schema view.",
    "MLV_INGEST_PATH_NOT_FOUND": "Check that the OneLake_Files path exists and is accessible.",
    "MLV_INGEST_UNSUPPORTED_OPTION": "Fabric does not permit this OneLake_Files option.",
    "MLV_INGEST_JSON_NOT_ENABLED": "Fabric has not enabled JSON file ingestion for this session.",
}
_FABRIC_STREAMING_HINTS = {
    "MLV_STREAMING_INVALID_CONNECTION":
        "Fabric could not use the Kafka connection named by connectionId from this session.",
    "MLV_STREAMING_TABLE_ALREADY_EXISTS":
        "To resume an incomplete setup, retry the identical statement with IF NOT EXISTS.",
    "MLV_STREAMING_OPERATION_NOT_SUPPORTED":
        "Fabric does not support this operation on Kafka streaming tables.",
}
_REMOTE_ERROR_SUMMARIES = {
    "AnalysisException": "Check names, types, and supported operations in the query.",
    "ParseException": "Check the SQL or schema syntax.",
    "ArithmeticException": "Check arithmetic overflow and division by zero.",
    "NumberFormatException": "Check input values and numeric casts.",
    "IllegalArgumentException": "Check operation arguments and input types.",
    "PythonException": "Check the Python worker function and its remote dependencies.",
    "SparkRuntimeException": "The Spark computation failed during execution.",
    "StreamingQueryException": "The remote streaming query failed.",
}
_RESULT_LIMIT_ERRORS = {
    "Fabric result exceeds the configured row limit":
        "The remote typed result exceeds max_result_rows; no rows were returned.",
    "Fabric result exceeds the configured byte limit":
        "The remote result exceeds max_result_bytes; no result was returned.",
    "Fabric schema exceeds the configured byte limit":
        "The remote result schema exceeds max_result_bytes; no result was returned.",
    "Fabric Arrow stream exceeds the configured byte limit":
        "The remote Arrow stream exceeds max_result_bytes; no rows were returned.",
}
_CONTROLLED_RESULT_ERRORS = {
    **PYTHON_CONTROLLED_ERRORS,
    **_RESULT_LIMIT_ERRORS,
    "Fabric Python UDF registration name already exists":
        "Python UDF registration cannot replace a pre-existing remote function. "
        "Choose a new name or replace a function registered by this adapter session.",
    "Fabric catalog metadata is invalid":
        "The remote catalog returned invalid metadata.",
    "Fabric catalog namespace metadata is invalid":
        "The remote catalog returned invalid or inconsistent logical namespace metadata.",
}
_T = TypeVar("_T")
_KEEPALIVE_ENDED = (
    "The Livy session ended or failed while this client was idle (detected by a "
    "keepalive). No operation was submitted; create a new session."
)


class _KeepaliveEnded(FabricLivyError):
    """A keepalive confirmed the session is gone or its interpreter failed."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(_KEEPALIVE_ENDED)


@dataclass(frozen=True)
class _HcExecution:
    session_id: str
    repl_id: str

    @property
    def path(self) -> str:
        return f"/highConcurrencySessions/{self.session_id}/repls/{self.repl_id}"


@dataclass
class _HcAllocation:
    id: str
    execution: _HcExecution | None = None

    @property
    def path(self) -> str:
        return f"/highConcurrencySessions/{self.id}"


class LivyClient:
    """One lazy, optionally reusable session; POSTs are never retried or redirected.

    The caller validates SQL or compiles an allowlisted DataFrame plan. This layer
    bounds previews, typed results, and read-only analysis/configuration responses.
    Recognized, terminal read-analysis errors permit a new operation after a health check.
    Other failures block further execution rather than risking duplicate side effects.
    Close signals cancellation of active polls.
    """

    def __init__(
        self,
        config: FabricConfig,
        credential: BearerTokenProvider,
        *,
        scopes: tuple[str, ...] = ("https://api.fabric.microsoft.com/.default",),
        adapter_log: AdapterLog | None = None,
        keeper: KeeperCredential | None = None,
    ) -> None:
        expected = (
            "https://api.fabric.microsoft.com/v1/workspaces/"
            f"{config.workspace_id}/lakehouses/{config.lakehouse_id}"
            "/livyapi/versions/2023-12-01"
        )
        if config.livy_url != expected:
            raise ValueError("Only the public Fabric HTTPS Livy endpoint is supported.")
        if not scopes or any(
            not isinstance(scope, str) or not scope.strip() for scope in scopes
        ):
            raise ValueError("At least one non-empty credential scope is required.")
        self._config = config
        self._selected_database: str | None = None
        self._credential = credential
        self._scopes = scopes
        self._adapter_log = adapter_log or AdapterLog()
        self._base_url = expected
        self._http: requests.Session | None = None
        self._sdk: SdkLivyService | None = None
        self._lock = threading.Lock()
        self._closing = threading.Event()
        self._session_id: str | None = None
        self._hc_allocation: _HcAllocation | None = None
        self._hc_statement_path: str | None = None
        self._closed = False
        self._uncertain = False
        self._failed = False
        self._recovery_pending = False
        self._had_analysis_error = False
        self._reuse_key: str | None = None
        self._lease: SessionLease | None = None
        self._successful_preview = False
        self._owned_objects: dict[str, RemoteObject] = {}
        self._state_touched = False
        self._owned_functions: set[str] = set()
        self._stream_session = False
        self._stream_runs: set[tuple[str, str]] = set()
        # Tracked (reattach) state; with reattach="off" none of it is ever used.
        self._tracked = config.reattach != "off"
        self._store: RecordStore | None = None
        self._guard: SlotGuard | None = None
        self._record: Record | None = None
        self._identity_key: str | None = None
        self._op_id: str | None = None
        self._fenced = False
        self._restored_health = "ok"
        self._detached = False
        self._journal_frozen = False
        self._reattach_info: ReattachInfo | None = None
        self._keeper = keeper
        self._keeping = False
        # Opt-in keepalive; with keepalive_interval=None no thread ever starts.
        self._keepalive_stop = threading.Event()
        self._keepalive_error: FabricLivyError | None = None
        self._last_activity = time.monotonic()
        self._keepalive_thread: threading.Thread | None = None
        self._pipeline_runs: set[str] = set()
        # Statement responses may echo source as well as base64-encoded output.
        self._response_limit = (
            6 * max(
                _MAX_QUERY_BYTES,
                256_000 + 4 * ((config.max_local_bytes + config.max_python_udf_bytes + 2) // 3),
            )
            + 4 * ((max(config.max_display_bytes, config.max_result_bytes) + 2) // 3)
            + 65_536
        )
        if config.livy_client == "sdk":
            from .sdk_service import SdkLivyService

            self._sdk = SdkLivyService(
                config, scopes, self._response_limit, self._access_token,
                self._remaining, self._pause, self._retry_delay,
            )
        else:
            self._http = requests.Session()
            self._http.trust_env = False
        if config.keepalive_interval is not None and not config.high_concurrency:
            self._keepalive_thread = threading.Thread(
                target=self._keepalive_loop, name="fabric-livy-keepalive", daemon=True,
            )
            self._keepalive_thread.start()

    @property
    def _default_schema(self) -> str | None:
        return (
            self._selected_database
            if self._selected_database is not None else self._config.default_schema
        )

    def show_sql(self, query: str, n: int, truncate: int, vertical: bool) -> str:
        """Execute a validated SQL preview and return its unmodified display text."""
        self._validate_show(query, n, truncate, vertical)
        return self._show(query, n, truncate, vertical)

    def show_dataframe(
        self, plan: DataFramePreview, n: int, truncate: int, vertical: bool,
    ) -> str:
        """Execute a plan produced by the local allowlisted DataFrame compiler."""
        self._validate_show_options(n, truncate, vertical)
        return self._show(plan, n, truncate, vertical)

    def _show(
        self, query: str | DataFramePreview, n: int, truncate: int, vertical: bool,
    ) -> str:
        return self._execute(
            lambda nonce: self._code(query, n, truncate, vertical, nonce),
            self._decode,
            sql=query if isinstance(query, str) else None,
            capabilities=self._python_backed(query),
        )

    def collect_dataframe(self, plan: DataFramePreview) -> DataFrameResult:
        """Collect typed rows without truncation.

        The byte budget includes the JSON envelope, schema, and base64 Arrow stream.
        """
        return self._collect_dataframe(plan)

    def _collect_dataframe(
        self, plan: DataFramePreview, *, write: bool = False, apply_default_schema: bool = True,
        database: str | None = None, journal: str | None = None,
    ) -> DataFrameResult:
        self._validate_plan(plan)

        def decode(text: Any, nonce: str) -> DataFrameResult:
            result = decode_dataframe_result(
                self._decode(text, nonce, "RESULT", self._config.max_result_bytes),
                self._config.max_result_rows, self._config.max_result_bytes,
            )
            if database is not None:
                self._selected_database = database
            return result

        return self._execute(
            lambda nonce: self._collect_code(
                plan, nonce, apply_default_schema=apply_default_schema,
            ),
            decode, write=write, journal=journal or ("write" if write else "read"),
            capabilities=self._python_backed(plan),
        )

    def collect_catalog(self, plan: CatalogPlan) -> DataFrameResult:
        """Execute bounded metadata/setup and adopt a namespace only after success."""
        return self._collect_dataframe(
            plan, write=plan.write, apply_default_schema=plan.apply_default_schema,
            database=plan.database, journal=plan.journal,
        )

    def execute_write(self, command: CompiledWrite) -> None:
        """Execute a validated write once; an uncertain outcome must not be retried."""
        if not isinstance(command, CompiledWrite):
            raise ValueError("Expected a compiled batch write.")

        def decode(text: Any, nonce: str) -> None:
            if self._decode(text, nonce, "WRITE", self._config.max_result_bytes) != "{}":
                raise FabricResultError("The remote write acknowledgement is invalid.")

        self._execute(
            lambda nonce: self._operation_code(
                None, ["text = '{}'"], nonce, "WRITE", statements=command.statements,
            ),
            decode, write=True, journal="write",
            capabilities=("python_udfs",) if command.runtime_compatibility else (),
        )

    def execute_sql_write(self, query: str) -> DataFrameResult:
        """Materialize a command's result, never its original side-effecting SQL plan."""
        validate_sql_write(query)
        plan = DataFramePreview((f"_df0 = spark.sql({query!r})",), "_df0")
        return self._collect_dataframe(plan, write=True)

    def register_python_function(self, name: str, plan: DataFramePreview) -> None:
        if not self._config.allow_python_udfs:
            raise UnsupportedOperationError("Python registration requires allow_python_udfs=True.")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", name):
            raise UnsupportedOperationError("Python registration requires a simple function name.")
        self._validate_plan(plan)
        guard = () if name.lower() in self._owned_functions else (
            f"if spark.catalog.functionExists({name!r}):",
            "    raise ValueError('Fabric Python UDF registration name already exists')",
        )
        guarded = replace(plan, statements=(*guard, *plan.statements))

        def decode(text: Any, nonce: str) -> None:
            if self._decode(text, nonce, "PYTHON_REGISTER", self._config.max_result_bytes) != "{}":
                raise FabricResultError("Python function registration was not acknowledged.")

        def build(nonce: str) -> str:
            self._state_touched = True
            body = ["text = '{}'"]
            if self._op_id is not None:
                body[:0] = registry_function(self._op_id, name.lower())
            return self._operation_code(
                guarded, body, nonce, "PYTHON_REGISTER", apply_default_schema=False,
            )

        self._execute(
            build, decode, write=True, journal="function", capabilities=("python_udfs",),
        )
        self._owned_functions.add(name.lower())

    def execute_ml_helper(self, plan: MlHelper) -> str:
        """Read only a defaults helper selected by the allowlisted ML compiler."""
        if not isinstance(plan, MlHelper):
            raise ValueError("Expected a compiled ML defaults helper.")
        return self._execute(
            lambda nonce: self._operation_code(
                None, [f"text = json.dumps({plan.expression})"], nonce, "ML_HELPER",
                apply_default_schema=False,
            ),
            lambda text, nonce: self._decode(
                text, nonce, "ML_HELPER", self._config.max_result_bytes,
            ),
        )

    def _streaming_guard(self) -> None:
        if not self._config.allow_streaming:
            raise UnsupportedOperationError("Structured Streaming requires allow_streaming=True.")
        if self._config.high_concurrency:
            raise UnsupportedOperationError(
                "Structured Streaming is unsupported in high-concurrency sessions."
            )

    def start_stream(self, plan: CompiledStreamStart) -> tuple[str, str, str | None]:
        """Start one finite-trigger query once; an unconfirmed start is never retried."""
        if not isinstance(plan, CompiledStreamStart):
            raise ValueError("Expected a compiled streaming start.")
        self._streaming_guard()
        markers = tuple(sorted({
            *PYTHON_CONTROLLED_ERRORS, *STREAMING_PYTHON_ERRORS, *STREAMING_REJECTIONS,
        }))
        body = [
            "def _fabric_prepare():",
            f"    if len(_streams) >= {MAX_STREAM_RUNS}:",
            "        raise ValueError('Fabric streaming query limit reached')",
        ]
        if plan.query_name is not None:
            body.extend([
                f"    if any(_active.name == {plan.query_name!r}",
                "           for _active in spark.streams.active):",
                "        raise ValueError('Fabric streaming query name is active')",
            ])
        if self._default_schema is not None:
            body.append(f"    spark.catalog.setCurrentDatabase({self._default_schema!r})")
        body.append("    from pyspark.sql import functions as _f")
        body.extend(
            f"    {line}" for statement in plan.statements for line in statement.splitlines()
        )
        body.extend([
            "    return _writer",
            "try:",
            "    _writer = _fabric_prepare()",
            "except Exception as _error:",
            f"    _result = _fabric_rejection(_error, {markers!r})",
            "else:",
            "    from pyspark.errors import (",
            "        AnalysisException as _FabricAnalysisException,",
            "        IllegalArgumentException as _FabricIllegalArgumentException,",
            "    )",
            "    try:",
            f"        _query = {plan.start}",
            "    except (_FabricAnalysisException, _FabricIllegalArgumentException) as _error:",
            # Spark raises these synchronously, before it registers or starts the run.
            "        _result = dict(",
            f"            _fabric_rejection(_error, ()), marker={STREAMING_START_REJECTED!r},",
            "        )",
            "    else:",
            "        _key = (str(_query.id), str(_query.runId))",
            "        _streams[_key] = _query",
            "        _result = {'ok': True, 'id': _key[0], 'run_id': _key[1], 'name': _query.name}",
        ])

        def build(nonce: str) -> str:
            # A started query outlives this statement; never offer the session for reuse.
            self._state_touched = True
            self._stream_session = True
            lines = body
            if self._op_id is not None:
                index = body.index("        _streams[_key] = _query") + 1
                lines = [*body[:index], *registry_stream(self._op_id, "        "), *body[index:]]
            return self._stream_code(lines, nonce)

        result = self._execute(
            build,
            lambda text, nonce: validate_result(
                "start", self._stream_decode(text, nonce), query_name=plan.query_name,
            ),
            write=True, journal="stream_start",
            capabilities=(
                ("streaming", "python_udfs") if plan.runtime_compatibility else ("streaming",)
            ),
        )
        if result["ok"]:
            self._stream_runs.add((result["id"], result["run_id"]))
            return result["id"], result["run_id"], result["name"]
        raise self._stream_rejection(result)

    @staticmethod
    def _stream_rejection(result: dict[str, Any]) -> FabricSparkError:
        """Translate a typed rejection; no query run was started or registered."""
        marker = result["marker"]
        if marker == STREAMING_START_REJECTED:
            kind = exception_name(result["error"]) or "Exception"
            found = condition(result["condition"])
            tag = f" [{found}]" if found else ""
            return FabricRemoteError(
                f"The streaming query was not started; Spark rejected it at start "
                f"({kind}){tag}. Check the output mode, aggregation, watermark and query "
                "name against the plan; a toTable target may already have been created. "
                "See the Fabric Spark driver logs for full diagnostics."
            )
        if marker in PYTHON_CONTROLLED_ERRORS:
            return FabricPythonError(
                f"{PYTHON_CONTROLLED_ERRORS[marker]} No streaming query was started."
            )
        if marker in STREAMING_PYTHON_ERRORS:
            return FabricPythonError(STREAMING_PYTHON_ERRORS[marker])
        if marker in STREAMING_REJECTIONS:
            return FabricRemoteError(
                f"The streaming query was not started. {STREAMING_REJECTIONS[marker]}"
            )
        state = condition(result["condition"])
        name = exception_name(result["error"])
        if state in _ANALYSIS_ERRORS:
            return FabricRemoteAnalysisError(
                state, f"{_ANALYSIS_ERRORS[state]} The streaming query was not started.",
                terminal=True,
            )
        detail = f" ({name})" if name in _REMOTE_ERROR_SUMMARIES else ""
        summary = f" {_REMOTE_ERROR_SUMMARIES[name]}" if name in _REMOTE_ERROR_SUMMARIES else ""
        tag = f" [{state}]" if state else ""
        return FabricRemoteError(
            f"The streaming query was not started; remote preparation failed{detail}{tag}."
            f"{summary} See the Fabric Spark driver logs for full diagnostics."
        )

    def stream_command(self, command: StreamCommand) -> dict[str, Any]:
        """Run one owned query/manager control statement; query failures are typed data."""
        if not isinstance(command, StreamCommand):
            raise ValueError("Expected a validated streaming command.")
        self._streaming_guard()
        if command.query is not None and command.query not in self._stream_runs:
            raise UnsupportedOperationError("Unknown streaming query handle for this session.")
        body = command_body(command, self._config.max_result_bytes)
        mutation = command.operation in {"stop", "reset_terminated"}

        def build(nonce: str) -> str:
            lines = body
            if self._op_id is not None and command.operation == "stop":
                lines = [*body, *registry_stream_stopped(command.query)]
            return self._stream_code(lines, nonce)

        result = self._execute(
            build,
            lambda text, nonce: validate_result(
                command.operation, self._stream_decode(text, nonce),
            ),
            journal="stream_control" if mutation else "read",
        )
        # Translated outside _execute: query failures never poison this client.
        if result["ok"]:
            if "queries" in result:
                result["queries"] = [
                    item for item in result["queries"]
                    if (item[0], item[1]) in self._stream_runs
                ]
            if result.get("failed"):
                result["error_class"] = condition(result["error_class"])
                result["cause"] = condition(result["cause"])
            return result
        if result.get("failed"):
            raise FabricStreamingQueryError(
                condition(result["error_class"]), condition(result["cause"]),
            )
        if result.get("too_large"):
            raise FabricResultError(
                "The streaming result exceeds max_result_bytes; no result was returned."
            )
        raise FabricResultError("The owned streaming query is not registered remotely.")

    def _pipelines_guard(self) -> None:
        if not self._config.allow_pipelines:
            raise UnsupportedOperationError(
                "Spark Declarative Pipelines require allow_pipelines=True."
            )
        if self._config.high_concurrency:
            raise UnsupportedOperationError(
                "Spark Declarative Pipelines are unsupported in high-concurrency sessions."
            )

    def start_pipeline(self, plan: CompiledPipelineRun) -> dict[str, Any]:
        """Register and start one pipeline run once; an unconfirmed start is never retried."""
        if not isinstance(plan, CompiledPipelineRun):
            raise ValueError("Expected a compiled pipeline run.")
        self._pipelines_guard()
        body = start_body(plan, self._config.max_result_bytes)

        def build(nonce: str) -> str:
            # The graph execution outlives this statement; never offer the session for reuse.
            self._state_touched = True
            return self._stream_code(body, nonce)

        result = self._execute(
            build, lambda text, nonce: validate_start(self._stream_decode(text, nonce)),
            write=True,
        )
        if result["ok"]:
            self._pipeline_runs.add(result["run"])
            return result
        # Translated outside _execute: a rejected registration never poisons this client.
        raise start_rejection(result)

    def pipeline_command(self, command: PipelineControl) -> dict[str, Any]:
        """Poll or stop one owned run; run failures are typed data, not client failures."""
        if not isinstance(command, PipelineControl):
            raise ValueError("Expected a validated pipeline control.")
        self._pipelines_guard()
        if command.run not in self._pipeline_runs:
            raise UnsupportedOperationError("Unknown pipeline run for this session.")
        body = control_body(command, self._config.max_result_bytes)
        if command.operation == "poll":
            full = self._config.pipeline_error_detail == "full"
            result = self._execute(
                lambda nonce: self._stream_code(body, nonce),
                lambda text, nonce: validate_poll(
                    self._stream_decode(text, nonce), command.cursor, full=full,
                ),
            )
            if result["done"]:
                self._pipeline_runs.discard(command.run)
            return result
        result = self._execute(
            lambda nonce: self._stream_code(body, nonce),
            lambda text, nonce: validate_stop(self._stream_decode(text, nonce)),
            write=True,
        )
        if result["stopped"]:
            self._pipeline_runs.discard(command.run)
        return result

    def _stop_owned_pipelines(self) -> None:
        """Stop owned active pipeline runs in-band; only called on a healthy, idle client."""
        path = f"/sessions/{self._session_id}"
        nonce = uuid4().hex
        wait_ms = max(1, min(60_000, int(self._config.request_timeout * 500)))
        code = self._stream_code(
            control_body(PipelineControl("stop", "*", 0, wait_ms), self._config.max_result_bytes),
            nonce,
        )
        deadline = time.monotonic() + self._config.request_timeout
        response = self._request(
            "POST", f"{path}/statements", deadline, {"kind": "pyspark", "code": code}, cleanup=True,
        )
        statement_id = self._identifier(response.get("id"))
        result = self._wait_statement(
            f"{path}/statements/{statement_id}", deadline, nonce,
            lambda text, nonce: validate_stop(self._stream_decode(text, nonce)),
            cleanup=True,
        )
        if not result["stopped"]:
            raise FabricResultError("Owned pipeline shutdown was not acknowledged.")
        self._pipeline_runs.clear()

    def _stream_code(self, body: list[str], nonce: str) -> str:
        """Wrap streaming statements; one write keeps the result envelope contiguous."""
        lines = [
            "def _fabric_operation():",
            "    import base64",
            "    import json",
            "    import sys",
            "    from pyspark.errors import (",
            "        StreamingQueryException as _FabricStreamingQueryException,",
            "    )",
            "    _streams = globals().setdefault('_fabric_streams', {})",
        ]
        lines.extend(
            f"    {line}" for statement in (*STREAM_HELPERS, *body)
            for line in statement.splitlines()
        )
        lines.extend([
            "    data = json.dumps(_result, separators=(',', ':')).encode('utf-8')",
            f"    if len(data) > {self._config.max_result_bytes}:",
            "        raise ValueError('Fabric result exceeds the configured byte limit')",
            "    sys.stdout.write(",
            f"        'FABRIC_STREAM_BEGIN_{nonce}\\n' + base64.b64encode(data).decode('ascii')",
            f"        + '\\nFABRIC_STREAM_END_{nonce}\\n'",
            "    )",
            "    sys.stdout.flush()",
            "_fabric_operation()",
            "del _fabric_operation",
        ])
        return "\n".join(lines)

    def _stream_decode(self, text: Any, nonce: str) -> Any:
        """Extract one nonce envelope; concurrent callback output may surround it."""
        if not isinstance(text, str):
            raise FabricResultError("The remote streaming payload is not text.")
        begin, end = f"FABRIC_STREAM_BEGIN_{nonce}\n", f"\nFABRIC_STREAM_END_{nonce}"
        if text.count(begin) != 1 or text.count(end) != 1:
            raise FabricResultError("The remote streaming envelope is incomplete or invalid.")
        start, stop = text.index(begin) + len(begin), text.index(end)
        if stop < start or text[stop + len(end):stop + len(end) + 1] not in {"", "\n"}:
            raise FabricResultError("The remote streaming envelope is incomplete or invalid.")
        return load_json(self._decode(
            begin + text[start:stop] + end, nonce, "STREAM", self._config.max_result_bytes,
        ))

    def _stop_owned_streams(self) -> None:
        """Stop owned active runs in-band; only called on a healthy, idle client."""
        path = f"/sessions/{self._session_id}"
        nonce = uuid4().hex
        body = command_body(StreamCommand("stop_all"), self._config.max_result_bytes)
        if self._store is not None:
            body = [*body, *registry_stream_stopped(None)]
        code = self._stream_code(body, nonce)
        deadline = time.monotonic() + self._config.request_timeout
        response = self._request(
            "POST", f"{path}/statements", deadline, {"kind": "pyspark", "code": code}, cleanup=True,
        )
        statement_id = self._identifier(response.get("id"))
        result = self._wait_statement(
            f"{path}/statements/{statement_id}", deadline, nonce,
            lambda text, nonce: validate_result("stop_all", self._stream_decode(text, nonce)),
            cleanup=True,
        )
        if result != {"ok": True}:
            raise FabricResultError("Owned streaming query shutdown was not acknowledged.")
        self._stream_runs.clear()

    def parse_ddl(self, ddl: str) -> DataType:
        if not isinstance(ddl, str) or not ddl.strip() or len(ddl.encode("utf-8")) > 256_000:
            raise FabricResultError("Supply a non-empty schema DDL within the 256 KB limit.")

        def decode(text: Any, nonce: str) -> DataType:
            data_type = load_json(
                self._decode(text, nonce, "SCHEMA", self._config.max_result_bytes)
            )
            wrapper = {
                "type": "struct", "fields": [
                    {"name": "value", "type": data_type, "nullable": True, "metadata": {}},
                ],
            }
            return parse_schema(json.dumps(wrapper)).fields[0].dataType

        return self._execute(
            lambda nonce: self._operation_code(None, [
                "from pyspark.sql.types import _parse_datatype_string",
                f"text = _parse_datatype_string({ddl!r}).json()",
            ], nonce, "SCHEMA"),
            decode,
        )

    def analyze_dataframe(
        self, plan: DataFramePreview, kind: str, mode: str = "simple",
        *, level: int | None = None,
    ) -> str:
        """Return bounded classic Spark analysis without materializing rows."""
        self._validate_plan(plan)
        if level is not None and (
            kind != "tree_string" or type(level) is not int or not 0 <= level <= 2**31 - 1
        ):
            raise ValueError("Schema tree level must be a nonnegative 32-bit integer.")
        expressions = {
            "schema": "df.schema.json()",
            "tree_string": f"df._jdf.schema().treeString({'' if level is None else level})",
            "is_local": "json.dumps(df.isLocal())",
            "is_streaming": "json.dumps(df.isStreaming)",
            "input_files": "json.dumps(df.inputFiles())",
            "spark_version": "spark.version",
            "explain": (
                "spark._jvm.PythonSQLUtils.explainString"
                f"(df._jdf.queryExecution(), {mode!r})"
            ),
        }
        if kind not in expressions:
            raise ValueError("Unsupported DataFrame analysis kind.")
        if mode not in {"simple", "extended", "codegen", "cost", "formatted"}:
            raise ValueError("Unsupported DataFrame explain mode.")

        def decode(text: Any, nonce: str) -> str:
            value = self._decode(text, nonce, "ANALYZE", self._config.max_result_bytes)
            if kind == "schema":
                parse_schema(value)
            elif kind in {"is_local", "is_streaming"}:
                if type(load_json(value)) is not bool:
                    raise FabricResultError("The remote analysis did not return a boolean.")
            elif kind == "input_files":
                files = load_json(value)
                if not isinstance(files, list) or any(not isinstance(f, str) for f in files):
                    raise FabricResultError("The remote analysis did not return file names.")
            return value

        return self._execute(
            lambda nonce: self._operation_code(
                plan, [f"text = {expressions[kind]}"], nonce, "ANALYZE",
            ),
            decode, capabilities=self._python_backed(plan),
        )

    def get_configs(
        self, items: tuple[tuple[str, str | None], ...],
        *, use_defaults: bool = False,
    ) -> tuple[str | None, ...]:
        """Read effective remote configs, or explicit GetWithDefault fallbacks.

        Omitting Spark's default argument preserves registered SQLConf defaults.
        Explicit None is passed only when use_defaults is true.
        """
        if (
            type(use_defaults) is not bool
            or not isinstance(items, tuple) or len(items) > 64
            or any(
                not isinstance(item, tuple) or len(item) != 2
                or not isinstance(item[0], str) or not item[0]
                or (item[1] is not None and not isinstance(item[1], str))
                for item in items
            )
        ):
            raise ValueError("Invalid runtime configuration read.")
        if len(repr(items).encode("utf-8")) > _MAX_QUERY_BYTES:
            raise ValueError("Runtime configuration request exceeds the size limit.")

        def decode(text: Any, nonce: str) -> tuple[str | None, ...]:
            values = load_json(
                self._decode(text, nonce, "CONFIG", self._config.max_result_bytes)
            )
            if (
                not isinstance(values, list) or len(values) != len(items)
                or any(value is not None and not isinstance(value, str) for value in values)
            ):
                raise FabricResultError("The remote configuration response is invalid.")
            return tuple(values)

        getter = "spark.conf.get(k, v)" if use_defaults else "spark.conf.get(k)"
        return self._execute(
            lambda nonce: self._operation_code(
                None,
                [f"text = json.dumps([{getter} for k, v in {items!r}])"],
                nonce, "CONFIG",
            ),
            decode,
        )

    def update_configs(self, items: tuple[tuple[str, str | None], ...]) -> None:
        from .runtime_config import UNREGISTERED_SQL_CONFIG_KEYS, validate_config_updates

        validate_config_updates(items)

        def decode(text: Any, nonce: str) -> None:
            if self._decode(text, nonce, "CONFIG_WRITE", self._config.max_result_bytes) != "{}":
                raise FabricResultError("The configuration acknowledgement is invalid.")

        self._execute(
            lambda nonce: self._operation_code(
                None, ["text = '{}'"], nonce, "CONFIG_WRITE",
                statements=(
                    f"_updates = {items!r}",
                    f"_unregistered = {tuple(sorted(UNREGISTERED_SQL_CONFIG_KEYS))!r}",
                    "for key, value in _updates:\n"
                    "    if key not in _unregistered and not spark.conf.isModifiable(key):\n"
                    "        raise ValueError('Spark SQL setting is not modifiable')",
                    "for key, value in _updates:\n"
                    "    if value is None:\n"
                    "        spark.conf.unset(key)\n"
                    "    else:\n"
                    "        spark.conf.set(key, value)",
                ),
                apply_default_schema=False,
            ),
            decode, write=True, journal="write",
        )

    def modifiable_configs(self, keys: tuple[str, ...]) -> tuple[str, ...]:
        from .runtime_config import validate_config_updates

        validate_config_updates(tuple((key, None) for key in keys))

        def decode(text: Any, nonce: str) -> tuple[str, ...]:
            values = load_json(
                self._decode(text, nonce, "CONFIG", self._config.max_result_bytes),
            )
            if (
                not isinstance(values, list) or len(values) != len(keys)
                or any(type(value) is not bool for value in values)
            ):
                raise FabricResultError("The configuration modifiability response is invalid.")
            return tuple("true" if value else "false" for value in values)

        return self._execute(
            lambda nonce: self._operation_code(
                None, [f"text = json.dumps([spark.conf.isModifiable(k) for k in {keys!r}])"],
                nonce, "CONFIG",
            ),
            decode,
        )

    @staticmethod
    def _validate_plan(plan: DataFramePreview) -> None:
        if not isinstance(plan, DataFramePreview):
            raise ValueError("Expected a compiled DataFrame plan.")

    def remote_state(
        self, action: str, obj: RemoteObject, plan: DataFramePreview | None = None, *,
        level: tuple[bool, bool, bool, bool, int] | None = None,
        blocking: bool = False, local: bool = False, eager: bool = True,
    ) -> tuple[bool, bool, bool, bool, int] | None:
        """Mutate only a generated, application-owned DataFrame variable."""
        if not re.fullmatch(r"_fabric_owned_[0-9a-f]{32}", obj.variable):
            raise ValueError("Invalid owned remote variable.")
        if action not in {"persist", "unpersist", "storage", "checkpoint", "remove"}:
            raise ValueError("Invalid remote-state operation.")
        if self._config.high_concurrency and action in {"persist", "unpersist", "storage"}:
            raise UnsupportedOperationError("Cache operations are classic-session-only.")
        if action == "checkpoint" and not local:
            if self._config.checkpoint_storage_root is None:
                raise ValueError("Durable checkpoint requires checkpoint_storage_root.")
            if self._config.high_concurrency:
                raise ValueError(
                    "Durable checkpoint cannot mutate a shared HC checkpoint directory."
                )
        existing = obj.handle in self._owned_objects
        if action in {"persist", "checkpoint"}:
            if plan is None:
                raise ValueError("A compiled input is required.")
            self._validate_plan(plan)
        target = f"globals()[{obj.variable!r}]"
        body = ["from pyspark import StorageLevel"]
        if action == "persist":
            if not existing:
                body.append(f"{target} = df")
            body.append(f"{target}.persist(StorageLevel(*{level!r}))")
        elif action == "checkpoint":
            if local:
                argument = "" if level is None else f", storageLevel=StorageLevel(*{level!r})"
                body.append(f"{target} = df.localCheckpoint(eager={eager!r}{argument})")
                body.append(
                    f"globals()[{(obj.variable + '_checkpoint_rdd')!r}]"
                    f" = {target}._jdf.logicalPlan().rdd()"
                )
            else:
                assert self._config.checkpoint_storage_root is not None
                root = f"{self._config.checkpoint_storage_root.rstrip('/')}/{obj.handle}"
                body.extend([
                    "_sc = spark.sparkContext",
                    "_prior = _sc._jsc.sc().checkpointDir()",
                    "try:",
                    f"    _sc.setCheckpointDir({root!r})",
                    f"    {target} = df.checkpoint(eager={eager!r})",
                    "finally:",
                    "    getattr(_sc._jsc.sc(), 'checkpointDir_$eq')(_prior)",
                ])
        elif action in {"unpersist", "remove"}:
            # Checkpoint parents may still back another owned checkpoint or a view.
            # Retire their public handle now; free the backing RDD only at session close.
            if action != "remove" or not obj.checkpoint:
                body.append(f"{target}.unpersist(blocking={blocking!r})")
                if action == "remove":
                    body.append(f"del globals()[{obj.variable!r}]")
        if action == "storage":
            body.extend([
                f"_level = {target}.storageLevel",
                "text = json.dumps([_level.useDisk, _level.useMemory, _level.useOffHeap,",
                "                   _level.deserialized, _level.replication])",
            ])
        else:
            body.append("text = '{}'")

        def decode(text: Any, nonce: str) -> tuple[bool, bool, bool, bool, int] | None:
            value = load_json(self._decode(text, nonce, "STATE", self._config.max_result_bytes))
            if action != "storage":
                if value != {}:
                    raise FabricResultError("Invalid remote-state acknowledgement.")
                if action == "remove" and not obj.checkpoint:
                    self._owned_objects.pop(obj.handle, None)
                return None
            if (
                not isinstance(value, list) or len(value) != 5
                or any(type(v) is not bool for v in value[:4])
                or type(value[4]) is not int or not 1 <= value[4] <= 3
            ):
                raise FabricResultError("Invalid remote storage level.")
            return value[0], value[1], value[2], value[3], value[4]

        def build(nonce: str) -> str:
            if action in {"persist", "checkpoint"}:
                self._owned_objects[obj.handle] = obj
                self._state_touched = True
            lines = body
            if self._op_id is not None and action in {"persist", "checkpoint"}:
                lines = [
                    *body[:-1],
                    *registry_object(
                        self._op_id, obj.variable, action == "checkpoint",
                        action == "checkpoint" and local,
                    ),
                    body[-1],
                ]
            elif self._op_id is not None and action == "remove" and not obj.checkpoint:
                lines = [*body[:-1], *registry_object_removed(obj.variable), body[-1]]
            return self._operation_code(plan, lines, nonce, "STATE")

        return self._execute(
            build, decode, write=action != "storage",
            journal="read" if action == "storage" else "cache",
            capabilities=self._python_backed(plan),
        )

    def _cleanup_owned(self) -> None:
        if not self._owned_objects and not self._owned_functions:
            return
        if self._failed or self._uncertain:
            raise FabricUnknownOutcomeError(
                "Owned state cleanup cannot safely run after an unconfirmed or failed operation."
            )
        path = (
            self._hc_allocation.execution.path
            if self._hc_allocation is not None and self._hc_allocation.execution is not None
            else f"/sessions/{self._session_id}"
        )
        nonce = uuid4().hex
        names = tuple(
            (obj.variable, obj.local_checkpoint) for obj in self._owned_objects.values()
        )
        code = self._operation_code(None, [
            f"for name, local in {names!r}:",
            "    if name in globals():",
            "        globals()[name].unpersist(blocking=True)",
            "        if local:",
            "            globals()[name + '_checkpoint_rdd'].unpersist(True)",
            "            del globals()[name + '_checkpoint_rdd']",
            "        del globals()[name]",
            f"for name in {tuple(sorted(self._owned_functions))!r}:",
            "    spark.sql('DROP TEMPORARY FUNCTION IF EXISTS `' + name + '`').collect()",
            *(registry_cleared() if self._store is not None else ()),
            "text = '{}'",
        ], nonce, "STATE")
        deadline = time.monotonic() + self._config.request_timeout
        response = self._request(
            "POST", f"{path}/statements", deadline, {"kind": "pyspark", "code": code}, cleanup=True,
        )
        statement_id = self._identifier(response.get("id"))
        text = self._wait_statement(
            f"{path}/statements/{statement_id}", deadline, nonce,
            lambda text, nonce: self._decode(text, nonce, "STATE"), cleanup=True,
        )
        if text != "{}":
            raise FabricResultError("Owned remote-object cleanup was not acknowledged.")
        self._owned_objects.clear()
        self._owned_functions.clear()

    def _execute(
        self, build: Callable[[str], str], decode: Callable[[Any, str], _T],
        *, sql: str | None = None, write: bool = False, journal: str = "read",
        capabilities: tuple[str, ...] = (),
    ) -> _T:
        wait = self._config.session_timeout + self._config.execution_timeout
        if not self._lock.acquire(timeout=wait):
            raise FabricTimeoutError("Timed out waiting for another Livy operation to finish.")
        submitted = False
        operation: Operation | None = None
        finished = False
        try:
            if self._closed:
                raise FabricLivyError("The Livy client is closed.")
            if self._closing.is_set():
                raise FabricLivyError("The Livy client is closing.")
            if self._keepalive_error is not None:
                raise self._keepalive_error
            if self._fenced:
                raise FabricUnknownOutcomeError(_FENCED)
            if self._uncertain:
                raise FabricUnknownOutcomeError(
                    "A prior operation has an unknown outcome; close this client."
                )
            if self._failed:
                raise FabricLivyError("A prior operation failed; close this client.")
            try:
                session_deadline = time.monotonic() + self._config.session_timeout
                session_path = (
                    self._prepare_recovery_session(session_deadline)
                    if self._recovery_pending else self._prepare_session(session_deadline)
                )
                nonce = uuid4().hex
                self._op_id = str(uuid4()) if self._store is not None else None
                code = build(nonce)
                self._adapter_log.livy_code(code, sql=sql)
                deadline = time.monotonic() + self._config.execution_timeout
                if self._op_id is not None:
                    # Fail closed: an operation that cannot be journaled is never submitted.
                    operation = self._journal_start(self._op_id, nonce, journal, capabilities)
                statement = self._request(
                    "POST", f"{session_path}/statements", deadline,
                    {"kind": "pyspark", "code": code},
                )
                submitted = True
                statement_id = self._identifier(statement.get("id"))
                if operation is not None:
                    operation = replace(
                        operation,
                        statement_id=int(statement_id) if statement_id.isdigit() else None,
                    )
                    self._persist_quietly(in_flight=operation)
                path = f"{session_path}/statements/{statement_id}"
                if self._config.high_concurrency:
                    self._hc_statement_path = path
                result = self._wait_statement(path, deadline, nonce, decode)
                self._successful_preview = True
                if operation is not None:
                    self._persist_quietly(
                        in_flight=None,
                        last_disposition=Disposition(operation.op_id, operation.kind, "succeeded"),
                    )
                finished = True
                return result
            except FabricReattachError:
                # Only a local journal write raises this; nothing was submitted.
                raise
            except (FabricTimeoutError, FabricUnknownOutcomeError):
                self._uncertain = True
                if write and submitted:
                    raise FabricUnknownOutcomeError(
                        "The write outcome could not be confirmed. Data may have changed; "
                        "check the destination before retrying."
                    ) from None
                raise
            except (KeyboardInterrupt, SystemExit):
                self._uncertain = True
                raise
            except FabricSparkError as error:
                if (
                    isinstance(error, FabricResultLimitError)
                    and submitted and not write and not self._uncertain
                ):
                    raise
                if (
                    isinstance(error, FabricRemoteAnalysisError) and error.terminal
                    and submitted and not write and not self._uncertain
                    and not self._config.allow_python_udfs and not self._state_touched
                ):
                    self._recovery_pending = True
                    self._had_analysis_error = True
                    raise
                self._failed = True
                if write and submitted:
                    if isinstance(error, FabricPythonError):
                        raise FabricPythonError(
                            f"{error} Remote state may have changed; close this client "
                            "before retrying."
                        ) from None
                    if self._uncertain or isinstance(error, FabricResultError):
                        self._uncertain = True
                        raise FabricUnknownOutcomeError(
                            "The write outcome could not be confirmed. Data may have changed; "
                            "check the destination before retrying."
                        ) from None
                    raise FabricLivyError(
                        ("The remote Spark write failed. " + (
                            f"{error} " if isinstance(error, FabricRemoteError) else ""
                        )) + "Data may have changed; "
                        "check the destination before retrying."
                    ) from None
                raise
        finally:
            if operation is not None and not finished:
                self._journal_unfinished(operation)
            self._op_id = None
            self._last_activity = time.monotonic()
            self._lock.release()

    def _prepare_recovery_session(self, deadline: float) -> str:
        allocation = self._hc_allocation
        if allocation is not None and allocation.execution is not None:
            execution = allocation.execution
            response = self._request("GET", allocation.path, deadline)
            state = response.get("state")
            if (
                not isinstance(state, str) or state.casefold() != "idle"
                or self._hc_identifier(response.get("id")) != allocation.id
                or self._hc_identifier(response.get("sessionId")) != execution.session_id
                or self._hc_identifier(response.get("replId")) != execution.repl_id
            ):
                raise FabricLivyError("The owned HC execution is not usable for recovery.")
            path = execution.path
        elif self._session_id is not None:
            path = f"/sessions/{self._session_id}"
            self._wait_idle(path, deadline)
        else:
            raise FabricLivyError("No owned Livy session is available for recovery.")
        self._recovery_pending = False
        return path

    def _prepare_session(self, deadline: float) -> str:
        if self._tracked and self._session_id is None and self._hc_allocation is None:
            # Tracked sessions are attached or created eagerly; never lazily.
            raise FabricLivyError("The tracked Livy session is not attached.")
        if self._config.high_concurrency:
            return self._prepare_hc_session(deadline)
        if self._config.livy_session_reuse:
            if self._lease is None:
                self._reuse_key = reuse_key(self._config, self._access_token(), self._scopes)
                self._lease = SessionLease.acquire(self._reuse_key, deadline, self._closing)
            candidate = self._session_id or self._lease.read()
            if candidate is not None:
                candidate = self._identifier(candidate)
                if self._wait_reusable_idle(candidate, deadline):
                    # Removing the entry before use prevents crash/unknown-outcome recovery
                    # from silently making the same session available to the next process.
                    self._lease.discard()
                    self._session_id = candidate
                    self._adapter_log.session_reuse("reused", candidate)
                    return f"/sessions/{candidate}"
                self._adapter_log.session_reuse("expired", candidate)
                self._lease.discard()
                self._session_id = None
                self._successful_preview = False
        if self._session_id is None:
            payload: dict[str, Any] = {"kind": "pyspark", **self._session_options()}
            created = self._request("POST", "/sessions", deadline, payload)
            self._session_id = self._identifier(created.get("id"))
        path = f"/sessions/{self._session_id}"
        self._wait_idle(path, deadline)
        return path

    def _session_options(self) -> dict[str, Any]:
        if self._config.environment_id is None:
            return {}
        return {"conf": {
            "spark.fabric.environmentDetails": json.dumps({"id": self._config.environment_id})
        }}

    @staticmethod
    def _hc_identifier(value: Any) -> str:
        if isinstance(value, str):
            try:
                return str(UUID(value))
            except ValueError:
                pass
        raise FabricResultError("Fabric returned an invalid high-concurrency identifier.")

    def _prepare_hc_session(
        self, deadline: float, acquired: Callable[[str], None] | None = None,
    ) -> str:
        started = time.monotonic()
        if self._hc_allocation is None:
            payload = self._session_options()
            if self._config.session_tag is not None:
                payload["sessionTag"] = self._config.session_tag
            created = self._request("POST", "/highConcurrencySessions", deadline, payload)
            try:
                hc_id = self._hc_identifier(created.get("id"))
            except FabricResultError:
                raise FabricUnknownOutcomeError(
                    "HC acquisition was accepted without a usable identifier; "
                    "it was not retried and may require cleanup in Fabric."
                ) from None
            self._hc_allocation = _HcAllocation(hc_id)
            self._adapter_log.hc_session("acquired", hc_id)
            if acquired is not None:
                acquired(hc_id)
        allocation = self._hc_allocation
        while allocation.execution is None:
            response = self._request("GET", allocation.path, deadline)
            if self._hc_identifier(response.get("id")) != allocation.id:
                raise FabricResultError("The high-concurrency allocation identity does not match.")
            state = response.get("state")
            if not isinstance(state, str):
                raise FabricResultError("Fabric returned an invalid high-concurrency state.")
            state = state.casefold()
            if state == "idle":
                session_id, repl_id = response.get("sessionId"), response.get("replId")
                if session_id is not None and repl_id is not None:
                    allocation.execution = _HcExecution(
                        self._hc_identifier(session_id), self._hc_identifier(repl_id),
                    )
                    self._adapter_log.hc_session(
                        "ready", allocation.id,
                        livy_session_id=allocation.execution.session_id,
                        repl_id=allocation.execution.repl_id,
                        elapsed_seconds=time.monotonic() - started,
                    )
                    break
            elif state not in {"notstarted", "acquiringhighconcurrencysession", "starting"}:
                label = {"failed": "Failed", "deleting": "Deleting"}.get(state, "unrecognized")
                raise FabricLivyError(
                    "Fabric could not start your high-concurrency (HC) session "
                    f"(state: {label}). The requested Spark operation was not submitted. "
                    "Check the Fabric Monitoring hub for startup details, Spark capacity "
                    "availability, and any selected published Fabric Environment. "
                    "Close this client and create a new FabricSparkSession after resolving "
                    "the issue. No automatic retry was attempted. "
                    f"HC allocation ID: {allocation.id}."
                )
            self._pause(self._config.poll_interval, deadline)
        return allocation.execution.path

    def _wait_reusable_idle(self, session_id: str, deadline: float) -> bool:
        while True:
            try:
                response = self._request("GET", f"/sessions/{session_id}", deadline)
            except FabricLivyRequestError as error:
                if error.status_code == 404:
                    return False
                raise
            if "id" in response and self._identifier(response["id"]) != session_id:
                raise FabricResultError("The cached Livy session identity does not match.")
            if "kind" in response and response["kind"] != "pyspark":
                raise FabricResultError("The cached Livy session is not a PySpark session.")
            state = response.get("state")
            if state == "idle":
                return True
            if isinstance(state, str) and state in {
                "dead", "error", "killed", "success", "shutting_down",
            }:
                return False
            if not isinstance(state, str) or state not in {
                "not_started", "starting", "busy", "recovering",
            }:
                raise FabricResultError("Fabric returned an unknown reusable-session state.")
            self._pause(self._config.poll_interval, deadline)

    def close(self) -> None:
        """Retain a healthy reusable session, or delete the owned session, then close.

        Reuse retains only successful, certain sessions under an exclusive lease.
        A failed cleanup is reported, not retried on subsequent close calls.
        The credential belongs to the caller and is never closed here.
        """
        self._keepalive_stop.set()
        self._closing.set()
        if not self._lock.acquire(timeout=self._config.request_timeout):
            raise FabricTimeoutError("Timed out waiting to close the Livy client.")
        try:
            if self._closed:
                return
            self._closed = True
            tracked = self._store is not None and (
                self._session_id is not None or self._hc_allocation is not None
            )
            try:
                if tracked:
                    # Durably mark the slot before destroying anything; fail closed otherwise.
                    self._persist(phase="closing")
                cleanup_error: FabricSparkError | None = None
                if (
                    self._stream_runs and self._session_id is not None
                    and not self._failed and not self._uncertain and not self._fenced
                ):
                    try:
                        self._stop_owned_streams()
                    except FabricSparkError:
                        # Session deletion below still stops every query left running.
                        self._failed = True
                if (
                    self._pipeline_runs and self._session_id is not None
                    and not self._failed and not self._uncertain
                ):
                    try:
                        self._stop_owned_pipelines()
                    except FabricSparkError:
                        # Session deletion below still stops every run left active.
                        self._failed = True
                try:
                    if not self._fenced:
                        self._cleanup_owned()
                except FabricSparkError as error:
                    self._failed = True
                    cleanup_error = error
                try:
                    if self._hc_allocation is not None:
                        self._release_hc_session()
                    elif self._session_id is not None:
                        if (
                            self._lease is not None and self._successful_preview
                            and not self._failed and not self._uncertain and not self._state_touched
                            and not self._had_analysis_error
                        ):
                            try:
                                self._adapter_log.session_reuse("retained", self._session_id)
                                self._lease.save(self._session_id)
                            except FabricSparkError:
                                self._delete_session()
                                raise
                        else:
                            self._delete_session()
                except FabricSparkError as release_error:
                    if tracked:
                        # A non-attachable record lets reattach="new" retry the cleanup.
                        self._persist_quietly(phase="cleanup")
                    if cleanup_error is not None:
                        raise FabricLivyError(
                            "Both owned remote-state cleanup and session/allocation release "
                            "failed; "
                            "owned resources may remain active."
                        ) from ExceptionGroup(
                            "Remote-state cleanup and resource release failures",
                            [cleanup_error, release_error],
                        )
                    raise
                if tracked:
                    self._remove_record_quietly()
                if cleanup_error is not None:
                    raise FabricLivyError("Owned remote-object cleanup could not be confirmed.") \
                        from cleanup_error
            finally:
                try:
                    if self._sdk is not None:
                        self._sdk.close()
                    elif self._http is not None:
                        self._http.close()
                finally:
                    if self._lease is not None:
                        self._lease.close()
                    self._release_slot()
        finally:
            self._lock.release()

    def _release_hc_session(self) -> None:
        allocation = self._hc_allocation
        if allocation is None:
            return
        deadline = time.monotonic() + self._config.request_timeout
        cancel_error: FabricSparkError | None = None
        if self._hc_statement_path is not None:
            try:
                self._request(
                    "POST", f"{self._hc_statement_path}/cancel",
                    time.monotonic() + self._config.request_timeout / 2, {}, cleanup=True,
                )
            except FabricSparkError as error:
                cancel_error = error
            finally:
                self._hc_statement_path = None
        try:
            self._request("DELETE", allocation.path, deadline, cleanup=True)
        except FabricSparkError as error:
            raise FabricLivyError(
                "HC cleanup could not be confirmed; the owned allocation may remain active."
            ) from error
        self._adapter_log.hc_session("release_requested", allocation.id)
        if cancel_error is not None:
            raise FabricLivyError(
                "HC statement cancellation could not be confirmed; "
                "release of the owned allocation was requested."
            ) from cancel_error

    def _delete_session(self) -> None:
        try:
            self._request(
                "DELETE", f"/sessions/{self._session_id}",
                time.monotonic() + self._config.request_timeout, cleanup=True,
            )
        except FabricSparkError as error:
            owned = (
                f" {self._session_id} and its streaming queries" if self._stream_session else ""
            )
            raise FabricLivyError(
                f"Livy cleanup could not be confirmed ({error}); "
                f"the owned session{owned} may remain active."
            ) from error

    # Tracked sessions (reattach="auto"/"require"/"new") ----------------------------------

    @property
    def reattach_info(self) -> ReattachInfo | None:
        return self._reattach_info

    @staticmethod
    def _python_backed(plan: object) -> tuple[str, ...]:
        return (
            ("python_udfs",)
            if isinstance(plan, DataFramePreview) and plan.runtime_compatibility else ()
        )

    def _health(self) -> str:
        if self._uncertain:
            return "uncertain"
        if self._failed:
            return "failed"
        return self._restored_health if self._fenced else "ok"

    def _persist(self, **changes: Any) -> None:
        """Write the full record; on failure the in-memory record is unchanged."""
        if self._journal_frozen:
            raise FabricReattachError("closed")
        assert self._store is not None and self._record is not None
        record = self._record.updated(
            health=self._health(), selected_database=self._selected_database, **changes,
        )
        self._store.write(record)
        self._record = record

    def _persist_quietly(self, **changes: Any) -> None:
        """Never turn completed work into an error; the next full write carries this state."""
        if self._journal_frozen:
            return
        assert self._store is not None and self._record is not None
        self._record = self._record.updated(
            health=self._health(), selected_database=self._selected_database, **changes,
        )
        try:
            self._store.write(self._record)
        except FabricReattachError:
            pass

    def _remove_record_quietly(self) -> None:
        # A leftover "closing" record whose session is confirmed gone is replaced later.
        if self._store is not None:
            try:
                self._store.remove()
            except FabricReattachError:
                pass

    def _release_slot(self) -> None:
        store, self._store = self._store, None
        guard, self._guard = self._guard, None
        try:
            if store is not None:
                store.close()
        finally:
            if guard is not None:
                guard.release()

    def _journal_start(
        self, op_id: str, nonce: str, kind: str, capabilities: tuple[str, ...],
    ) -> Operation:
        assert self._record is not None
        operation = Operation(
            op_id, nonce, kind, kind not in NON_MUTATIONS, None, now_timestamp(),
        )
        # Capabilities are recorded before the statement that could depend on them.
        self._persist(
            in_flight=operation,
            python_udfs=self._record.python_udfs or "python_udfs" in capabilities,
            streaming=self._record.streaming or "streaming" in capabilities,
        )
        return operation

    def _journal_unfinished(self, operation: Operation) -> None:
        error = sys.exc_info()[1]
        if not isinstance(error, FabricSparkError):
            # An unexpected local failure after journaling has an unknown remote outcome.
            self._uncertain = True
        if self._uncertain:
            self._persist_quietly()
        else:
            self._persist_quietly(
                in_flight=None,
                last_disposition=Disposition(operation.op_id, operation.kind, "failed"),
            )

    def attach(self) -> ReattachSnapshot:
        """Eagerly attach to, or create, this slot's tracked session before any user work."""
        if not self._tracked:
            raise FabricReattachError("not_tracked")
        if not self._lock.acquire(timeout=self._config.session_timeout):
            raise FabricTimeoutError("Timed out waiting to attach the tracked session.")
        try:
            if self._closed or self._store is not None:
                raise FabricReattachError("closed")
            deadline = time.monotonic() + self._config.session_timeout
            token = self._access_token()
            key = reattach_key(self._config, token, self._scopes)
            self._identity_key = reuse_key(self._config, token, self._scopes)
            self._guard = SlotGuard(key)
            try:
                self._store, keeper = RecordStore.acquire(key, deadline, self._closing)
                try:
                    snapshot = self._attach_or_create(deadline, keeper)
                except FabricReattachError:
                    raise
                except FabricSparkError as error:
                    session_id = self._record.livy_session_id if self._record else None
                    raise FabricReattachError(
                        "remote_unverified", session_id=session_id,
                    ) from error
            except BaseException:
                # A session or allocation created here stays owned so close() can release it.
                if self._session_id is None and self._hc_allocation is None:
                    self._release_slot()
                raise
            self._uncertain = self._failed = False
            self._reattach_info = snapshot.info
            self._last_activity = time.monotonic()
            return snapshot
        finally:
            self._lock.release()

    def _attach_or_create(self, deadline: float, keeper: Keeper | None) -> ReattachSnapshot:
        assert self._store is not None
        mode = self._config.reattach
        try:
            record = self._store.read()
        except FabricReattachError:
            if mode != "new":
                raise
            return self._create(deadline, keeper, None, discarded="record_invalid")
        if record is not None and (
            record.binding != Binding.from_config(self._config) or record.kind != self._kind
        ):
            if mode != "new":
                raise FabricReattachError("binding_mismatch", session_id=record.livy_session_id)
            # An untrusted binding is never deleted; its ID is only reported.
            return self._create(
                deadline, keeper, None, discarded="binding_mismatch",
                previous_id=record.livy_session_id,
            )
        if record is None:
            if mode == "require":
                raise FabricReattachError("no_record")
            return self._create(deadline, keeper, None)
        # Persists during attach must preserve the record's health and namespace selection.
        self._record = record
        self._selected_database = record.selected_database
        self._restored_health = record.health
        self._fenced = record.previous is not None or record.health != "ok"
        if record.phase == "creating":
            # HC allocations cannot be listed (HTTP 405), so a lost reply is never found.
            found = None if record.kind == "hc" else self._find_by_name(
                record.session_name, deadline,
            )
            if found is None:
                # Fabric lists a new session only after a delay, so absence is never proof.
                if mode != "new":
                    raise FabricReattachError("creation_unresolved")
                return self._create(deadline, keeper, record, discarded="creation_unresolved")
            self._persist(phase="created", livy_session_id=found)
            record = self._record
        session_id = record.livy_session_id
        assert session_id is not None
        if record.kind == "hc" and self._sdk is not None:
            self._sdk._hc_id = session_id
        response = self._resource_state(record, deadline)
        if response is None:
            if mode == "require":
                raise FabricReattachError("session_gone", session_id=session_id)
            closed = record.phase in {"closing", "cleanup"}
            if mode == "auto" and not closed and not record.clean:
                raise FabricReattachError("session_gone_unresolved", session_id=session_id)
            return self._create(
                deadline, keeper, record,
                discarded="previous_closed" if closed else "session_gone",
                previous_id=session_id, previous_operation=self._unresolved(record),
            )
        if not self._resource_binding_ok(response, record):
            if mode != "new":
                raise FabricReattachError("binding_unverified", session_id=session_id)
            return self._create(
                deadline, keeper, record, discarded="binding_unverified",
                previous_id=session_id,
            )
        if mode == "new":
            # Waiting for a busy previous session has its own bounded budget, and the
            # replacement then gets a full session_timeout of its own.
            discarded, previous_operation = self._abandon(
                record, time.monotonic() + self._config.request_timeout,
            )
            return self._create(
                time.monotonic() + self._config.session_timeout, keeper, record,
                discarded=discarded, previous_id=session_id,
                previous_operation=previous_operation,
            )
        if record.phase in {"closing", "cleanup"}:
            raise FabricReattachError("cleanup_pending", session_id=session_id)
        return self._attach_existing(session_id, deadline, keeper)

    @property
    def _kind(self) -> str:
        return "hc" if self._config.high_concurrency else "classic"

    def _resource_state(self, record: Record, deadline: float) -> dict[str, Any] | None:
        """The live session or HC allocation, or None only when confirmed gone."""
        assert record.livy_session_id is not None
        if record.kind != "hc":
            return self._session_state(record.livy_session_id, deadline)
        while True:
            try:
                response = self._request(
                    "GET", f"/highConcurrencySessions/{record.livy_session_id}", deadline,
                )
            except FabricLivyRequestError as error:
                if error.status_code == 404:
                    return None
                raise
            state = response.get("state")
            folded = state.casefold() if isinstance(state, str) else None
            if folded in _HC_GONE_STATES:
                return None
            if folded in _HC_LIVE_STATES:
                return response
            raise FabricResultError("Fabric returned an unknown high-concurrency state.")

    def _resource_binding_ok(self, response: dict[str, Any], record: Record) -> bool:
        """HC: the same allocation and, once known, the same shared session and REPL.

        ``session_tag`` is a packing hint and never an identity binding.
        """
        if record.kind != "hc":
            return self._binding_ok(response, record)
        try:
            if self._hc_identifier(response.get("id")) != record.livy_session_id:
                return False
            if record.hc is not None and str(response.get("state")).casefold() == "idle":
                return (
                    self._hc_identifier(response.get("sessionId")) == record.hc.session_id
                    and self._hc_identifier(response.get("replId")) == record.hc.repl_id
                )
        except FabricResultError:
            return False
        return True

    def _resource_ready(self, record: Record, deadline: float) -> tuple[Record, str]:
        """Wait for an idle session or REPL, verify its binding and return its path."""
        allocation_id = record.livy_session_id
        assert allocation_id is not None
        if record.kind != "hc":
            path = f"/sessions/{allocation_id}"
            if not self._binding_ok(self._wait_idle_response(path, deadline), record):
                raise FabricReattachError("binding_unverified", session_id=allocation_id)
            return record, path
        while True:
            response = self._resource_state(record, deadline)
            if response is None:
                raise FabricLivyError("The owned HC allocation is not usable.")
            if not self._resource_binding_ok(response, record):
                raise FabricReattachError("binding_unverified", session_id=allocation_id)
            session, repl = response.get("sessionId"), response.get("replId")
            if (
                str(response.get("state")).casefold() == "idle"
                and session is not None and repl is not None
            ):
                ids = HcIds(self._hc_identifier(session), self._hc_identifier(repl))
                if record.hc is None:
                    self._persist(hc=ids)
                    record = self._record or record
                # Routing only: ownership (_hc_allocation) is taken after verification.
                if self._sdk is not None:
                    self._sdk._hc_id = allocation_id
                return record, _HcExecution(ids.session_id, ids.repl_id).path
            self._pause(self._config.poll_interval, deadline)

    def _delete_resource(self, record: Record) -> None:
        resource = "highConcurrencySessions" if record.kind == "hc" else "sessions"
        # HC deletion releases only this allocation; the shared session is never touched.
        self._request(
            "DELETE", f"/{resource}/{record.livy_session_id}",
            time.monotonic() + self._config.request_timeout, cleanup=True,
        )

    @staticmethod
    def _unresolved(record: Record) -> PreviousOperation | None:
        operation = record.in_flight
        if operation is not None and operation.kind not in {"verify", "keepalive"}:
            return PreviousOperation(operation.kind, "unknown")
        if record.previous is not None and record.previous.outcome is not None:
            return PreviousOperation(record.previous.kind, record.previous.outcome)
        return None

    def _info(
        self, keeper: Keeper | None, previous: Record | None, **values: Any,
    ) -> ReattachInfo:
        if keeper is None and previous is not None:
            keeper = previous.keeper
        return ReattachInfo(
            mode=self._config.reattach, keepalive_interval=self._config.keepalive_interval,
            keeper_deadline=keeper.deadline if keeper is not None else None,
            keeper_exit=previous.keeper_exit if previous is not None else None,
            **values,
        )

    def _session_state(self, session_id: str, deadline: float) -> dict[str, Any] | None:
        """Return the live session, or None only when it is confirmed gone."""
        while True:
            try:
                response = self._request("GET", f"/sessions/{session_id}", deadline)
            except FabricLivyRequestError as error:
                if error.status_code == 404:
                    return None
                raise
            state = response.get("state")
            if isinstance(state, str) and state in _GONE_STATES:
                return None
            if isinstance(state, str) and state in _LIVE_STATES:
                return response
            if state != "shutting_down":
                raise FabricResultError("Fabric returned an unknown session state.")
            self._pause(self._config.poll_interval, deadline)

    def _binding_ok(self, response: dict[str, Any], record: Record) -> bool:
        """Same ID, a PySpark session and, when Fabric returns one, the creation name."""
        if "id" in response:
            try:
                if self._identifier(response["id"]) != record.livy_session_id:
                    return False
            except FabricUnknownOutcomeError:
                return False
        if "kind" in response and response["kind"] != "pyspark":
            return False
        name = response.get("name")
        return name is None or name == record.session_name

    def _wait_idle_response(self, path: str, deadline: float) -> dict[str, Any]:
        while True:
            response = self._request("GET", path, deadline)
            state = response.get("state")
            if state == "idle":
                return response
            if not isinstance(state, str) or state not in {
                "not_started", "starting", "busy", "recovering",
            }:
                raise FabricLivyError("The owned Livy session is not usable.")
            self._pause(self._config.poll_interval, deadline)

    def _find_by_name(self, name: str, deadline: float) -> str | None:
        """Recover a lost creation reply by its unique name; ambiguity fails closed."""
        matches: set[str] = set()
        for page in range(_MAX_LIST_PAGES):
            try:
                response = self._request(
                    "GET", f"/sessions?$top={_LIST_PAGE}&$skip={page * _LIST_PAGE}", deadline,
                )
            except FabricAuthenticationError:
                raise
            except FabricSparkError:
                raise FabricReattachError("creation_unresolved") from None
            items = response.get("items")
            if not isinstance(items, list):
                raise FabricReattachError("creation_unresolved")
            for item in items:
                if isinstance(item, dict) and item.get("name") == name:
                    try:
                        matches.add(self._identifier(item.get("id")))
                    except FabricUnknownOutcomeError:
                        raise FabricReattachError("creation_unresolved") from None
            if len(items) < _LIST_PAGE:
                break
        else:
            raise FabricReattachError("creation_unresolved")
        if len(matches) > 1:
            raise FabricReattachError("creation_unresolved")
        return next(iter(matches), None)

    def _run_probe(self, path: str, *, create: bool) -> Probe:
        """Journal and run the marker probe; the expected marker is compared locally."""
        assert self._record is not None
        nonce = uuid4().hex
        operation = Operation(str(uuid4()), nonce, "verify", False, None, now_timestamp())
        self._persist(in_flight=operation)
        lines = marker_probe(self._record.attachment_id if create else None)
        code = self._operation_code(None, lines, nonce, "REATTACH", apply_default_schema=False)
        deadline = time.monotonic() + self._config.execution_timeout
        statement = self._request(
            "POST", f"{path}/statements", deadline, {"kind": "pyspark", "code": code},
        )
        statement_id = self._identifier(statement.get("id"))
        if statement_id.isdigit():
            self._persist_quietly(in_flight=replace(operation, statement_id=int(statement_id)))
        try:
            value = self._wait_statement(
                f"{path}/statements/{statement_id}", deadline, nonce,
                lambda text, nonce: load_json(
                    self._decode(text, nonce, "REATTACH", self._config.max_result_bytes),
                ),
            )
        except (FabricTimeoutError, FabricUnknownOutcomeError, FabricAuthenticationError):
            raise
        except FabricLivyError:
            # The probe ran but its marker or registry is unreadable.
            self._persist_quietly(in_flight=None)
            raise FabricReattachError(
                "marker_mismatch", session_id=self._record.livy_session_id,
            ) from None
        self._persist(in_flight=None)
        return parse_probe(value, max_objects=4096, max_streams=MAX_STREAM_RUNS)

    def _create(
        self, deadline: float, keeper: Keeper | None, previous: Record | None, *,
        discarded: str | None = None, previous_id: str | None = None,
        previous_operation: PreviousOperation | None = None,
    ) -> ReattachSnapshot:
        """Create and track a new session; a failure names the previous one it replaces."""
        try:
            session_id = self._create_tracked(deadline)
            assert self._record is not None
            record, path = self._resource_ready(self._record, deadline)
            if self._run_probe(path, create=True).marker != record.attachment_id:
                raise FabricReattachError("marker_mismatch", session_id=session_id)
            self._persist(phase="ready")
        except FabricSparkError as error:
            if previous_id is None and previous_operation is None:
                raise
            if isinstance(error, FabricReattachError):
                reason, failed_id = error.reason, error.session_id
            else:
                reason = "remote_unverified"
                failed_id = self._record.livy_session_id if self._record is not None else None
            raise FabricReattachError(
                reason, session_id=failed_id, previous_livy_session_id=previous_id,
                previous_operation=previous_operation,
            ) from error
        info = self._info(
            keeper, previous, attached=False, created_new=True,
            previous_livy_session_id=previous_id, discarded_reason=discarded,
            previous_operation=previous_operation, **self._identity_info(session_id),
        )
        return ReattachSnapshot(info)

    def _create_tracked(self, deadline: float) -> str:
        """Journal the creation just before its request.

        Until the request is attempted, the slot's previous record is kept exactly as it was.
        """
        assert self._store is not None
        prior = self._store.read_bytes()
        try:
            self._remaining(deadline)
        except FabricSparkError as error:
            raise FabricReattachError("creation_not_started") from error
        self._selected_database = None
        self._restored_health = "ok"
        self._fenced = False
        self._record = Record.creating(Binding.from_config(self._config), self._kind)
        self._store.write(self._record)
        try:
            if self._config.high_concurrency:
                self._acquire_tracked_hc(deadline)
                assert self._hc_allocation is not None
                return self._hc_allocation.id
            return self._post_tracked_session(deadline)
        except FabricReattachError as error:
            if error.reason in {"creation_failed", "creation_not_started"}:
                # Nothing was created.
                try:
                    self._store.restore(prior)
                except FabricReattachError:
                    pass  # The creating record then reports an unresolved creation.
            raise

    def _post_tracked_session(self, deadline: float) -> str:
        assert self._record is not None
        payload: dict[str, Any] = {
            "kind": "pyspark", "name": self._record.session_name, **self._session_options(),
        }
        try:
            created = self._request("POST", "/sessions", deadline, payload)
        except (FabricLivyRequestError, FabricAuthenticationError) as error:
            # A definitive rejection created nothing.
            raise FabricReattachError("creation_failed") from error
        except FabricSparkError as error:
            raise FabricReattachError(self._creation_outcome(error)) from error
        try:
            session_id = self._identifier(created.get("id"))
        except FabricUnknownOutcomeError:
            raise FabricReattachError("creation_unresolved") from None
        self._session_id = session_id
        self._persist(phase="created", livy_session_id=session_id)
        return session_id

    def _creation_outcome(self, error: FabricSparkError) -> str:
        """Classify a failed creation request that was not definitively rejected.

        Both backends report any failure after the request was sent as an unknown outcome;
        only the deadline and closing checks that precede sending raise these errors.
        """
        if isinstance(error, FabricTimeoutError) or (
            type(error) is FabricLivyError and self._closing.is_set()
        ):
            return "creation_not_started"
        return "creation_unresolved"

    def _identity_info(self, resource_id: str) -> dict[str, str | None]:
        if not self._config.high_concurrency:
            return {"livy_session_id": resource_id}
        execution = self._hc_allocation.execution if self._hc_allocation else None
        return {
            "livy_session_id": execution.session_id if execution is not None else None,
            "hc_allocation_id": resource_id,
        }

    def _acquire_tracked_hc(self, deadline: float) -> None:
        """Journal the allocation ID as soon as Fabric returns it; never replay the POST."""
        def acquired(allocation_id: str) -> None:
            self._persist(phase="created", livy_session_id=allocation_id)

        try:
            self._prepare_hc_session(deadline, acquired)
        except (FabricLivyRequestError, FabricAuthenticationError) as error:
            if self._hc_allocation is None:
                # A definitive rejection acquired nothing.
                raise FabricReattachError("creation_failed") from error
            raise
        except FabricSparkError as error:
            if self._hc_allocation is None:
                raise FabricReattachError(self._creation_outcome(error)) from error
            raise

    def _abandon(
        self, record: Record, deadline: float,
    ) -> tuple[str, PreviousOperation | None]:
        """Delete the previous session or allocation only when its marker verifies.

        An unresolved operation is settled into ``previous`` before the probe journals
        its own, so a kept cleanup record still reports it.
        """
        assert self._store is not None and self._record is not None
        reported = self._unresolved(record)
        if record.kind == "hc" and record.hc is None:
            return "left_running", reported
        try:
            record, path = self._resource_ready(record, deadline)
            operation = record.in_flight
            if operation is not None:
                try:
                    outcome, _ = self._classify(operation, path, deadline)
                except FabricSparkError:
                    # The session is being abandoned: an outcome not readable now is unknown.
                    outcome = "unknown"
                if operation.kind not in {"verify", "keepalive"}:
                    reported = PreviousOperation(operation.kind, outcome)
                self._persist(**self._settled(record, operation, outcome))
            probe = self._run_probe(path, create=False)
        except FabricReattachError as error:
            if error.reason not in {"marker_mismatch", "binding_unverified"}:
                raise
            return error.reason, reported
        except FabricSparkError:
            return "left_running", reported
        if probe.marker != record.attachment_id:
            return "marker_mismatch", reported
        # Durably mark the slot before destroying anything, as close() does.
        self._persist(phase="closing")
        try:
            self._delete_resource(record)
        except FabricSparkError:
            self._persist(phase="cleanup")
            raise FabricReattachError(
                "cleanup_unconfirmed", session_id=record.livy_session_id,
                previous_operation=reported,
            ) from None
        return "abandoned", reported

    @staticmethod
    def _settled(record: Record, operation: Operation, outcome: str) -> dict[str, Any]:
        """Record changes that resolve an in-flight operation with its classified outcome."""
        changes: dict[str, Any] = {"in_flight": None}
        if outcome == "succeeded":
            changes["last_disposition"] = Disposition(operation.op_id, operation.kind, "succeeded")
        elif operation.mutation:
            if record.previous is None:
                changes["previous"] = replace(operation, outcome=outcome)
        elif outcome == "failed":
            changes["last_disposition"] = Disposition(operation.op_id, operation.kind, "failed")
        return changes

    def _classify(
        self, operation: Operation, path: str, deadline: float,
    ) -> tuple[str, tuple[str, str] | None]:
        """Classify a journaled statement without ever re-executing it."""
        if operation.statement_id is None:
            return "unknown", None
        while True:
            try:
                statement = self._request(
                    "GET", f"{path}/statements/{operation.statement_id}", deadline,
                )
            except FabricLivyRequestError as error:
                if error.status_code == 404:
                    return "unknown", None
                raise
            state = statement.get("state")
            if state in {"waiting", "running", "cancelling"}:
                self._pause(self._config.poll_interval, deadline)
                continue
            output = statement.get("output")
            status = output.get("status") if isinstance(output, dict) else None
            if state in {"error", "cancelled"} or status in {"error", "cancelled"}:
                return "failed", None
            if state != "available" or status != "ok" or any(
                container.get(key) not in (None, False)
                for container in (statement, output) if isinstance(container, dict)
                for key in ("truncated", "isTruncated")
            ):
                return "unknown", None
            assert isinstance(output, dict)
            data = output.get("data")
            text = data.get("text/plain") if isinstance(data, dict) else None
            try:
                return self._redecode(operation, text)
            except (FabricResultError, ValueError, KeyError, TypeError):
                return "unknown", None

    def _redecode(
        self, operation: Operation, text: Any,
    ) -> tuple[str, tuple[str, str] | None]:
        """Re-decode with the original nonce and the operation's strict decoder."""
        nonce = operation.nonce
        if operation.kind in {"stream_start", "stream_control"}:
            value = self._stream_decode(text, nonce)
            if not isinstance(value, dict):
                return "unknown", None
            if operation.kind == "stream_start":
                name = value.get("name")
                result = validate_result(
                    "start", value, query_name=name if isinstance(name, str) else None,
                )
                if result["ok"]:
                    return "succeeded", (result["id"], result["run_id"])
                return "failed", None
            if value.get("ok") is True:
                return "succeeded", None
            return ("failed", None) if value.get("ok") is False else ("unknown", None)
        limit = max(self._config.max_result_bytes, self._config.max_display_bytes)
        for envelope in _JOURNAL_ENVELOPES.get(operation.kind, ()):
            try:
                decoded = self._decode(text, nonce, envelope, limit)
            except FabricResultError:
                continue
            if envelope in {"WRITE", "CONFIG_WRITE", "PYTHON_REGISTER"} and decoded != "{}":
                return "unknown", None
            if envelope == "RESULT":
                decode_dataframe_result(
                    decoded, self._config.max_result_rows, self._config.max_result_bytes,
                )
            return "succeeded", None
        return "unknown", None

    def _attach_existing(
        self, session_id: str, deadline: float, keeper: Keeper | None,
    ) -> ReattachSnapshot:
        assert self._record is not None
        record = self._record
        if record.kind == "hc":
            # An HC record has REPL IDs once ready; a "created" one resolves them first.
            record, path = self._resource_ready(record, deadline)
        else:
            path = f"/sessions/{session_id}"
        previous_operation = self._unresolved(record)
        operation = record.in_flight
        if operation is not None:
            try:
                outcome, _ = self._classify(operation, path, deadline)
            except FabricTimeoutError:
                raise FabricReattachError("operation_running", session_id=session_id) from None
            if operation.kind not in {"verify", "keepalive"}:
                previous_operation = PreviousOperation(operation.kind, outcome)
            self._persist(**self._settled(record, operation, outcome))
        record, path = self._resource_ready(self._record, deadline)
        # A "created" session (ID from our own POST or a unique name match) gets its marker now.
        probe = self._run_probe(path, create=record.phase == "created")
        if probe.marker != record.attachment_id:
            raise FabricReattachError("marker_mismatch", session_id=session_id)
        functions = {name for _, name, exists in probe.functions if exists}
        streams = [stream for stream in probe.streams if stream.registered]
        # Fail closed: never silently drop state the previous client depended on.
        if (record.python_udfs or functions) and not self._config.allow_python_udfs:
            raise FabricReattachError("capability_python_udfs", session_id=session_id)
        if (record.streaming or streams) and not self._config.allow_streaming:
            raise FabricReattachError("capability_streaming", session_id=session_id)
        objects = {
            handle: RemoteObject(handle, item.variable, None, item.checkpoint, item.local)
            for item in probe.objects if item.exists
            for handle in (str(uuid4()),)
        }
        self._selected_database = record.selected_database
        self._restored_health = record.health
        self._fenced = self._record.previous is not None or record.health != "ok"
        # Do not adopt a pre-existing resource until all fallible storage work succeeds:
        # constructor cleanup must not delete it if attach itself fails.
        self._persist(phase="ready", keeper=None, keeper_exit=None, keepalive=None)
        if record.hc is not None:
            self._hc_allocation = _HcAllocation(
                session_id, _HcExecution(record.hc.session_id, record.hc.repl_id),
            )
        else:
            self._session_id = session_id
        self._owned_objects = objects
        self._owned_functions = functions
        self._stream_runs = {(stream.query_id, stream.run_id) for stream in streams}
        self._stream_session = bool(probe.streams)
        self._state_touched = True
        active = sum(1 for stream in streams if stream.active)
        info = self._info(
            keeper, record, attached=True, created_new=False,
            previous_operation=previous_operation, fenced=self._fenced,
            restored=RestoredState(len(objects), len(functions), active, len(streams) - active),
            **self._identity_info(session_id),
        )
        return ReattachSnapshot(
            info, default_schema=record.selected_database, functions=frozenset(functions),
            streams=tuple((stream.query_id, stream.run_id, stream.name) for stream in streams),
            objects=len(objects),
        )

    def detach(self, keep_alive_for: float | None = None) -> None:
        """Keep the Livy session and its state; persist the record and end this client.

        Never stops streams, removes owned state or deletes the session. With
        ``keep_alive_for``, a detached keeper process holds the slot and sends no-op
        keepalives until then; it never receives a token or secret.
        """
        if not self._tracked:
            raise FabricReattachError("not_tracked")
        validate_keep_alive_for(keep_alive_for)
        if keep_alive_for is not None and self._config.high_concurrency:
            raise FabricReattachError("keeper_hc")
        if keep_alive_for is not None and self._keeper is None:
            raise FabricReattachError("keeper_credential")
        wait = self._config.session_timeout + self._config.execution_timeout
        if not self._lock.acquire(timeout=wait):
            raise FabricTimeoutError("Timed out waiting for the running operation to detach.")
        process = None
        try:
            if self._closed or self._store is None or (
                self._session_id is None and self._hc_allocation is None
            ):
                raise FabricReattachError("closed")
            # Quiesced under the lock; on failure this client remains usable.
            self._persist(phase="ready")
            self._closed = True
            self._detached = True
            self._keepalive_stop.set()
            try:
                if self._sdk is not None:
                    self._sdk.close()
                elif self._http is not None:
                    self._http.close()
                if keep_alive_for is not None:
                    assert self._keeper is not None
                    # Started before the lease is released so it is the next owner.
                    process = start_keeper(
                        self._store, self._config.reattach_slot, deadline_after(keep_alive_for),
                        self._config.keepalive_interval or DEFAULT_INTERVAL, self._keeper,
                    )
            finally:
                self._release_slot()
        finally:
            self._lock.release()
        if process is not None:
            await_keeper(process, self._session_id)

    def abandon(self) -> None:
        """Owner-process EOF in tracked mode: stop work without any remote cleanup.

        The journal is left exactly as it is, so a statement in flight is classified at
        the next attach. The lease is released once no new work can be submitted.
        """
        self._keepalive_stop.set()
        self._journal_frozen = True
        self._closing.set()
        acquired = self._lock.acquire(timeout=self._config.request_timeout)
        try:
            if self._closed:
                return
            self._closed = True
            try:
                if self._sdk is not None:
                    self._sdk.close()
                elif self._http is not None:
                    self._http.close()
            finally:
                self._release_slot()
        finally:
            if acquired:
                self._lock.release()

    # Keepalives (opt-in) ---------------------------------------------------------------

    def _keepalive(self, *, deadline: float | None = None) -> str:
        """Send one journaled no-op statement; the caller holds the client lock.

        Returns "sent", or "busy" when the session is not idle. Never changes health,
        reuse or recovery state and never touches the operation journal.
        """
        assert self._session_id is not None
        path = f"/sessions/{self._session_id}"
        operation_deadline = time.monotonic() + min(self._config.execution_timeout, 120.0)
        deadline = operation_deadline if deadline is None else min(deadline, operation_deadline)
        try:
            state = self._request("GET", path, deadline).get("state")
        except FabricLivyRequestError as error:
            if error.status_code == 404:
                raise _KeepaliveEnded("session_gone") from None
            raise
        if isinstance(state, str) and state in _GONE_STATES:
            raise _KeepaliveEnded("session_gone")
        if state != "idle":
            return "busy"
        nonce = uuid4().hex
        operation: Operation | None = None
        if self._store is not None:
            # A separate journal slot never overwrites an unresolved in_flight/previous.
            operation = Operation(str(uuid4()), nonce, "keepalive", False, None, now_timestamp())
            self._persist(keepalive=operation)
        code = self._operation_code(
            None, ["text = '{}'"], nonce, "KEEPALIVE", apply_default_schema=False,
        )
        statement = self._request(
            "POST", f"{path}/statements", deadline, {"kind": "pyspark", "code": code},
        )
        statement_id = self._identifier(statement.get("id"))
        if operation is not None and statement_id.isdigit():
            self._persist_quietly(keepalive=replace(operation, statement_id=int(statement_id)))
        while True:
            response = self._request("GET", f"{path}/statements/{statement_id}", deadline)
            state = response.get("state")
            if state in {"waiting", "running"}:
                self._pause(self._config.poll_interval, deadline)
                continue
            output = response.get("output")
            if state != "available" or not isinstance(output, dict) or output.get("status") != "ok":
                raise _KeepaliveEnded("keepalive_failed")
            data = output.get("data")
            text = data.get("text/plain") if isinstance(data, dict) else None
            if self._decode(text, nonce, "KEEPALIVE", 64) != "{}":
                raise FabricResultError("The keepalive acknowledgement is invalid.")
            break
        if operation is not None:
            self._persist_quietly(keepalive=None)
        return "sent"

    def _keepalive_log(self, action: str, reason: str | None = None) -> None:
        try:
            self._adapter_log.keepalive(action, self._session_id, reason)
        except FabricSparkError:
            pass

    def _keepalive_loop(self) -> None:
        interval = self._config.keepalive_interval
        assert interval is not None
        while not self._keepalive_stop.wait(min(5.0, interval / 4)):
            if time.monotonic() - self._last_activity >= interval and not self._keepalive_tick():
                return

    def _keepalive_tick(self) -> bool:
        """One live-client keepalive; False stops the thread."""
        if self._closed or self._closing.is_set() or self._detached:
            return False
        if (
            self._session_id is None or self._fenced or self._uncertain or self._failed
            or self._recovery_pending
        ):
            # Never creates a session, and never runs while fenced or unhealthy.
            self._keepalive_log("skipped", "unavailable")
            self._last_activity = time.monotonic()
            return True
        if not self._lock.acquire(blocking=False):
            self._keepalive_log("skipped", "busy")
            return True
        try:
            if self._closed or self._closing.is_set() or self._fenced:
                return not (self._closed or self._closing.is_set())
            try:
                result = self._keepalive()
            except _KeepaliveEnded as error:
                # A typed error on the next user operation; the client is not poisoned.
                self._keepalive_error = FabricLivyError(_KEEPALIVE_ENDED)
                self._keepalive_log("skipped", error.reason)
                return False
            except FabricSparkError:
                self._keepalive_log("skipped", "failed")
                return False
            self._last_activity = time.monotonic()
            self._keepalive_log(*(("sent",) if result == "sent" else ("skipped", result)))
            return True
        finally:
            self._lock.release()

    def adopt(self, store: RecordStore, record: Record) -> None:
        """Keeper only: hold a ready record for keepalives without attaching."""
        self._store = store
        self._record = record
        self._session_id = record.livy_session_id
        self._selected_database = record.selected_database
        self._restored_health = record.health
        self._fenced = record.previous is not None or record.health != "ok"

    def mark_keeper(self, keeper: Keeper) -> None:
        self._persist(keeper=keeper, keeper_exit=None)
        self._keeping = True

    def keep_alive_until(
        self, deadline: float, interval: float, takeover: Callable[[], bool], poll: float,
    ) -> str:
        """Keeper loop: keepalives until the wall-clock deadline or a takeover request."""
        last = time.monotonic()
        while time.time() < deadline:
            if takeover():
                return "takeover"
            if time.monotonic() - last >= interval:
                with self._lock:
                    try:
                        self._keepalive(
                            deadline=time.monotonic() + max(0.0, deadline - time.time()),
                        )
                    except _KeepaliveEnded as error:
                        return error.reason
                    except FabricSparkError:
                        return "deadline" if time.time() >= deadline else "keepalive_failed"
                last = time.monotonic()
            time.sleep(max(0.0, min(poll, deadline - time.time())))
        return "deadline"

    def release_keeper(self, reason: str) -> None:
        if self._keeping:
            self._keeping = False
            self._persist_quietly(
                keeper=None, keeper_exit=reason if reason in KEEPER_EXITS else None,
            )

    def acknowledge_reattach(self) -> ReattachInfo:
        """Clear the attach-time fence after the user has checked affected destinations."""
        if not self._tracked:
            raise FabricReattachError("not_tracked")
        wait = self._config.session_timeout + self._config.execution_timeout
        if not self._lock.acquire(timeout=wait):
            raise FabricTimeoutError("Timed out waiting for the running operation.")
        try:
            if self._closed or self._store is None or self._reattach_info is None:
                raise FabricReattachError("closed")
            if self._fenced:
                self._fenced = False
                try:
                    self._persist(previous=None)
                except BaseException:
                    self._fenced = True
                    raise
                self._restored_health = "ok"
            self._reattach_info = replace(self._reattach_info, fenced=False)
            return self._reattach_info
        finally:
            self._lock.release()

    def _validate_show(self, query: str, n: int, truncate: int, vertical: bool) -> None:
        if not isinstance(query, str) or not query.strip():
            raise ValueError("SQL must be a non-empty string.")
        try:
            query_size = len(query.encode("utf-8"))
        except UnicodeError:
            raise ValueError("SQL must be valid UTF-8.") from None
        if query_size > _MAX_QUERY_BYTES:
            raise ValueError("SQL exceeds the request size limit.")
        self._validate_show_options(n, truncate, vertical)

    def _validate_show_options(self, n: int, truncate: int, vertical: bool) -> None:
        if type(n) is not int or not 0 <= n <= self._config.max_display_rows:
            raise ValueError("Preview row count exceeds the configured bounds.")
        if type(truncate) is not int or not 0 <= truncate <= self._config.max_display_bytes:
            raise ValueError("Preview column width exceeds the configured bounds.")
        if type(vertical) is not bool:
            raise ValueError("Preview vertical mode must be boolean.")

    def _code(
        self, query: str | DataFramePreview, n: int, truncate: int, vertical: bool, nonce: str,
    ) -> str:
        # A function avoids retaining the result in the long-lived interpreter.
        schema = self._default_schema
        lines = ["def _fabric_sql_preview():", "    import base64"]
        if schema is not None:
            lines.append(f"    spark.catalog.setCurrentDatabase({schema!r})")
        if isinstance(query, DataFramePreview):
            lines.append("    from pyspark.sql import functions as _f")
            lines.extend(
                f"    {line}"
                for statement in (*query.preamble, *query.statements)
                for line in statement.splitlines()
            )
            dataframe = query.result
        else:
            dataframe = f"spark.sql({query!r})"
        lines.extend([
            f"    text = {dataframe}._jdf.showString({n}, {truncate}, {vertical!r})",
            "    data = text.encode('utf-8')",
            f"    if len(data) > {self._config.max_display_bytes}:",
            "        raise ValueError('Fabric preview exceeds the configured byte limit')",
            f"    print('FABRIC_SHOW_BEGIN_{nonce}')",
            "    print(base64.b64encode(data).decode('ascii'))",
            f"    print('FABRIC_SHOW_END_{nonce}')",
            "_fabric_sql_preview()",
            "del _fabric_sql_preview",
        ])
        return "\n".join(lines)

    def _operation_code(
        self, plan: DataFramePreview | None, body: list[str], nonce: str, kind: str,
        *, statements: tuple[str, ...] = (), apply_default_schema: bool = True,
    ) -> str:
        lines = ["def _fabric_operation():", "    import base64", "    import json"]
        if plan is not None or statements:
            if apply_default_schema and self._default_schema is not None:
                lines.append(
                    f"    spark.catalog.setCurrentDatabase({self._default_schema!r})"
                )
            lines.append("    from pyspark.sql import functions as _f")
            source = (*plan.preamble, *plan.statements) if plan is not None else statements
            lines.extend(f"    {line}" for statement in source for line in statement.splitlines())
        if plan is not None:
            lines.append(f"    df = {plan.result}")
        lines.extend(f"    {line}" for line in body)
        lines.extend([
            "    data = text.encode('utf-8')",
            f"    if len(data) > {self._config.max_result_bytes}:",
            "        raise ValueError('Fabric result exceeds the configured byte limit')",
            f"    print('FABRIC_{kind}_BEGIN_{nonce}')",
            "    print(base64.b64encode(data).decode('ascii'))",
            f"    print('FABRIC_{kind}_END_{nonce}')",
            "_fabric_operation()",
            "del _fabric_operation",
        ])
        return "\n".join(lines)

    def _collect_code(
        self, plan: DataFramePreview, nonce: str, *, apply_default_schema: bool = True,
    ) -> str:
        return self._operation_code(plan, [
            "import io",
            "import pyarrow as pa",
            "from pyspark.sql.pandas.types import to_arrow_schema",
            "schema_json = df.schema.json()",
            f"if len(schema_json.encode('utf-8')) > {self._config.max_result_bytes}:",
            "    raise ValueError('Fabric schema exceeds the configured byte limit')",
            "schema = to_arrow_schema(df.schema)",
            f"batches = df.limit({self._config.max_result_rows + 1})._collect_as_arrow()",
            "row_count = sum(batch.num_rows for batch in batches)",
            f"if row_count > {self._config.max_result_rows}:",
            "    raise ValueError('Fabric result exceeds the configured row limit')",
            "table = pa.Table.from_batches(batches) if batches else schema.empty_table()",
            "if len(schema):",
            "    table = table.cast(schema)",
            "if table.num_rows != row_count:",
            "    raise ValueError('Fabric Arrow conversion changed the result row count')",
            "del batches",
            f"if table.nbytes > {self._config.max_result_bytes}:",
            "    raise ValueError('Fabric result exceeds the configured byte limit')",
            "class BoundedBuffer(io.BytesIO):",
            "    def write(self, data):",
            f"        if self.tell() + len(data) > {self._config.max_result_bytes}:",
            "            raise ValueError('Fabric Arrow stream exceeds the configured byte limit')",
            "        return super().write(data)",
            "with BoundedBuffer() as output:",
            "    with pa.ipc.new_stream(output, schema) as writer:",
            "        if row_count:",
            "            writer.write_table(table)",
            "        else:",
            "            arrays = [pa.array([], type=field.type) for field in schema]",
            "            writer.write_batch(pa.RecordBatch.from_arrays(arrays, schema=schema))",
            "    encoded = base64.b64encode(output.getvalue()).decode('ascii')",
            "text = json.dumps({'schema': schema_json, 'arrow': encoded, 'row_count': row_count},",
            "                  ensure_ascii=True, separators=(',', ':'))",
        ], nonce, "RESULT", apply_default_schema=apply_default_schema)

    def _wait_idle(self, path: str, deadline: float) -> None:
        while True:
            state = self._request("GET", path, deadline).get("state")
            if state == "idle":
                return
            if not isinstance(state, str) or state not in {
                "not_started", "starting", "busy", "recovering",
            }:
                raise FabricLivyError("The owned Livy session is not usable.")
            self._pause(self._config.poll_interval, deadline)

    def _wait_statement(
        self, path: str, deadline: float, nonce: str, decode: Callable[[Any, str], _T],
        *, cleanup: bool = False,
    ) -> _T:
        while True:
            try:
                statement = self._request("GET", path, deadline, cleanup=cleanup)
            except FabricSparkError:
                # Submission succeeded, but execution could still be running.
                self._uncertain = True
                raise
            state = statement.get("state")
            if (
                self._hc_statement_path == path and isinstance(state, str)
                and state in {"available", "error", "cancelled"}
            ):
                self._hc_statement_path = None
            output = statement.get("output")
            if isinstance(output, dict) and output.get("status") in ("error", "cancelled"):
                terminal = (
                    isinstance(state, str) and state in {"available", "error"}
                    and all(
                        container.get(key) in (None, False)
                        for container in (statement, output)
                        for key in ("truncated", "isTruncated")
                    )
                )
                if (
                    output.get("status") == "error"
                    and output.get("ename") == "ValueError"
                    and isinstance(output.get("evalue"), str)
                    and output["evalue"] in _CONTROLLED_RESULT_ERRORS
                ):
                    marker = output["evalue"]
                    if (
                        marker in PYTHON_CONTROLLED_ERRORS
                        or marker == "Fabric Python UDF registration name already exists"
                    ):
                        raise FabricPythonError(_CONTROLLED_RESULT_ERRORS[marker])
                    if marker in _RESULT_LIMIT_ERRORS and terminal:
                        raise FabricResultLimitError(_RESULT_LIMIT_ERRORS[marker])
                    raise FabricResultError(_CONTROLLED_RESULT_ERRORS[marker])
                value = output.get("evalue")
                name = output.get("ename")
                if (
                    output.get("status") == "error"
                    and isinstance(name, str) and name in _ANALYSIS_EXCEPTION_NAMES
                    and isinstance(value, str)
                ):
                    # Only the allowlisted condition is retained, never SQL, names or parameters.
                    match = re.match(r"\[([A-Z_]+(?:\.[A-Z_]+)?)\]", value[:128])
                    if match and match[1] in _ANALYSIS_ERRORS:
                        raise FabricRemoteAnalysisError(
                            match[1], _ANALYSIS_ERRORS[match[1]], terminal=terminal,
                        )
                found = None
                if output.get("status") == "error" and isinstance(value, str):
                    if isinstance(name, str) and name in _FABRIC_MLV_EXCEPTION_NAMES:
                        found = _FABRIC_MLV_CONDITION.match(value[:128])
                    elif isinstance(name, str) and name in _PARSE_EXCEPTION_NAMES:
                        # PySpark's ParseException text starts with a newline.
                        found = _FABRIC_PARSE_MLV_CONDITION.match(value[:160].lstrip())
                if found:
                    streaming = found[1].startswith("MLV_STREAMING_")
                    hint = (_FABRIC_STREAMING_HINTS if streaming else _FABRIC_MLV_HINTS).get(
                        found[1],
                    )
                    subject = "streaming table" if streaming else "materialized lake view"
                    raise FabricRemoteError(
                        f"Fabric rejected the {subject} operation [{found[1]}]. "
                        + (f"{hint} " if hint else "")
                        + "See the Fabric Spark driver logs for full diagnostics; close "
                        "this client before retrying.",
                        spark_exception=str(name).rsplit(".", 1)[-1], condition=found[1],
                    )
                if isinstance(name, str) and name in _REMOTE_ERROR_SUMMARIES:
                    raise FabricRemoteError(
                        f"The remote Spark preview failed ({name}). "
                        f"{_REMOTE_ERROR_SUMMARIES[name]} "
                        "See the Fabric Spark driver logs for full diagnostics; "
                        "close this client before retrying.",
                        spark_exception=name,
                    )
                raise FabricLivyError(
                    "The remote Spark preview failed. See the Fabric Spark driver logs "
                    "for full diagnostics; close this client before retrying."
                )
            if state == "available":
                if not isinstance(output, dict) or output.get("status") != "ok":
                    raise FabricResultError("The remote preview has no successful output.")
                if any(
                    container.get(key) not in (None, False)
                    for container in (statement, output)
                    for key in ("truncated", "isTruncated")
                ):
                    raise FabricResultError("The remote preview output was truncated.")
                data = output.get("data")
                if not isinstance(data, dict):
                    raise FabricResultError("The remote preview has no display payload.")
                return decode(data.get("text/plain"), nonce)
            if not isinstance(state, str) or state not in {"waiting", "running"}:
                if state not in ("error", "cancelled"):
                    self._uncertain = True
                raise FabricLivyError("The remote Spark statement did not complete.")
            self._pause(self._config.poll_interval, deadline, cleanup=cleanup)

    def _decode(
        self, text: Any, nonce: str, kind: str = "SHOW", max_bytes: int | None = None,
    ) -> str:
        if max_bytes is None:
            max_bytes = self._config.max_display_bytes
        if not isinstance(text, str):
            raise FabricResultError("The remote preview display payload is not text.")
        begin = f"FABRIC_{kind}_BEGIN_{nonce}\n"
        end = f"\nFABRIC_{kind}_END_{nonce}"
        # print adds one final newline. No other text, repeated markers, or
        # transport truncation warnings may be mistaken for the requested table.
        if text.endswith("\n"):
            text = text[:-1]
        if not text.startswith(begin) or not text.endswith(end):
            raise FabricResultError("The remote preview envelope is incomplete or invalid.")
        encoded = text[len(begin):-len(end)]
        if len(encoded) > 4 * ((max_bytes + 2) // 3):
            raise FabricResultError("The remote preview exceeds the configured byte limit.")
        try:
            raw = base64.b64decode(encoded, validate=True)
            if base64.b64encode(raw).decode("ascii") != encoded:
                raise FabricResultError("The remote preview encoding is not canonical.")
            if len(raw) > max_bytes:
                raise FabricResultError("The remote preview exceeds the configured byte limit.")
            return raw.decode("utf-8")
        except (ValueError, binascii.Error, UnicodeError):
            raise FabricResultError("The remote preview encoding is invalid.") from None

    @staticmethod
    def _identifier(value: Any) -> str:
        if type(value) is int and value >= 0:
            return str(value)
        if isinstance(value, str) and _IDENTIFIER.fullmatch(value):
            return value
        raise FabricUnknownOutcomeError(
            "Livy accepted a submission without a usable identifier; its outcome is unknown."
        )

    def _remaining(self, deadline: float, *, allow_closing: bool = False) -> float:
        if self._closing.is_set() and not allow_closing:
            raise FabricLivyError("The Livy client is closing.")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise FabricTimeoutError("The Livy operation deadline expired.")
        return remaining

    def _pause(self, delay: float, deadline: float, *, cleanup: bool = False) -> None:
        remaining = self._remaining(deadline, allow_closing=cleanup)
        if cleanup:
            time.sleep(min(delay, remaining))
        else:
            self._closing.wait(min(delay, remaining))
        self._remaining(deadline, allow_closing=cleanup)

    def _retry_delay(self, value: str | None, attempt: int) -> float:
        if value is not None:
            try:
                seconds = float(value)
                if math.isfinite(seconds) and seconds >= 0:
                    return seconds
            except ValueError:
                pass
            try:
                date = parsedate_to_datetime(value)
                if date.tzinfo is not None:
                    return max(0.0, (date - datetime.now(UTC)).total_seconds())
            except (ValueError, TypeError, OverflowError):
                pass
        return min(self._config.poll_interval * 2**attempt, 30.0)

    def _access_token(self) -> str:
        try:
            token = self._credential.get_token(*self._scopes).token
        except AzureError:
            raise FabricAuthenticationError("Fabric credential acquisition failed.") from None
        if (
            not isinstance(token, str) or not token
            or any(not 33 <= ord(char) <= 126 for char in token)
        ):
            raise FabricAuthenticationError("Fabric credential returned an invalid token.")
        if self._reuse_key is not None and reuse_key(
            self._config, token, self._scopes,
        ) != self._reuse_key:
            raise FabricAuthenticationError(
                "The credential identity changed during session reuse; create a new client."
            )
        if self._identity_key is not None and reuse_key(
            self._config, token, self._scopes,
        ) != self._identity_key:
            raise FabricAuthenticationError(
                "The credential identity changed for this tracked session; create a new client."
            )
        return token

    def _request(
        self, method: str, path: str, deadline: float, payload: dict[str, Any] | None = None,
        *, cleanup: bool = False,
    ) -> dict[str, Any]:
        if self._sdk is not None:
            return self._sdk.request(method, path, deadline, payload, cleanup=cleanup)
        assert self._http is not None
        retryable = method == "GET" or (cleanup and method == "DELETE")
        for attempt in range(_MAX_GET_RETRIES + 1):
            self._remaining(deadline, allow_closing=cleanup or method == "DELETE")
            token = self._access_token()
            timeout = min(
                self._config.request_timeout,
                self._remaining(deadline, allow_closing=cleanup or method == "DELETE"),
            )
            response: requests.Response | None = None
            retry_after: str | None = None
            try:
                response = self._http.request(
                    method, self._base_url + path, json=payload,
                    headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                    timeout=timeout, allow_redirects=False, stream=True, verify=True,
                )
                status = response.status_code
                if status in {401, 403}:
                    raise FabricAuthenticationError("Fabric rejected the supplied credentials.")
                if method == "DELETE" and (200 <= status < 300 or status == 404):
                    return {}
                if not 200 <= status < 300:
                    if method == "POST" and (
                        300 <= status < 400 or status >= 500 or status == 408
                    ):
                        raise FabricUnknownOutcomeError(
                            "Livy submission may have been accepted; it was not retried."
                        )
                    if not retryable or status not in _TRANSIENT_STATUS:
                        raise FabricLivyRequestError(status)
                    retry_after = response.headers.get("Retry-After")
                else:
                    if cleanup and method == "POST" and path.endswith("/cancel"):
                        return {}
                    # Retain a successful create acknowledgement even if close
                    # was signalled in flight, so cleanup can delete its session.
                    return self._read_json(
                        response, deadline, allow_closing=cleanup or method == "POST",
                    )
            except requests.exceptions.SSLError:
                if method == "POST":
                    raise FabricUnknownOutcomeError(
                        "Livy submission HTTPS transport failed; its outcome is unknown."
                    ) from None
                raise FabricLivyError("Fabric HTTPS verification or negotiation failed.") from None
            except requests.RequestException:
                if method == "POST":
                    raise FabricUnknownOutcomeError(
                        "Livy submission transport failed; its outcome is unknown."
                    ) from None
                if not retryable:
                    raise FabricLivyError("Fabric Livy transport failed.") from None
            except (FabricResultError, FabricTimeoutError):
                if method == "POST":
                    raise FabricUnknownOutcomeError(
                        "Livy submission acknowledgement is unavailable; its outcome is unknown."
                    ) from None
                raise
            finally:
                if response is not None:
                    response.close()
            if attempt == _MAX_GET_RETRIES:
                operation = "cleanup" if cleanup else "read"
                raise FabricLivyError(f"Fabric Livy {operation} retries were exhausted.") from None
            self._pause(self._retry_delay(retry_after, attempt), deadline, cleanup=cleanup)
        raise AssertionError("Unreachable retry state")

    def _read_json(
        self, response: requests.Response, deadline: float, *, allow_closing: bool = False,
    ) -> dict[str, Any]:
        length = response.headers.get("Content-Length")
        if length is not None:
            try:
                size = int(length)
            except ValueError:
                raise FabricResultError("Fabric returned an invalid response length.") from None
            if size < 0:
                raise FabricResultError("Fabric returned an invalid response length.")
            if size > self._response_limit:
                raise FabricResultError("Fabric response exceeds the transport size limit.")
        raw = bytearray()
        for chunk in response.iter_content(chunk_size=8192):
            self._remaining(deadline, allow_closing=allow_closing)
            if len(raw) + len(chunk) > self._response_limit:
                raise FabricResultError("Fabric response exceeds the transport size limit.")
            raw.extend(chunk)
        self._remaining(deadline, allow_closing=allow_closing)
        try:
            result = json.loads(raw)
        except (ValueError, UnicodeError, RecursionError):
            raise FabricResultError("Fabric returned an invalid JSON response.") from None
        if not isinstance(result, dict):
            raise FabricResultError("Fabric returned an invalid Livy response.")
        return result
