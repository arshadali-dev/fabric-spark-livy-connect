"""Safe remote diagnostics and recovery without replaying failed operations."""

from dataclasses import replace
from typing import Any

import pytest
from test_livy import SECRET, TABLE, Response, assert_redacted, available, ready, show
from test_livy import setup as setup
from test_livy_hc import EXECUTION_PATH, HC_PATH, idle
from test_livy_hc import hc as hc
from test_livy_hc import ready as hc_ready

from fabric.spark.livy.connect.errors import FabricLivyError, FabricRemoteError
from fabric.spark.livy.connect.writes import CompiledWrite


def missing_table(**changes: Any) -> Response:
    return Response({
        "state": "available",
        "output": {
            "status": "error", "ename": "AnalysisException",
            "evalue": f"[TABLE_OR_VIEW_NOT_FOUND] The table `{SECRET}` cannot be found.",
            "traceback": [SECRET],
        },
        **changes,
    })


@pytest.mark.parametrize("state", ["available", "error"])
def test_terminal_analysis_error_keeps_safe_condition_and_allows_new_read(
    setup: Any, state: str,
) -> None:
    ready(setup, missing_table(state=state), Response({"state": "idle"}),
          Response({"id": 1}), available)
    with pytest.raises(FabricLivyError, match="TABLE_OR_VIEW_NOT_FOUND") as caught:
        show(setup)
    assert_redacted(caught.value)
    assert "Check the table or view name" in str(caught.value)
    assert not setup.client._failed
    assert show(setup) == TABLE
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET", "GET", "POST", "GET"]


@pytest.mark.parametrize("condition", [
    "UNRESOLVED_COLUMN.WITH_SUGGESTION", "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
    "SCHEMA_NOT_FOUND", "AMBIGUOUS_REFERENCE", "UNRESOLVED_ROUTINE",
])
def test_known_analysis_conditions_do_not_echo_parameters(setup: Any, condition: str) -> None:
    ready(setup, Response({
        "state": "available", "output": {
            "status": "error", "ename": "AnalysisException",
            "evalue": f"[{condition}] {SECRET}",
        },
    }))
    with pytest.raises(FabricLivyError, match=condition) as caught:
        show(setup)
    assert_redacted(caught.value)
    assert not setup.client._failed


@pytest.mark.parametrize("output", [
    {"ename": SECRET, "evalue": SECRET},
    {"ename": "AnalysisException", "evalue": f"[{SECRET}] bad"},
    {"ename": "AnalysisException", "evalue": f"{SECRET} [TABLE_OR_VIEW_NOT_FOUND]"},
    {"ename": "PythonException", "evalue": f"[TABLE_OR_VIEW_NOT_FOUND] {SECRET}"},
    {"ename": "AnalysisException", "evalue": ["TABLE_OR_VIEW_NOT_FOUND", SECRET]},
])
def test_unknown_or_spoofed_errors_stay_redacted_and_fatal(setup: Any, output: Any) -> None:
    ready(setup, Response({"state": "available", "output": {"status": "error", **output}}))
    with pytest.raises(FabricLivyError, match="Fabric") as caught:
        show(setup)
    assert_redacted(caught.value)
    assert setup.client._failed
    count = len(setup.transport.calls)
    with pytest.raises(FabricLivyError, match="prior operation"):
        show(setup)
    assert len(setup.transport.calls) == count


@pytest.mark.parametrize("changes", [
    {"state": "running"}, {"state": "cancelled"}, {"state": "waiting"},
    {"truncated": True}, {"isTruncated": True},
])
def test_nonterminal_cancelled_or_truncated_analysis_error_is_fatal(
    setup: Any, changes: dict[str, Any],
) -> None:
    ready(setup, missing_table(**changes))
    with pytest.raises(FabricLivyError):
        show(setup)
    assert setup.client._failed


@pytest.mark.parametrize("mode", ["write", "python", "state"])
def test_potential_side_effects_remain_fatal_with_safe_diagnostics(setup: Any, mode: str) -> None:
    if mode == "python":
        setup.client._config = replace(setup.config, allow_python_udfs=True)
    if mode == "state":
        setup.client._state_touched = True
    ready(setup, missing_table())
    with pytest.raises(FabricLivyError, match="TABLE_OR_VIEW_NOT_FOUND") as caught:
        if mode == "write":
            setup.client.execute_write(CompiledWrite(("spark.write_once()",)))
        else:
            show(setup)
    assert_redacted(caught.value)
    assert setup.client._failed
    if mode == "write":
        assert "Data may have changed" in str(caught.value)


@pytest.mark.parametrize("name", ["QueryExecutionException", "AnalysisException"])
@pytest.mark.parametrize(("condition", "subject", "hint"), [
    ("MLV_STREAMING_INVALID_CONNECTION", "streaming table", "named by connectionId"),
    ("MLV_STREAMING_TABLE_ALREADY_EXISTS", "streaming table", "IF NOT EXISTS"),
    ("MLV_STREAMING_OPERATION_NOT_SUPPORTED", "streaming table", "not support this operation"),
    ("MLV_STREAMING_BOOTSTRAP_NO_DATA", "streaming table", None),
    ("MLV_CONSTRAINT_VIOLATION", "materialized lake view", "ON MISMATCH FAIL"),
    ("MLV_SOURCE_ENTITY_NOT_FOUND", "materialized lake view", "missing or inaccessible"),
    ("MLV_NOT_FOUND", "materialized lake view", "Check the materialized lake view name"),
    ("MLV_SCHEMA_MISMATCH", "materialized lake view", "drop the view and create it again"),
    ("MLV_SESSION_MISMATCH", "materialized lake view", None),
    ("MLV_INGEST_SCHEMA_DRIFT", "materialized lake view", "FIXED-schema view"),
    ("MLV_INGEST_JSON_NOT_ENABLED", "materialized lake view", "JSON file ingestion"),
])
def test_fabric_mlv_condition_is_kept_and_the_write_stays_fatal(
    setup: Any, name: str, condition: str, subject: str, hint: str | None,
) -> None:
    ready(setup, Response({"state": "available", "output": {
        "status": "error", "ename": name,
        "evalue": f"[{condition}] {SECRET} failureType: UserError", "traceback": [SECRET],
    }}))
    with pytest.raises(FabricLivyError, match=rf"\[{condition}\]") as caught:
        setup.client.execute_write(CompiledWrite(("spark.write_once()",)))
    message = str(caught.value)
    assert_redacted(caught.value)
    assert f"Fabric rejected the {subject} operation" in message
    assert "Data may have changed" in message
    if hint:
        assert hint in message
    else:
        assert "connectionId" not in message and "ON MISMATCH" not in message
    assert setup.client._failed


@pytest.mark.parametrize(("evalue", "condition", "hint"), [
    (f"\n[PARSE_SYNTAX_ERROR] Syntax error at or near MLV_INGEST_CHANGES_REQUIRED: "
     f"[MLV_INGEST_CHANGES_REQUIRED] File-sourced view {SECRET} requires a clause.",
     "MLV_INGEST_CHANGES_REQUIRED", "REFRESH ... FULL"),
    (f"[PARSE_SYNTAX_ERROR] Syntax error at or near MLV_INGEST_UNSUPPORTED_OPTION: "
     f"Option 'mode' is not permitted (key=mode). == SQL == {SECRET}",
     "MLV_INGEST_UNSUPPORTED_OPTION", "OneLake_Files option"),
])
def test_fabric_mlv_condition_wrapped_as_a_parse_error_is_kept(
    setup: Any, evalue: str, condition: str, hint: str,
) -> None:
    ready(setup, Response({"state": "available", "output": {
        "status": "error", "ename": "ParseException", "evalue": evalue, "traceback": [SECRET],
    }}))
    with pytest.raises(FabricLivyError, match=rf"\[{condition}\]") as caught:
        setup.client.execute_write(CompiledWrite(("spark.write_once()",)))
    assert_redacted(caught.value)
    assert hint in str(caught.value) and "mode" not in str(caught.value)
    assert setup.client._failed


@pytest.mark.parametrize("output", [
    {"ename": "QueryExecutionException",
     "evalue": f"{SECRET} [MLV_STREAMING_INVALID_CONNECTION]"},
    {"ename": "PythonException", "evalue": f"[MLV_STREAMING_INVALID_CONNECTION] {SECRET}"},
    {"ename": "PythonException", "evalue": f"[MLV_CONSTRAINT_VIOLATION] {SECRET}"},
    {"ename": "QueryExecutionException", "evalue": f"[MLV_STREAMING_{SECRET}] bad"},
    {"ename": "AnalysisException", "evalue": f"[MLV_{SECRET}] bad"},
    {"ename": "AnalysisException", "evalue": f"[mlv_constraint_violation] {SECRET}"},
    {"ename": "QueryExecutionException", "evalue": "[MLV_" + "A" * 65 + "] x"},
    {"ename": "AnalysisException", "evalue": f"{SECRET} [MLV_NOT_FOUND]"},
    # Spark quotes genuine SQL tokens, and parse errors carry only the wrapped form.
    {"ename": "ParseException",
     "evalue": f"[PARSE_SYNTAX_ERROR] Syntax error at or near 'MLV_TABLE': {SECRET}"},
    {"ename": "ParseException", "evalue": f"[MLV_CONSTRAINT_VIOLATION] {SECRET}"},
    {"ename": "AnalysisException",
     "evalue": f"[PARSE_SYNTAX_ERROR] Syntax error at or near MLV_NOT_FOUND: {SECRET}"},
])
def test_spoofed_or_unlisted_mlv_conditions_stay_redacted(
    setup: Any, output: dict[str, Any],
) -> None:
    ready(setup, Response({"state": "available", "output": {"status": "error", **output}}))
    with pytest.raises(FabricLivyError) as caught:
        show(setup)
    assert_redacted(caught.value)
    assert "Fabric rejected the" not in str(caught.value)
    assert setup.client._failed


def test_failed_health_check_prevents_new_statement(setup: Any) -> None:
    ready(setup, missing_table(), Response({"state": "dead"}))
    with pytest.raises(FabricLivyError):
        show(setup)
    with pytest.raises(FabricLivyError, match="not usable"):
        show(setup)
    assert setup.client._failed
    assert setup.transport.methods().count("POST") == 2


@pytest.mark.parametrize("name", [
    "AnalysisException", "ParseException", "ArithmeticException", "NumberFormatException",
    "IllegalArgumentException", "PythonException", "SparkRuntimeException",
])
def test_other_known_exception_classes_are_safe_but_not_recoverable(setup: Any, name: str) -> None:
    ready(setup, Response({"state": "available", "output": {
        "status": "error", "ename": name, "evalue": SECRET, "traceback": [SECRET],
    }}))
    with pytest.raises(FabricRemoteError, match=name) as caught:
        show(setup)
    assert_redacted(caught.value)
    # Only the allowlisted class name is kept for the typed client exception.
    assert (caught.value.spark_exception, caught.value.condition) == (name, None)
    assert setup.client._failed


@pytest.mark.parametrize("name", [
    "QueryExecutionException", "pyspark.errors.exceptions.captured.AnalysisException",
])
def test_mlv_read_failure_keeps_the_short_class_and_condition(setup: Any, name: str) -> None:
    ready(setup, Response({"state": "available", "output": {
        "status": "error", "ename": name, "evalue": f"[MLV_NOT_FOUND] {SECRET}",
    }}))
    with pytest.raises(FabricRemoteError) as caught:
        show(setup)
    assert_redacted(caught.value)
    assert caught.value.spark_exception == name.rsplit(".", 1)[-1]
    assert caught.value.condition == "MLV_NOT_FOUND"


def test_hc_recovery_checks_same_allocation_and_execution(hc: Any) -> None:
    hc_ready(hc, missing_table(), idle(), Response({"id": 1}), available)
    with pytest.raises(FabricLivyError, match="TABLE_OR_VIEW_NOT_FOUND"):
        show(hc)
    assert hc.client._hc_statement_path is None
    assert show(hc) == TABLE
    assert hc.transport.calls[4][1].endswith(HC_PATH)
    assert hc.transport.calls[5][1].endswith(f"{EXECUTION_PATH}/statements")


@pytest.mark.parametrize("changes", [
    {"replId": "77777777-7777-4777-8777-777777777777"},
    {"sessionId": "77777777-7777-4777-8777-777777777777"},
    {"id": "77777777-7777-4777-8777-777777777777"},
    {"state": "Failed"}, {"state": []},
])
def test_hc_recovery_rejects_changed_execution(hc: Any, changes: dict[str, Any]) -> None:
    hc_ready(hc, missing_table(), idle(**changes))
    with pytest.raises(FabricLivyError):
        show(hc)
    with pytest.raises(FabricLivyError, match="recovery"):
        show(hc)
    assert hc.client._failed
    assert hc.transport.methods().count("POST") == 2


def test_recovered_session_is_deleted_not_retained(setup: Any) -> None:
    class Lease:
        saved = False

        def save(self, session_id: str) -> None:
            self.saved = True

        def discard(self) -> None:
            pass

        def close(self) -> None:
            pass

    lease = Lease()
    ready(setup, missing_table(), Response({"state": "idle"}), Response({"id": 1}), available,
          Response({}, 204))
    with pytest.raises(FabricLivyError):
        show(setup)
    assert show(setup) == TABLE
    setup.client._lease = lease
    setup.client.close()
    assert not lease.saved
    assert setup.transport.methods()[-1] == "DELETE"
