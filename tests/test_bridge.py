import json
import runpy
import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

import grpc
import pytest
from pyspark.errors import AnalysisException, ArithmeticException, PySparkException
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect.client.core import DefaultChannelBuilder
from pyspark.sql.connect.dataframe import DataFrame
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import DataFramePreview
from fabric.spark.livy.connect.errors import (
    FabricLivyError,
    FabricRemoteAnalysisError,
    FabricRemoteError,
)

QUERY = """
SELECT ss_customer_sk, SUM(ss_sales_price) AS total_amount, COUNT(*) AS order_count
FROM sf1.store_sales
WHERE ss_customer_sk IS NOT NULL AND ss_sales_price > 100
GROUP BY ss_customer_sk
HAVING SUM(ss_sales_price) > 1000
ORDER BY total_amount DESC
"""
DISPLAY = "+--------------+------------+-----------+\n|ss_customer_sk|total_amount|order_count|\n"
WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


@dataclass
class FakeBackend:
    calls: list[tuple[str, int, int, bool]] = field(default_factory=list)
    dataframe_calls: list[tuple[DataFramePreview, int, int, bool]] = field(default_factory=list)
    closed: bool = False
    error: FabricLivyError | None = None

    def show_sql(self, query: str, n: int, truncate: int, vertical: bool) -> str:
        self.calls.append((query, n, truncate, vertical))
        if self.error is not None:
            raise self.error
        return DISPLAY

    def close(self) -> None:
        self.closed = True

    def show_dataframe(
        self, plan: DataFramePreview, n: int, truncate: int, vertical: bool,
    ) -> str:
        self.dataframe_calls.append((plan, n, truncate, vertical))
        if self.error is not None:
            raise self.error
        return DISPLAY


@pytest.fixture
def connected() -> Iterator[tuple[SparkSession, FakeBackend, LocalBridge]]:
    backend = FakeBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    session = SparkSession(bridge.connection)
    try:
        yield session, backend, bridge
    finally:
        session.stop()
        bridge.close()
        assert backend.closed


def test_actual_client_sql_show(
    connected: tuple[SparkSession, FakeBackend, LocalBridge], capsys: pytest.CaptureFixture[str]
) -> None:
    session, backend, _ = connected
    result = session.sql(QUERY)
    assert isinstance(result, DataFrame)
    assert backend.calls == []
    result.show(truncate=False)
    assert capsys.readouterr().out == DISPLAY + "\n"
    assert backend.calls == [(QUERY, 20, 0, False)]


def test_dataframe_example_executes_through_real_connect_client(
    connected: tuple[SparkSession, FakeBackend, LocalBridge],
    isolated_example_import: None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    session, backend, _ = connected
    example = Path(__file__).resolve().parents[1].joinpath(
        "examples", "customer_summary_pyspark.py"
    )
    module = runpy.run_path(str(example), run_name="customer_summary_pyspark")
    result = module["run_customer_summary"](session)
    assert isinstance(result, DataFrame)
    assert result._plan is not None
    root = result._plan.to_proto(session.client).root
    assert root.WhichOneof("rel_type") == "sort"
    having = root.sort.input
    assert having.WhichOneof("rel_type") == "filter"
    aggregate = having.filter.input
    assert aggregate.WhichOneof("rel_type") == "aggregate"
    assert len(aggregate.aggregate.aggregate_expressions) == 2
    where = aggregate.aggregate.input
    assert where.WhichOneof("rel_type") == "filter"
    assert where.filter.input.read.named_table.unparsed_identifier == "sf1.store_sales"
    result.show(truncate=False)
    assert capsys.readouterr().out == DISPLAY + "\n"
    assert len(backend.dataframe_calls) == 1
    program, n, truncate, vertical = backend.dataframe_calls[0]
    assert (n, truncate, vertical) == (20, 0, False)
    assert program.result == "_df4"
    assert program.statements[0] == "_df0 = spark.table('sf1.store_sales')"
    assert backend.calls == []


def test_show_options(connected: tuple[SparkSession, FakeBackend, LocalBridge]) -> None:
    session, backend, _ = connected
    session.sql("SELECT 'text'").show(n=2, truncate=8, vertical=True)
    assert backend.calls == [("SELECT 'text'", 2, 8, True)]


@pytest.mark.parametrize("query", ["DROP TABLE orders", "SELECT 1; DELETE FROM orders", "SELECT ("])
def test_reject_sql_before_backend(
    connected: tuple[SparkSession, FakeBackend, LocalBridge], query: str
) -> None:
    session, backend, _ = connected
    with pytest.raises(PySparkException):
        session.sql(query)
    assert backend.calls == []


@pytest.mark.parametrize("action", ["cache", "checkpoint", "too_many_rows"])
def test_reject_unsupported_actions(
    connected: tuple[SparkSession, FakeBackend, LocalBridge], action: str
) -> None:
    session, backend, _ = connected
    result = session.sql("SELECT 1 AS id")
    with pytest.raises(PySparkException):
        if action == "cache":
            result.cache()
        elif action == "checkpoint":
            result.checkpoint()
        else:
            result.show(1001)
    assert backend.calls == []
    assert backend.dataframe_calls == []


def _request(session_id: str, operation_id: str) -> pb.ExecutePlanRequest:
    request = pb.ExecutePlanRequest(session_id=session_id, operation_id=operation_id)
    request.plan.root.show_string.input.sql.query = "SELECT 1"
    request.plan.root.show_string.num_rows = 20
    return request


@pytest.mark.parametrize(
    ("error", "expected", "condition", "sql_state"),
    [
        (
            FabricRemoteAnalysisError(
                "TABLE_OR_VIEW_NOT_FOUND", "Check the table.", terminal=True,
            ),
            AnalysisException, "TABLE_OR_VIEW_NOT_FOUND", "42P01",
        ),
        (
            FabricRemoteAnalysisError(
                "UNRESOLVED_COLUMN.WITH_SUGGESTION", "Check columns.", terminal=True,
            ),
            AnalysisException, "UNRESOLVED_COLUMN.WITH_SUGGESTION", "42703",
        ),
        (
            FabricRemoteError("Arithmetic failed.", spark_exception="ArithmeticException"),
            ArithmeticException, None, None,
        ),
        (
            FabricRemoteError(
                "Fabric rejected [MLV_NOT_FOUND].",
                spark_exception="AnalysisException", condition="MLV_NOT_FOUND",
            ),
            AnalysisException, "MLV_NOT_FOUND", None,
        ),
    ],
)
def test_remote_failures_raise_typed_spark_exceptions(
    connected: tuple[SparkSession, FakeBackend, LocalBridge],
    error: FabricRemoteError, expected: type[Exception], condition: str | None,
    sql_state: str | None,
) -> None:
    session, backend, _ = connected
    backend.error = error
    with pytest.raises(expected) as raised:
        session.sql("SELECT 1").show()
    assert isinstance(raised.value, SparkConnectGrpcException)
    assert raised.value.getCondition() == condition
    assert raised.value.getSqlState() == sql_state
    assert not raised.value.getMessageParameters()
    assert str(error) in str(raised.value)


@pytest.mark.parametrize(
    "error",
    [
        FabricLivyError("The remote Spark preview failed."),
        FabricRemoteError("Unlisted.", spark_exception="SecretException"),
        FabricLivyError("The remote Spark write failed. Data may have changed."),
    ],
)
def test_unrecognized_and_write_failures_stay_untyped(
    connected: tuple[SparkSession, FakeBackend, LocalBridge], error: FabricLivyError,
) -> None:
    session, backend, _ = connected
    backend.error = error
    with pytest.raises(SparkConnectGrpcException) as raised:
        session.sql("SELECT 1").show()
    assert not isinstance(raised.value, AnalysisException)
    assert raised.value.getCondition() is None
    assert raised.value.getSqlState() is None


def test_plans_deeper_than_the_decoder_fail_with_an_actionable_message(
    connected: tuple[SparkSession, FakeBackend, LocalBridge],
) -> None:
    session, backend, _ = connected
    frame = session.sql("SELECT 1 AS id")
    for index in range(60):
        frame = frame.withColumn(f"c{index}", frame["id"])
    with pytest.raises(PySparkException, match="nests more deeply") as raised:
        frame.show()
    assert "UNIMPLEMENTED" in str(raised.value)
    assert "deserializing" not in str(raised.value)
    assert backend.dataframe_calls == []
    session.sql("SELECT 2 AS id").show()  # The bridge keeps serving the session.
    assert backend.calls[-1][0] == "SELECT 2 AS id"


def test_undecodable_requests_fail_without_running(
    connected: tuple[SparkSession, FakeBackend, LocalBridge],
) -> None:
    _, backend, bridge = connected
    with grpc.secure_channel(
        bridge.connection.split("/")[2].split(";")[0].replace("localhost", "127.0.0.1"),
        grpc.local_channel_credentials(),
    ) as channel:
        call = channel.unary_unary(
            "/spark.connect.SparkConnectService/AnalyzePlan",
            request_serializer=lambda value: value, response_deserializer=lambda value: value,
        )
        with pytest.raises(grpc.RpcError) as raised:
            call(b"\xff\xff\xff", timeout=10)
    assert raised.value.code() == grpc.StatusCode.UNIMPLEMENTED
    assert "could not be decoded" in raised.value.details()
    assert backend.calls == [] and backend.dataframe_calls == []


@pytest.mark.parametrize("dataframe", [False, True])
def test_replay_and_release_never_reexecute(
    connected: tuple[SparkSession, FakeBackend, LocalBridge],
    dataframe: bool,
    tmp_path: Path,
) -> None:
    session, backend, bridge = connected
    bridge._service.adapter_log = AdapterLog(tmp_path / "logs")
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    try:
        session_id = session.session_id
        operation_id = str(uuid4())
        request = _request(session_id, operation_id)
        if dataframe:
            request.plan.root.show_string.input.read.named_table.unparsed_identifier = "t"
        responses = list(stub.ExecutePlan(request))
        repeated = list(stub.ExecutePlan(request))
        assert responses == repeated
        assert len(backend.calls) + len(backend.dataframe_calls) == 1
        reattach = pb.ReattachExecuteRequest(
            session_id=session_id,
            operation_id=operation_id,
            last_response_id=responses[0].response_id,
        )
        assert list(stub.ReattachExecute(reattach)) == responses[1:]
        release = pb.ReleaseExecuteRequest(session_id=session_id, operation_id=operation_id)
        release.release_until.response_id = responses[0].response_id
        stub.ReleaseExecute(release)
        assert list(stub.ReattachExecute(reattach)) == responses[1:]
        release.ClearField("release_until")
        release.release_all.SetInParent()
        stub.ReleaseExecute(release)
        with pytest.raises(grpc.RpcError) as error:
            list(stub.ExecutePlan(request))
        assert error.value.code() == grpc.StatusCode.NOT_FOUND
        assert len(backend.calls) + len(backend.dataframe_calls) == 1
        records = [
            json.loads(line)
            for path in (tmp_path / "logs").glob("*.jsonl")
            for line in path.read_text().splitlines()
        ]
        assert len(records) == 1
        assert records[0]["event"] == "logical_plan"
        assert records[0]["operation_id"] == operation_id
    finally:
        channel.close()


@pytest.mark.parametrize("dataframe", [False, True])
def test_failed_operation_not_reexecuted(
    connected: tuple[SparkSession, FakeBackend, LocalBridge],
    dataframe: bool,
) -> None:
    session, backend, bridge = connected
    backend.error = FabricLivyError("Remote execution failed.")
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    try:
        request = _request(session.session_id, str(uuid4()))
        if dataframe:
            request.plan.root.show_string.input.read.named_table.unparsed_identifier = "t"
        for _ in range(2):
            with pytest.raises(grpc.RpcError):
                list(stub.ExecutePlan(request))
        assert len(backend.calls) + len(backend.dataframe_calls) == 1
    finally:
        channel.close()


def test_local_bridge_rejects_wrong_credential(
    connected: tuple[SparkSession, FakeBackend, LocalBridge],
) -> None:
    session, backend, bridge = connected
    wrong = bridge.connection.split(";token=")[0] + ";token=wrong"
    channel = DefaultChannelBuilder(wrong).toChannel()
    try:
        with pytest.raises(grpc.RpcError) as error:
            list(
                rpc.SparkConnectServiceStub(channel).ExecutePlan(
                    _request(session.session_id, str(uuid4()))
                )
            )
        assert error.value.code() == grpc.StatusCode.UNAUTHENTICATED
        assert backend.calls == []
    finally:
        channel.close()


def test_unexpected_backend_failure_is_redacted_and_replay_is_identical(
    connected: tuple[SparkSession, FakeBackend, LocalBridge], monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    session, backend, bridge = connected
    calls = []

    def fail(*args: object) -> str:
        calls.append(args)
        raise ValueError("private-query-token-data")

    monkeypatch.setattr(backend, "show_sql", fail)
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    request = _request(session.session_id, str(uuid4()))
    errors = []
    try:
        for _ in range(2):
            with pytest.raises(grpc.RpcError) as caught:
                list(stub.ExecutePlan(request, timeout=10))
            errors.append((caught.value.code(), caught.value.details()))
        assert errors[0] == errors[1]
        assert errors[0][0] == grpc.StatusCode.INTERNAL
        assert "private-query-token-data" not in errors[0][1]
        assert "private-query-token-data" not in caplog.text
        assert len(calls) == 1
    finally:
        channel.close()


@pytest.mark.parametrize("method", ["AnalyzePlan", "Config", "ReleaseSession"])
def test_unexpected_unary_backend_errors_do_not_escape_rpc_boundary(
    connected: tuple[SparkSession, FakeBackend, LocalBridge], monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture, method: str,
) -> None:
    session, backend, bridge = connected
    original_close = backend.close

    def fail(*args: object, **kwargs: object) -> str:
        raise ValueError("private-query-token-data")

    if method == "AnalyzePlan":
        request = pb.AnalyzePlanRequest(session_id=session.session_id)
        request.spark_version.SetInParent()
        monkeypatch.setattr(backend, "analyze_dataframe", fail, raising=False)
    elif method == "Config":
        request = pb.ConfigRequest(session_id=session.session_id)
        request.operation.get.keys.append("spark.sql.session.timeZone")
        monkeypatch.setattr(backend, "get_configs", fail, raising=False)
    else:
        request = pb.ReleaseSessionRequest(session_id=session.session_id)
        monkeypatch.setattr(backend, "close", fail)
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    try:
        with pytest.raises(grpc.RpcError) as caught:
            getattr(rpc.SparkConnectServiceStub(channel), method)(request, timeout=10)
        assert caught.value.code() == grpc.StatusCode.INTERNAL
        assert "private-query-token-data" not in caught.value.details()
        assert "private-query-token-data" not in caplog.text
    finally:
        monkeypatch.setattr(backend, "close", original_close)
        channel.close()


def test_release_all_during_execution_discards_result_without_reexecution(
    connected: tuple[SparkSession, FakeBackend, LocalBridge], monkeypatch: pytest.MonkeyPatch,
) -> None:
    session, backend, bridge = connected
    started, finish = threading.Event(), threading.Event()
    original = backend.show_sql

    def blocked(*args: object) -> str:
        started.set()
        assert finish.wait(10), "Test did not release the backend"
        return original(*args)

    monkeypatch.setattr(backend, "show_sql", blocked)
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    request = _request(session.session_id, str(uuid4()))
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(lambda: list(stub.ExecutePlan(request, timeout=10)))
            try:
                assert started.wait(10)
                release = pb.ReleaseExecuteRequest(
                    session_id=session.session_id, operation_id=request.operation_id,
                )
                release.release_all.SetInParent()
                stub.ReleaseExecute(release, timeout=10)
            finally:
                finish.set()
            with pytest.raises(grpc.RpcError) as caught:
                future.result(timeout=10)
            assert caught.value.code() == grpc.StatusCode.NOT_FOUND
        retained = bridge._service.operations[request.operation_id]
        assert retained.responses == ()
        for rpc_request in (request, pb.ReattachExecuteRequest(
            session_id=session.session_id, operation_id=request.operation_id,
        )):
            call = stub.ExecutePlan if isinstance(rpc_request, pb.ExecutePlanRequest) \
                else stub.ReattachExecute
            with pytest.raises(grpc.RpcError) as caught:
                list(call(rpc_request, timeout=10))
            assert caught.value.code() == grpc.StatusCode.NOT_FOUND
        assert len(backend.calls) == 1
    finally:
        finish.set()
        channel.close()


def test_concurrent_duplicate_shares_execution_and_different_work_is_not_retried(
    connected: tuple[SparkSession, FakeBackend, LocalBridge], monkeypatch: pytest.MonkeyPatch,
) -> None:
    session, backend, bridge = connected
    started, finish = threading.Event(), threading.Event()
    duplicate_waiting = threading.Event()
    original = backend.show_sql
    original_stream = bridge._service._stream

    def blocked(*args: object) -> str:
        started.set()
        assert finish.wait(10), "Test did not release the backend"
        return original(*args)

    monkeypatch.setattr(backend, "show_sql", blocked)

    def stream(
        operation: Any, context: grpc.ServicerContext, last_response_id: str = "",
    ) -> Iterator[pb.ExecutePlanResponse]:
        if not operation.ready.is_set():
            duplicate_waiting.set()
        yield from original_stream(operation, context, last_response_id)

    monkeypatch.setattr(bridge._service, "_stream", stream)
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    request = _request(session.session_id, str(uuid4()))
    other = _request(session.session_id, str(uuid4()))
    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            first = executor.submit(lambda: list(stub.ExecutePlan(request, timeout=10)))
            try:
                assert started.wait(10)
                duplicate = executor.submit(lambda: list(stub.ExecutePlan(request, timeout=10)))
                assert duplicate_waiting.wait(10), "Duplicate did not attach to in-flight work"
                with pytest.raises(grpc.RpcError) as caught:
                    list(stub.ExecutePlan(other, timeout=10))
                assert caught.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
            finally:
                finish.set()
            assert first.result(timeout=10) == duplicate.result(timeout=10)
        with pytest.raises(grpc.RpcError) as caught:
            list(stub.ExecutePlan(other, timeout=10))
        assert caught.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
        assert len(backend.calls) == 1
    finally:
        finish.set()
        channel.close()


def test_replay_rejects_changed_plan_and_stale_response_position(
    connected: tuple[SparkSession, FakeBackend, LocalBridge],
) -> None:
    session, backend, bridge = connected
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    request = _request(session.session_id, str(uuid4()))
    try:
        responses = list(stub.ExecutePlan(request, timeout=10))
        request.plan.root.show_string.input.sql.query = "SELECT 2"
        with pytest.raises(grpc.RpcError) as caught:
            list(stub.ExecutePlan(request, timeout=10))
        assert caught.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        reattach = pb.ReattachExecuteRequest(
            session_id=session.session_id, operation_id=request.operation_id,
            last_response_id=str(uuid4()),
        )
        with pytest.raises(grpc.RpcError) as caught:
            list(stub.ReattachExecute(reattach, timeout=10))
        assert caught.value.code() == grpc.StatusCode.NOT_FOUND
        reattach.last_response_id = responses[-1].response_id
        assert list(stub.ReattachExecute(reattach, timeout=10)) == []
        assert len(backend.calls) == 1
    finally:
        channel.close()
