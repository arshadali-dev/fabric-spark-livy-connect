"""Offline reattach tests for LivyClient against a stateful simulated Fabric Livy service.

Each simulated session keeps a persistent interpreter namespace, so generated code runs
for real between clients. A ``SimulatedCrash`` ends a simulated client at a chosen
persist point without running any further client code, as a killed process would.
"""

from __future__ import annotations

import base64
import io
import json
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager, redirect_stdout
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from azure.core.credentials import AccessToken
from test_livy import Response

from fabric.spark.livy.connect import livy, session_reattach, session_reuse
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import DataFramePreview
from fabric.spark.livy.connect.errors import (
    FabricLivyError,
    FabricReattachError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
)
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.remote_state import RemoteObject
from fabric.spark.livy.connect.session_reattach import Record, RecordStore, parse_record
from fabric.spark.livy.connect.streaming import CompiledStreamStart, StreamCommand
from fabric.spark.livy.connect.writes import CompiledWrite

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
SECRET = "private-reattach-signature"
SCOPES = ("https://api.fabric.microsoft.com/.default",)
PERSIST_LEVEL = (True, True, False, True, 1)


def identity_token() -> str:
    claims = {
        "tid": "33333333-3333-4333-8333-333333333333",
        "oid": "44444444-4444-4444-8444-444444444444",
        "appid": "55555555-5555-4555-8555-555555555555",
    }
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"e30.{encoded}.{SECRET}"


class Credential:
    scopes = SCOPES

    def get_token(self, *scopes: str, **kwargs: Any) -> AccessToken:
        return AccessToken(identity_token(), 4_000_000_000)


class SimulatedCrash(BaseException):
    """Ends a simulated client; no further client code (or record write) runs."""


# Simulated Fabric driver ---------------------------------------------------------


class FakeRdd:
    def __init__(self) -> None:
        self.unpersisted = False

    def unpersist(self, blocking: bool = False) -> None:
        self.unpersisted = True


class FakeFrame:
    def __init__(self) -> None:
        self.storage: Any = None
        self.checkpoint_rdd = FakeRdd()

    def persist(self, level: Any) -> FakeFrame:
        self.storage = level
        return self

    def unpersist(self, blocking: bool = False) -> None:
        self.storage = None

    def localCheckpoint(self, eager: bool = True, storageLevel: Any = None) -> FakeFrame:
        checkpointed = FakeFrame()
        checkpointed.storage = storageLevel or "checkpoint"
        return checkpointed

    def logicalPlan(self) -> FakeFrame:
        return self

    def rdd(self) -> FakeRdd:
        return self.checkpoint_rdd

    def collect(self) -> list[Any]:
        return []

    @property
    def _jdf(self) -> FakeFrame:
        return self

    def showString(self, n: int, truncate: int, vertical: bool) -> str:
        return "+---+\n|  x|\n+---+\n"


class FakeQuery:
    def __init__(self, name: str | None) -> None:
        self.id, self.runId, self.name = str(uuid4()), str(uuid4()), name
        self.isActive = True

    def stop(self) -> None:
        self.isActive = False

    @property
    def status(self) -> dict[str, Any]:
        return {"message": "Active", "isDataAvailable": False, "isTriggerActive": self.isActive}


class FakeWriter:
    def __init__(self, name: str | None = None) -> None:
        self.name = name

    def start(self) -> FakeQuery:
        return FakeQuery(self.name)


class FakeSpark:
    def __init__(self) -> None:
        self.functions: set[str] = set()
        self.catalog = SimpleNamespace(
            functionExists=lambda name: name.lower() in self.functions,
            setCurrentDatabase=lambda name: None,
        )
        self.udf = SimpleNamespace(register=lambda name, f: self.functions.add(name.lower()))
        self.streams = SimpleNamespace(active=[])

    def sql(self, query: str) -> FakeFrame:
        match = re.fullmatch(r"DROP TEMPORARY FUNCTION IF EXISTS `(\w+)`", query)
        if match:
            self.functions.discard(match[1].lower())
        return FakeFrame()


@dataclass
class FakeSession:
    id: str
    name: str | None
    state: str = "idle"
    namespace: dict[str, Any] = field(default_factory=dict)
    statements: dict[int, dict[str, Any]] = field(default_factory=dict)
    pending: dict[int, str] = field(default_factory=dict)


class FakeFabric:
    def __init__(self) -> None:
        self.sessions: dict[str, FakeSession] = {}
        self.calls: list[tuple[str, str, Any]] = []
        self.codes: list[str] = []
        self.hooks: list[Callable[[str, str, Any], Response | None]] = []
        self.hold = False
        self.hide_names = False
        self.delete_status = 200
        self.counter = 0
        # HC: allocation ID -> (shared session ID, REPL ID, REPL interpreter, state).
        self.allocations: dict[str, dict[str, Any]] = {}
        self.shared: dict[str | None, str] = {}

    def request(self, method: str, url: str, **kwargs: Any) -> Response:
        path = url.split("/livyapi/versions/2023-12-01", 1)[1]
        payload = kwargs.get("json")
        self.calls.append((method, path, payload))
        for hook in list(self.hooks):
            response = hook(method, path, payload)
            if response is not None:
                return response
        return self.route(method, path, payload)

    def route(self, method: str, path: str, payload: Any) -> Response:
        if path.startswith("/highConcurrencySessions"):
            return self.route_hc(method, path, payload)
        if method == "POST" and path == "/sessions":
            self.counter += 1
            session = FakeSession(f"s{self.counter}", payload.get("name"))
            session.namespace = {
                "spark": FakeSpark(), "FakeFrame": FakeFrame, "FakeWriter": FakeWriter,
                "_writes": [],
            }
            self.sessions[session.id] = session
            return Response({"id": session.id, "artifactId": "artifact"}, 202)
        listing = re.fullmatch(r"/sessions\?\$top=(\d+)&\$skip=(\d+)", path)
        if method == "GET" and listing:
            items = [
                {"id": item.id, "name": None if self.hide_names else item.name,
                 "livyState": item.state, "submitterName": "other user"}
                for item in self.sessions.values()
            ]
            top, skip = int(listing[1]), int(listing[2])
            return Response({
                "items": items[skip:skip + top], "pageSize": top,
                "totalCountOfMatchedItems": len(items),
            })
        parts = path.strip("/").split("/")
        found = self.sessions.get(parts[1]) if len(parts) > 1 else None
        if found is None:
            return Response({}, 404)
        session = found
        if len(parts) == 2:
            if method == "DELETE":
                if self.delete_status != 200:
                    return Response({}, self.delete_status)
                session.state = "killed"
                session.namespace.clear()
                return Response({})
            body: dict[str, Any] = {"id": session.id, "state": session.state}
            if session.name is not None and not self.hide_names:
                body["name"] = session.name
            return Response(body)
        if method == "POST" and parts[2:] == ["statements"]:
            statement_id = len(session.statements)
            self.codes.append(payload["code"])
            if self.hold:
                session.statements[statement_id] = {"id": statement_id, "state": "running"}
                session.pending[statement_id] = payload["code"]
            else:
                session.statements[statement_id] = self.execute(
                    session, payload["code"], statement_id,
                )
            return Response({"id": statement_id})
        if method == "GET" and len(parts) == 4 and parts[2] == "statements":
            statement = session.statements.get(int(parts[3]))
            return Response(statement) if statement is not None else Response({}, 404)
        raise AssertionError(f"Unexpected request: {method} {path}")

    def route_hc(self, method: str, path: str, payload: Any) -> Response:
        parts = path.strip("/").split("/")
        if method == "POST" and len(parts) == 1:
            tag = payload.get("sessionTag")
            shared = self.shared.setdefault(tag, str(uuid4()))
            allocation = str(uuid4())
            repl = FakeSession(str(uuid4()), None)
            repl.namespace = {
                "spark": FakeSpark(), "FakeFrame": FakeFrame, "FakeWriter": FakeWriter,
                "_writes": [],
            }
            self.allocations[allocation] = {
                "sessionId": shared, "replId": repl.id, "repl": repl, "state": "Idle",
                "tag": tag,
            }
            return Response({"id": allocation, "state": "NotStarted"}, 202)
        if len(parts) == 2:
            entry = self.allocations.get(parts[1])
            if entry is None:
                return Response({}, 404)
            if method == "DELETE":
                if self.delete_status != 200:
                    return Response({}, self.delete_status)
                entry["state"] = "Deleting"
                entry["repl"].namespace.clear()
                return Response({})
            return Response({
                "id": parts[1], "state": entry["state"], "sessionId": entry["sessionId"],
                "replId": entry["replId"], "sessionTag": entry["tag"],
            })
        entry = next((
            item for item in self.allocations.values()
            if parts[1:4] == [item["sessionId"], "repls", item["replId"]]
            and item["state"] == "Idle"
        ), None)
        if entry is None:
            return Response({}, 404)
        repl = entry["repl"]
        tail = parts[4:]
        if method == "POST" and tail == ["statements"]:
            statement_id = len(repl.statements)
            self.codes.append(payload["code"])
            if self.hold:
                repl.statements[statement_id] = {"id": statement_id, "state": "running"}
                repl.pending[statement_id] = payload["code"]
            else:
                repl.statements[statement_id] = self.execute(repl, payload["code"], statement_id)
            return Response({"id": statement_id})
        if method == "GET" and len(tail) == 2 and tail[0] == "statements":
            statement = repl.statements.get(int(tail[1]))
            return Response(statement) if statement is not None else Response({}, 404)
        raise AssertionError(f"Unexpected HC request: {method} {path}")

    def repl(self, allocation: str) -> FakeSession:
        session: FakeSession = self.allocations[allocation]["repl"]
        return session

    @staticmethod
    def execute(session: FakeSession, code: str, statement_id: int) -> dict[str, Any]:
        output = io.StringIO()
        try:
            with redirect_stdout(output):
                exec(compile(code, "<fabric>", "exec"), session.namespace)
        except Exception as error:
            return {"id": statement_id, "state": "available", "output": {
                "status": "error", "ename": type(error).__name__, "evalue": str(error),
            }}
        return {"id": statement_id, "state": "available", "output": {
            "status": "ok", "data": {"text/plain": output.getvalue()},
        }}

    def release(self) -> None:
        self.hold = False
        repls = [entry["repl"] for entry in self.allocations.values()]
        for session in [*self.sessions.values(), *repls]:
            for statement_id, code in list(session.pending.items()):
                session.statements[statement_id] = self.execute(session, code, statement_id)
                del session.pending[statement_id]

    def session(self, index: int = 1) -> FakeSession:
        return self.sessions[f"s{index}"]

    def paths(self) -> list[tuple[str, str]]:
        return [(method, path) for method, path, _ in self.calls]


class Transport:
    def __init__(self, fabric: FakeFabric) -> None:
        self.fabric = fabric
        self.trust_env = True
        self.closed = False

    def request(self, method: str, url: str, **kwargs: Any) -> Response:
        return self.fabric.request(method, url, **kwargs)

    def close(self) -> None:
        self.closed = True


@pytest.fixture(autouse=True)
def isolated_slot_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clients in different tests model different processes."""
    monkeypatch.setattr(session_reattach, "_ACTIVE_SLOTS", set())


@pytest.fixture
def cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "cache"
    sessions = root / "fabric-spark-livy-connect" / "sessions"
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: sessions)
    monkeypatch.setattr(session_reattach, "cache_directory", lambda: sessions)
    return root


@pytest.fixture
def fabric(monkeypatch: pytest.MonkeyPatch, cache: Path) -> FakeFabric:
    remote = FakeFabric()
    monkeypatch.setattr(livy.requests, "Session", lambda: Transport(remote))
    return remote


def make(mode: str = "auto", **changes: Any) -> LivyClient:
    config = FabricConfig(
        WORKSPACE, LAKEHOUSE, livy_client="custom", reattach=mode,
        session_timeout=3, execution_timeout=3, request_timeout=2, poll_interval=0.01,
        **changes,
    )
    return LivyClient(config, Credential(), scopes=SCOPES)


def kill(client: LivyClient) -> None:
    """End a client as process death would: release OS resources, write nothing."""
    store, guard = client._store, client._guard
    client._store = client._guard = None
    client._closed = True
    if store is not None:
        store.close()
    if guard is not None:
        guard.release()


def record(cache: Path) -> Record:
    files = list((cache / "fabric-spark-livy-connect" / "reattach").glob("*.json"))
    assert len(files) == 1, files
    return parse_record(files[0].read_bytes())


def record_bytes(cache: Path) -> bytes:
    return b"".join(
        path.read_bytes()
        for path in (cache / "fabric-spark-livy-connect" / "reattach").glob("*.json")
    )


@contextmanager
def crash_after_writes(monkeypatch: pytest.MonkeyPatch, count: int) -> Iterator[None]:
    original = RecordStore.write
    writes = [0]

    def write(self: RecordStore, value: Record) -> None:
        writes[0] += 1
        if writes[0] > count:
            raise SimulatedCrash()
        original(self, value)

    monkeypatch.setattr(RecordStore, "write", write)
    try:
        yield
    finally:
        monkeypatch.setattr(RecordStore, "write", original)


def write(client: LivyClient) -> None:
    client.execute_write(CompiledWrite(("_writes.append(1)",)))


def persist(client: LivyClient) -> RemoteObject:
    obj = RemoteObject(str(uuid4()), "_fabric_owned_" + uuid4().hex)
    client.remote_state(
        "persist", obj, DataFramePreview(("_df0 = FakeFrame()",), "_df0"), level=PERSIST_LEVEL,
    )
    return obj


def local_checkpoint(client: LivyClient) -> RemoteObject:
    obj = RemoteObject(
        str(uuid4()), "_fabric_owned_" + uuid4().hex, checkpoint=True, local_checkpoint=True,
    )
    client.remote_state(
        "checkpoint", obj, DataFramePreview(("_df0 = FakeFrame()",), "_df0"),
        local=True, eager=False,
    )
    return obj


def register(client: LivyClient, name: str = "my_udf") -> None:
    client.register_python_function(
        name, DataFramePreview((f"spark.udf.register({name!r}, None)",), "None"),
    )


def start(client: LivyClient, name: str | None = "q1") -> tuple[str, str, str | None]:
    return client.start_stream(
        CompiledStreamStart((f"_writer = FakeWriter({name!r})",), "_writer.start()", name),
    )


def show(client: LivyClient) -> str:
    return client.show_sql("SELECT 1", 5, 20, False)


def lose_write_acknowledgement(
    fabric: FakeFabric, monkeypatch: pytest.MonkeyPatch, client: LivyClient,
) -> None:
    """The write reaches Fabric, then the client dies before recording its statement ID."""

    def crash(method: str, path: str, payload: Any) -> Response | None:
        if method == "POST" and path.endswith("/statements"):
            fabric.route(method, path, payload)
            raise SimulatedCrash()
        return None

    fabric.hooks.append(crash)
    with crash_after_writes(monkeypatch, 1), pytest.raises(SimulatedCrash):
        write(client)
    fabric.hooks.clear()
    kill(client)


# reattach="off" is a strict no-op ------------------------------------------------


def test_off_mode_creates_no_files_generates_no_registry_code_and_keeps_requests(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make("off", allow_python_udfs=True, allow_streaming=True)
    assert fabric.calls == []
    with pytest.raises(FabricReattachError, match="requires reattach"):
        client.attach()
    with pytest.raises(FabricReattachError, match="requires reattach"):
        client.detach()
    assert fabric.calls == []
    show(client)
    write(client)
    obj = persist(client)
    client.remote_state("remove", obj, blocking=True)
    register(client)
    query = start(client)
    client.stream_command(StreamCommand("stop", query=(query[0], query[1])))
    client.close()
    assert fabric.calls[0] == ("POST", "/sessions", {"kind": "pyspark"})
    assert fabric.paths()[:4] == [
        ("POST", "/sessions"), ("GET", "/sessions/s1"),
        ("POST", "/sessions/s1/statements"), ("GET", "/sessions/s1/statements/0"),
    ]
    assert not any("?" in path for _, path in fabric.paths())
    assert len(fabric.codes) == 9
    for code in fabric.codes:
        assert "_fabric_reattach" not in code and "_fabric_registry" not in code
    assert "_fabric_reattach" not in fabric.session().namespace
    assert fabric.calls[-1][:2] == ("DELETE", "/sessions/s1")
    assert not cache.exists() or not any(cache.rglob("*"))


# Owned remote objects ------------------------------------------------------------


@pytest.mark.parametrize("create", [persist, local_checkpoint])
def test_owned_objects_are_released_at_close(
    fabric: FakeFabric, cache: Path, create: Callable[[LivyClient], RemoteObject],
) -> None:
    client = make("off")
    obj = create(client)
    namespace = fabric.session().namespace
    frame = namespace[obj.variable]
    rdd = namespace.get(obj.variable + "_checkpoint_rdd")
    assert frame.storage is not None
    assert (rdd is not None) == obj.local_checkpoint
    submitted = len(fabric.codes)
    client.close()
    assert len(fabric.codes) == submitted + 1 and obj.variable in fabric.codes[-1]
    assert frame.storage is None
    assert rdd is None or rdd.unpersisted
    assert fabric.paths()[-1] == ("DELETE", "/sessions/s1")


def test_removed_object_is_not_released_again_at_close(fabric: FakeFabric, cache: Path) -> None:
    client = make("off")
    obj = persist(client)
    frame = fabric.session().namespace[obj.variable]
    client.remote_state("remove", obj, blocking=True)
    assert frame.storage is None and obj.variable not in fabric.session().namespace
    submitted = len(fabric.codes)
    client.close()
    assert len(fabric.codes) == submitted
    assert fabric.paths()[-1] == ("DELETE", "/sessions/s1")


def test_removed_checkpoint_stays_owned_until_close(fabric: FakeFabric, cache: Path) -> None:
    client = make("off")
    obj = local_checkpoint(client)
    namespace = fabric.session().namespace
    frame, rdd = namespace[obj.variable], namespace[obj.variable + "_checkpoint_rdd"]
    client.remote_state("remove", obj, blocking=True)
    # Another checkpoint or a view may still depend on the backing RDD.
    assert frame.storage is not None and not rdd.unpersisted
    client.close()
    assert frame.storage is None and rdd.unpersisted


@pytest.mark.parametrize("create", [persist, local_checkpoint])
def test_analysis_error_is_fatal_once_the_client_owns_remote_state(
    fabric: FakeFabric, cache: Path, create: Callable[[LivyClient], RemoteObject],
) -> None:
    class AnalysisException(Exception):
        """The simulated driver reports the exception's type name to the client."""

    def missing(query: str) -> FakeFrame:
        raise AnalysisException("[TABLE_OR_VIEW_NOT_FOUND] The table cannot be found.")

    client = make("off")
    create(client)
    spark = fabric.session().namespace["spark"]
    original = spark.sql
    spark.sql = missing
    with pytest.raises(FabricLivyError, match="TABLE_OR_VIEW_NOT_FOUND"):
        show(client)
    spark.sql = original
    submitted = len(fabric.codes)
    with pytest.raises(FabricLivyError, match="prior operation failed"):
        show(client)
    assert len(fabric.codes) == submitted
    with pytest.raises(FabricLivyError, match="cleanup could not be confirmed"):
        client.close()
    assert fabric.paths()[-1] == ("DELETE", "/sessions/s1")


# Creation (B1), marker (B4) and records -------------------------------------------


def test_auto_on_an_empty_slot_journals_creation_and_writes_the_marker(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make()
    snapshot = client.attach()
    info = snapshot.info
    assert (info.mode, info.attached, info.created_new, info.livy_session_id) == (
        "auto", False, True, "s1",
    )
    saved = record(cache)
    assert saved.phase == "ready" and saved.livy_session_id == "s1"
    assert fabric.calls[0][2]["name"] == saved.session_name
    assert fabric.session().namespace["_fabric_reattach"]["attachment_id"] == saved.attachment_id
    # The expected marker is never sent; probes only return the stored one.
    probes = [code for code in fabric.codes if "_fabric_reattach" in code]
    assert len(probes) == 1 and saved.attachment_id in probes[0]
    assert SECRET.encode() not in record_bytes(cache)
    client.close()
    assert ("DELETE", "/sessions/s1") in fabric.paths()
    assert not list((cache / "fabric-spark-livy-connect" / "reattach").glob("*.json"))


def test_require_never_creates_and_same_process_slot_is_exclusive(
    fabric: FakeFabric, cache: Path,
) -> None:
    with pytest.raises(FabricReattachError, match="never creates one"):
        make("require").attach()
    assert fabric.calls == []
    first = make()
    first.attach()
    second = make()
    with pytest.raises(FabricReattachError, match="already uses this reattach slot"):
        second.attach()
    second.close()
    first.close()


def test_detach_then_require_restores_verified_state(fabric: FakeFabric, cache: Path) -> None:
    client = make(allow_python_udfs=True, allow_streaming=True)
    client.attach()
    persist(client)
    register(client)
    query = start(client)
    client._selected_database = "sales"
    show(client)
    client.detach()
    assert client._closed and client._store is None
    assert ("DELETE", "/sessions/s1") not in fabric.paths()
    assert record(cache).phase == "ready" and record(cache).in_flight is None

    attached = make("require", allow_python_udfs=True, allow_streaming=True)
    snapshot = attached.attach()
    info = snapshot.info
    assert (info.attached, info.created_new, info.livy_session_id, info.fenced) == (
        True, False, "s1", False,
    )
    assert info.restored == session_reattach.RestoredState(1, 1, 1, 0)
    assert snapshot.default_schema == "sales" and snapshot.functions == {"my_udf"}
    assert snapshot.streams == ((query[0], query[1], "q1"),)
    assert attached._stream_runs == {(query[0], query[1])}
    assert attached._state_touched and attached._stream_session
    result = attached.stream_command(StreamCommand("stop", query=(query[0], query[1])))
    assert result == {"ok": True}
    registry = fabric.session().namespace["_fabric_reattach"]["streams"]
    assert all(entry[3] for entry in registry.values())
    attached.close()
    assert ("DELETE", "/sessions/s1") in fabric.paths()


def test_tracked_mutations_update_the_registry_in_the_same_statement(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make(allow_python_udfs=True, allow_streaming=True)
    client.attach()
    before = len(fabric.codes)
    obj = persist(client)
    register(client)
    start(client)
    client.remote_state("remove", obj, blocking=True)
    codes = fabric.codes[before:]
    assert ".persist(" in codes[0] and "_fabric_reattach" in codes[0]
    assert "spark.udf.register" in codes[1] and "_fabric_reattach" in codes[1]
    assert "_query = _writer.start()" in codes[2] and "_fabric_reattach" in codes[2]
    assert "del globals()" in codes[3] and "_fabric_reattach" in codes[3]
    registry = fabric.session().namespace["_fabric_reattach"]
    assert registry["objects"] == {} and list(registry["functions"].values()) == ["my_udf"]
    assert len(registry["streams"]) == 1
    saved = record(cache)
    assert saved.python_udfs and saved.streaming and saved.in_flight is None
    assert saved.last_disposition is not None and saved.last_disposition.kind == "cache"
    client.close()


# Crashes at each persist point (B1/B2) -------------------------------------------


def test_crash_before_session_post_is_unresolved_until_new(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    with crash_after_writes(monkeypatch, 1), pytest.raises(SimulatedCrash):
        fabric.hooks.append(
            lambda method, path, payload: (_ for _ in ()).throw(SimulatedCrash())
            if (method, path) == ("POST", "/sessions") else None,
        )
        client.attach()
    fabric.hooks.clear()
    kill(client)
    assert record(cache).phase == "creating" and fabric.sessions == {}
    # A just-created session is not listed immediately, so zero matches is not proof.
    with pytest.raises(FabricReattachError, match="unconfirmed outcome"):
        make().attach()
    assert record(cache).phase == "creating"
    replacement = make("new")
    info = replacement.attach().info
    assert (info.created_new, info.discarded_reason) == (True, "creation_unresolved")
    replacement.close()


def test_lost_session_creation_reply_is_recovered_by_unique_name(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def lose_reply(method: str, path: str, payload: Any) -> Response | None:
        if (method, path) == ("POST", "/sessions"):
            fabric.route(method, path, payload)
            raise SimulatedCrash()
        return None

    client = make()
    fabric.hooks.append(lose_reply)
    with crash_after_writes(monkeypatch, 1), pytest.raises(SimulatedCrash):
        client.attach()
    fabric.hooks.clear()
    kill(client)
    assert record(cache).phase == "creating"
    assert "_fabric_reattach" not in fabric.session().namespace
    attached = make()
    info = attached.attach().info
    assert (info.attached, info.livy_session_id) == (True, "s1")
    assert fabric.session().namespace["_fabric_reattach"]["attachment_id"] == (
        record(cache).attachment_id
    )
    assert len(fabric.sessions) == 1
    attached.close()


def test_ambiguous_or_unavailable_name_lookup_fails_closed(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    with crash_after_writes(monkeypatch, 1), pytest.raises(SimulatedCrash):
        fabric.hooks.append(
            lambda method, path, payload: (_ for _ in ()).throw(SimulatedCrash())
            if (method, path) == ("POST", "/sessions") else None,
        )
        client.attach()
    fabric.hooks.clear()
    kill(client)
    name = record(cache).session_name
    for index in (1, 2):
        fabric.sessions[f"x{index}"] = FakeSession(f"x{index}", name)
    with pytest.raises(FabricReattachError, match="unconfirmed outcome"):
        make().attach()
    del fabric.sessions["x2"]
    fabric.hooks.append(
        lambda method, path, payload: Response({}, 400) if "?" in path else None,
    )
    with pytest.raises(FabricReattachError, match="unconfirmed outcome"):
        make().attach()


def test_crash_after_creation_before_marker_attaches_and_writes_the_marker(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    with crash_after_writes(monkeypatch, 2), pytest.raises(SimulatedCrash):
        client.attach()
    kill(client)
    assert record(cache).phase == "created"
    attached = make()
    info = attached.attach().info
    assert (info.attached, info.created_new, info.livy_session_id) == (True, False, "s1")
    assert record(cache).phase == "ready"
    attached.close()


@pytest.mark.parametrize("point", ["before_post", "lost_ack"])
def test_unacknowledged_write_is_unknown_fenced_and_never_reexecuted(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch, point: str,
) -> None:
    client = make()
    client.attach()

    def crash(method: str, path: str, payload: Any) -> Response | None:
        if method == "POST" and path.endswith("/statements"):
            if point == "lost_ack":
                fabric.route(method, path, payload)
            raise SimulatedCrash()
        return None

    fabric.hooks.append(crash)
    with crash_after_writes(monkeypatch, 1), pytest.raises(SimulatedCrash):
        write(client)
    fabric.hooks.clear()
    kill(client)
    saved = record(cache)
    assert saved.in_flight is not None and saved.in_flight.statement_id is None
    assert saved.in_flight.kind == "write" and saved.in_flight.mutation
    executed = len(fabric.session().namespace["_writes"])
    assert executed == (1 if point == "lost_ack" else 0)

    attached = make()
    info = attached.attach().info
    assert info.previous_operation == session_reattach.PreviousOperation("write", "unknown")
    assert info.fenced
    assert len(fabric.session().namespace["_writes"]) == executed
    with pytest.raises(FabricUnknownOutcomeError, match="fenced"):
        write(attached)
    with pytest.raises(FabricUnknownOutcomeError, match="fenced"):
        show(attached)
    assert record(cache).previous is not None
    attached.detach()

    still = make()
    assert still.attach().info.fenced
    info = still.acknowledge_reattach()
    assert info.fenced is False and record(cache).previous is None
    write(still)
    assert len(fabric.session().namespace["_writes"]) == executed + 1
    still.close()


def test_completed_write_with_lost_reply_is_recovered_as_succeeded(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    client.attach()
    with crash_after_writes(monkeypatch, 2), pytest.raises(SimulatedCrash):
        write(client)
    kill(client)
    in_flight = record(cache).in_flight
    assert in_flight is not None and in_flight.statement_id == 1
    attached = make()
    info = attached.attach().info
    assert info.previous_operation == session_reattach.PreviousOperation("write", "succeeded")
    assert not info.fenced
    assert record(cache).last_disposition.outcome == "succeeded"  # type: ignore[union-attr]
    write(attached)
    assert len(fabric.session().namespace["_writes"]) == 2
    attached.close()


@pytest.mark.parametrize("name", ["q1", None])
def test_stream_start_outcome_is_recovered_from_the_typed_result(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch, name: str | None,
) -> None:
    client = make(allow_streaming=True)
    client.attach()
    with crash_after_writes(monkeypatch, 2), pytest.raises(SimulatedCrash):
        start(client, name)
    kill(client)
    attached = make(allow_streaming=True)
    snapshot = attached.attach()
    assert snapshot.info.previous_operation == session_reattach.PreviousOperation(
        "stream_start", "succeeded",
    )
    assert not snapshot.info.fenced and len(snapshot.streams) == 1
    query = snapshot.streams[0]
    assert query[2] == name
    assert attached.stream_command(StreamCommand("status", query=query[:2]))["active"] is True
    attached.close()


@pytest.mark.parametrize("outcome", ["error", "missing", "running"])
def test_statement_outcomes_failed_unknown_and_still_running(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch, outcome: str,
) -> None:
    client = make()
    client.attach()
    statement = CompiledWrite(("raise RuntimeError('remote failure')",)) if outcome == "error" \
        else CompiledWrite(("_writes.append(1)",))
    fabric.hold = outcome == "running"
    with crash_after_writes(monkeypatch, 2), pytest.raises(SimulatedCrash):
        client.execute_write(statement)
    kill(client)
    if outcome == "missing":
        fabric.session().statements.clear()
    attached = make()
    if outcome == "running":
        with pytest.raises(FabricReattachError, match="still running"):
            attached.attach()
        assert record(cache).in_flight is not None
        fabric.release()
        attached = make()
        info = attached.attach().info
        assert info.previous_operation == session_reattach.PreviousOperation("write", "succeeded")
        assert not info.fenced
    else:
        info = attached.attach().info
        expected = "failed" if outcome == "error" else "unknown"
        assert info.previous_operation == session_reattach.PreviousOperation("write", expected)
        assert info.fenced
        assert record(cache).previous.outcome == expected  # type: ignore[union-attr]
    attached.close()


def test_read_with_unknown_outcome_is_reported_but_not_fenced(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    client.attach()
    with crash_after_writes(monkeypatch, 1), pytest.raises(SimulatedCrash):
        show(client)
    in_flight = record(cache).in_flight
    assert in_flight is not None and in_flight.kind == "read"
    kill(client)
    info = make().attach().info
    assert info.previous_operation == session_reattach.PreviousOperation("read", "unknown")
    assert not info.fenced
    saved = record(cache)
    assert saved.in_flight is None and saved.previous is None
    # An unknown read outcome is reported but never recorded as a disposition.
    assert saved.last_disposition is None or saved.last_disposition.op_id != in_flight.op_id


def test_failed_read_is_recorded_as_failed_disposition(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    client.attach()

    def fail(query: str) -> FakeFrame:
        raise RuntimeError("remote read failure")

    fabric.session().namespace["spark"].sql = fail
    with crash_after_writes(monkeypatch, 2), pytest.raises(SimulatedCrash):
        show(client)
    in_flight = record(cache).in_flight
    assert in_flight is not None and in_flight.kind == "read"
    assert in_flight.statement_id is not None
    kill(client)
    info = make().attach().info
    assert info.previous_operation == session_reattach.PreviousOperation("read", "failed")
    assert not info.fenced
    saved = record(cache)
    assert saved.in_flight is None and saved.previous is None
    assert saved.last_disposition == session_reattach.Disposition(
        in_flight.op_id, "read", "failed",
    )


def test_fenced_attach_after_a_stale_verify_still_reports_the_write(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    client.attach()
    lose_write_acknowledgement(fabric, monkeypatch, client)
    fabric.hold = True
    with pytest.raises(FabricReattachError, match="could not be verified"):
        make().attach()
    saved = record(cache)
    assert saved.in_flight is not None and saved.in_flight.kind == "verify"
    assert saved.previous is not None and saved.previous.kind == "write"
    fabric.release()
    attached = make()
    info = attached.attach().info
    assert info.fenced
    assert info.previous_operation == session_reattach.PreviousOperation("write", "unknown")
    attached.close()


def test_interrupted_statement_persists_uncertain_health_and_fences(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make()
    client.attach()

    def interrupt(method: str, path: str, payload: Any) -> Response | None:
        if method == "GET" and "/statements/" in path:
            raise KeyboardInterrupt
        return None

    fabric.hooks.append(interrupt)
    with pytest.raises(KeyboardInterrupt):
        write(client)
    fabric.hooks.clear()
    assert record(cache).health == "uncertain" and record(cache).in_flight is not None
    client.detach()
    info = make().attach().info
    assert info.fenced and info.previous_operation is not None


# Mode rules, marker, deletion and capabilities (B4/B7) -----------------------------


def test_marker_mismatch_refuses_and_new_never_deletes(fabric: FakeFabric, cache: Path) -> None:
    client = make()
    client.attach()
    client.detach()
    fabric.session().namespace["_fabric_reattach"]["attachment_id"] = str(uuid4())
    for mode in ("auto", "require"):
        refused = make(mode)
        with pytest.raises(FabricReattachError, match="ownership marker") as error:
            refused.attach()
        assert error.value.session_id == "s1"
        refused.close()
    assert ("DELETE", "/sessions/s1") not in fabric.paths()
    assert record(cache).livy_session_id == "s1"
    replacement = make("new")
    info = replacement.attach().info
    assert (info.discarded_reason, info.previous_livy_session_id) == ("marker_mismatch", "s1")
    assert ("DELETE", "/sessions/s1") not in fabric.paths()
    assert fabric.session(1).state == "idle" and info.livy_session_id == "s2"
    replacement.close()


def test_missing_marker_after_interpreter_restart_is_refused(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make()
    client.attach()
    client.detach()
    del fabric.session().namespace["_fabric_reattach"]
    with pytest.raises(FabricReattachError, match="ownership marker"):
        make().attach()


def test_new_deletes_only_a_verified_session_and_retries_unconfirmed_cleanup(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make()
    client.attach()
    client.detach()
    fabric.delete_status = 500
    with pytest.raises(FabricReattachError, match="cleanup record was kept") as error:
        make("new").attach()
    assert error.value.session_id == "s1" and record(cache).phase == "cleanup"
    with pytest.raises(FabricReattachError, match="retry its cleanup"):
        make("auto").attach()
    fabric.delete_status = 200
    replacement = make("new")
    info = replacement.attach().info
    assert (info.discarded_reason, info.previous_livy_session_id) == ("abandoned", "s1")
    assert fabric.session(1).state == "killed" and info.livy_session_id == "s2"
    replacement.close()


def test_new_keeps_an_unresolved_write_through_an_unconfirmed_cleanup(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    client.attach()
    lose_write_acknowledgement(fabric, monkeypatch, client)
    unknown = session_reattach.PreviousOperation("write", "unknown")
    fabric.delete_status = 503
    with pytest.raises(FabricReattachError, match="cleanup record was kept") as error:
        make("new").attach()
    assert error.value.previous_operation == unknown
    assert "Previous operation: write (unknown)." in str(error.value)
    saved = record(cache)
    assert saved.phase == "cleanup" and saved.in_flight is None
    assert saved.previous is not None
    assert (saved.previous.kind, saved.previous.outcome) == ("write", "unknown")
    fabric.delete_status = 200
    replacement = make("new")
    info = replacement.attach().info
    assert (info.discarded_reason, info.previous_operation) == ("abandoned", unknown)
    replacement.close()


def test_new_on_a_busy_session_reports_it_and_creates_within_its_own_budget(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make()
    client.attach()
    client.detach()
    fabric.session().state = "busy"
    replacement = make("new")
    info = replacement.attach().info
    assert (info.discarded_reason, info.previous_livy_session_id) == ("left_running", "s1")
    assert info.created_new and info.livy_session_id == "s2"
    assert ("DELETE", "/sessions/s1") not in fabric.paths()
    replacement.close()


@pytest.mark.parametrize("failure", ["deadline", "closing"])
def test_creation_that_was_never_sent_keeps_the_previous_record(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    client = make()
    client.attach()
    client.detach()
    fabric.session().state = "busy"
    before = record_bytes(cache)
    request = LivyClient._request

    def unsent(self: LivyClient, method: str, path: str, *args: Any, **kwargs: Any) -> Any:
        if (method, path) == ("POST", "/sessions"):
            # Both are raised by the deadline check that precedes sending.
            if failure == "closing":
                self._closing.set()
                raise FabricLivyError("The Livy client is closing.")
            raise FabricTimeoutError("The Livy operation deadline expired.")
        return request(self, method, path, *args, **kwargs)

    monkeypatch.setattr(LivyClient, "_request", unsent)
    with pytest.raises(FabricReattachError, match="was not sent") as error:
        make("new").attach()
    assert error.value.reason == "creation_not_started"
    assert error.value.previous_livy_session_id == "s1"
    assert "Previous Livy session ID: s1." in str(error.value)
    assert record_bytes(cache) == before
    monkeypatch.setattr(LivyClient, "_request", request)
    fabric.session().state = "idle"
    attached = make("require")
    assert attached.attach().info.livy_session_id == "s1"
    attached.close()


def test_gone_sessions_follow_the_mode_rules(fabric: FakeFabric, cache: Path) -> None:
    client = make()
    client.attach()
    client.detach()
    fabric.session().state = "dead"
    with pytest.raises(FabricReattachError, match="no longer exists") as error:
        make("require").attach()
    assert error.value.session_id == "s1" and record(cache).livy_session_id == "s1"
    replacement = make("auto")
    info = replacement.attach().info
    assert (info.created_new, info.discarded_reason, info.previous_livy_session_id) == (
        True, "session_gone", "s1",
    )
    replacement.close()


def test_auto_refuses_to_replace_a_gone_session_with_an_unresolved_write(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    client.attach()
    with crash_after_writes(monkeypatch, 1), pytest.raises(SimulatedCrash):
        fabric.hooks.append(
            lambda method, path, payload: (_ for _ in ()).throw(SimulatedCrash())
            if method == "POST" and path.endswith("/statements") else None,
        )
        write(client)
    fabric.hooks.clear()
    kill(client)
    del fabric.sessions["s1"]
    with pytest.raises(FabricReattachError, match="not replaced automatically"):
        make().attach()
    info = make("new").attach().info
    assert info.previous_operation == session_reattach.PreviousOperation("write", "unknown")
    assert info.discarded_reason == "session_gone"


@pytest.mark.parametrize("capability", ["python", "streaming"])
def test_missing_capabilities_refuse_to_attach(
    fabric: FakeFabric, cache: Path, capability: str,
) -> None:
    client = make(allow_python_udfs=True, allow_streaming=True)
    client.attach()
    if capability == "python":
        register(client)
    else:
        start(client)
    client.detach()
    option = "allow_python_udfs" if capability == "python" else "allow_streaming"
    with pytest.raises(FabricReattachError, match=option):
        options: dict[str, Any] = {"allow_python_udfs": True, "allow_streaming": True}
        options[option] = False
        make("auto", **options).attach()
    assert record(cache).phase == "ready"


def test_only_registered_and_existing_state_is_restored(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make(allow_python_udfs=True)
    client.attach()
    register(client, "kept")
    register(client, "dropped")
    kept, lost = persist(client), persist(client)
    client.detach()
    namespace = fabric.session().namespace
    namespace["spark"].functions.discard("dropped")
    namespace["spark"].functions.add("foreign")
    del namespace[lost.variable]
    namespace["_fabric_owned_" + "f" * 32] = FakeFrame()
    attached = make(allow_python_udfs=True)
    snapshot = attached.attach()
    assert snapshot.functions == {"kept"} and snapshot.objects == 1
    assert [obj.variable for obj in attached._owned_objects.values()] == [kept.variable]
    assert kept.handle not in attached._owned_objects


def test_binding_mismatch_and_tampering_keep_the_record(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make()
    client.attach()
    client.detach()
    fabric.session().name = "fabric-connect-" + str(uuid4())
    with pytest.raises(FabricReattachError, match="creation binding"):
        make().attach()
    path = next((cache / "fabric-spark-livy-connect" / "reattach").glob("*.json"))
    path.write_bytes(path.read_bytes().replace(b'"phase":"ready"', b'"phase":"other"'))
    with pytest.raises(FabricReattachError, match="invalid or was modified"):
        make().attach()
    assert b'"phase":"other"' in path.read_bytes()


def test_close_marks_closing_first_and_keeps_a_cleanup_record_when_unconfirmed(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = make()
    client.attach()
    phases: list[str] = []
    original = RecordStore.write

    def observe(self: RecordStore, value: Record) -> None:
        phases.append(value.phase)
        original(self, value)

    monkeypatch.setattr(RecordStore, "write", observe)
    fabric.delete_status = 500
    with pytest.raises(FabricLivyError, match="cleanup could not be confirmed"):
        client.close()
    assert phases == ["closing", "cleanup"]
    assert record(cache).phase == "cleanup"


def test_auth_failure_during_attach_keeps_the_record(fabric: FakeFabric, cache: Path) -> None:
    client = make()
    client.attach()
    client.detach()
    fabric.hooks.append(lambda method, path, payload: Response({}, 401))
    with pytest.raises(FabricReattachError, match="could not be verified"):
        make().attach()
    assert record(cache).phase == "ready"
