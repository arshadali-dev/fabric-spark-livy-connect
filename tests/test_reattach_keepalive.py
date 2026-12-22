"""Offline tests for opt-in keepalives: the live-client thread and the detached keeper."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from test_livy import Response
from test_reattach_livy import (
    SECRET,
    FakeFabric,
    Transport,
    make,
    record,
    show,
    write,
)

from fabric.spark.livy.connect import (
    FabricSparkSession,
    keeper,
    livy,
    session_reattach,
    session_reuse,
)
from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricLivyError, FabricReattachError
from fabric.spark.livy.connect.keeper import KeeperCredential, keeper_credential
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.session_reattach import Keeper, Operation, keeper_active

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


class ClosableCredential:
    scopes = ("https://api.fabric.microsoft.com/.default",)

    def get_token(self, *scopes: str, **kwargs: Any) -> Any:
        from test_reattach_livy import Credential

        return Credential().get_token(*scopes)

    def close(self) -> None:
        return None


@pytest.fixture(autouse=True)
def isolated_slot_guard(monkeypatch: pytest.MonkeyPatch) -> None:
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
    monkeypatch.setattr(keeper, "create_credential", lambda *args, **kwargs: ClosableCredential())
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.create_credential",
        lambda *args, **kwargs: ClosableCredential(),
    )
    return remote


def keepalives(fabric: FakeFabric) -> list[str]:
    return [code for code in fabric.codes if "FABRIC_KEEPALIVE_BEGIN_" in code]


def threads() -> list[threading.Thread]:
    return [item for item in threading.enumerate() if item.name == "fabric-livy-keepalive"]


# Live-client keepalive ----------------------------------------------------------


def test_no_thread_or_request_without_keepalive_interval(fabric: FakeFabric) -> None:
    before = len(threads())
    for mode in ("off", "auto"):
        client = make(mode)
        assert client._keepalive_thread is None
        client.close()
    assert len(threads()) == before and keepalives(fabric) == []


def test_keepalive_never_creates_a_session_and_skips_while_busy(fabric: FakeFabric) -> None:
    client = make("off", keepalive_interval=60)
    try:
        assert client._keepalive_tick() is True
        assert fabric.calls == []
        show(client)
        assert client._lock.acquire(blocking=False)
        try:
            calls = len(fabric.calls)
            assert client._keepalive_tick() is True
            assert len(fabric.calls) == calls
        finally:
            client._lock.release()
        assert client._keepalive_tick() is True
        code = keepalives(fabric)[-1]
        assert "text = '{}'" in code and "_fabric_reattach" not in code
    finally:
        client.close()


def test_keepalive_resumes_after_analysis_error_recovery(fabric: FakeFabric) -> None:
    class AnalysisException(Exception):
        """The simulated driver reports the exception's type name to the client."""

    def missing(query: str) -> Any:
        raise AnalysisException("[TABLE_OR_VIEW_NOT_FOUND] The table cannot be found.")

    client = make("off", keepalive_interval=60)
    try:
        show(client)
        spark = fabric.session().namespace["spark"]
        original = spark.sql
        spark.sql = missing
        with pytest.raises(FabricLivyError, match="TABLE_OR_VIEW_NOT_FOUND"):
            show(client)
        spark.sql = original
        calls = len(fabric.calls)
        assert client._keepalive_tick() is True
        assert len(fabric.calls) == calls and keepalives(fabric) == []
        for sent in (1, 2):
            # The first read recovers the session; the second is an ordinary read.
            show(client)
            assert client._keepalive_tick() is True
            assert len(keepalives(fabric)) == sent
            assert not client._recovery_pending
        assert sum(call[:2] == ("POST", "/sessions") for call in fabric.calls) == 1
    finally:
        client.close()


def test_keepalive_preserves_health_reuse_state_and_the_operation_journal(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make("auto", keepalive_interval=60)
    client.attach()
    write(client)
    unresolved = Operation(
        "0f0e0d0c-0b0a-4908-8706-050403020100", "a" * 32, "write", True, 7,
        "2026-12-17T19:00:00Z",
    )
    client._persist(in_flight=unresolved)
    flags = (
        client._successful_preview, client._state_touched, client._uncertain, client._failed,
    )
    with client._lock:
        assert client._keepalive() == "sent"
    saved = record(cache)
    assert saved.in_flight == unresolved and saved.keepalive is None
    assert saved.previous is None and saved.health == "ok"
    assert flags == (
        client._successful_preview, client._state_touched, client._uncertain, client._failed,
    )
    client.close()


def test_keepalive_is_journaled_in_its_own_slot_before_the_post(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make("auto", keepalive_interval=60)
    client.attach()
    seen: list[Any] = []

    def observe(method: str, path: str, payload: Any) -> None:
        if method == "POST" and "FABRIC_KEEPALIVE" in str(payload):
            seen.append(record(cache).keepalive)
        return None

    fabric.hooks.append(observe)
    assert client._keepalive_tick() is True
    assert seen and seen[0].kind == "keepalive" and not seen[0].mutation
    assert record(cache).keepalive is None and record(cache).in_flight is None
    client.close()


def test_gone_session_stops_the_thread_and_fails_the_next_user_operation(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make("auto", keepalive_interval=60)
    client.attach()
    fabric.session().state = "dead"
    assert client._keepalive_tick() is False
    assert not client._failed and not client._uncertain
    with pytest.raises(FabricLivyError, match="detected by a keepalive"):
        show(client)
    with pytest.raises(FabricLivyError, match="detected by a keepalive"):
        show(client)
    client.close()


def test_transient_errors_stop_the_thread_without_poisoning(fabric: FakeFabric) -> None:
    client = make("off", keepalive_interval=60)
    show(client)
    fabric.hooks.append(
        lambda method, path, payload: Response({}, 503)
        if (method, path) == ("GET", "/sessions/s1") else None,
    )
    assert client._keepalive_tick() is False
    assert client._keepalive_error is None and not client._failed and not client._uncertain
    fabric.hooks.clear()
    show(client)
    client.close()


def test_failed_keepalive_statement_is_a_typed_error_on_the_next_operation(
    fabric: FakeFabric,
) -> None:
    client = make("off", keepalive_interval=60)
    show(client)
    fabric.hooks.append(
        lambda method, path, payload: Response({"state": "available", "output": {
            "status": "error", "ename": "RuntimeError", "evalue": "interpreter failed",
        }}) if method == "GET" and "/statements/" in path else None,
    )
    assert client._keepalive_tick() is False
    assert not client._failed and not client._uncertain
    fabric.hooks.clear()
    with pytest.raises(FabricLivyError, match="detected by a keepalive"):
        show(client)
    client.close()


def test_keepalive_skips_while_fenced_and_stops_on_close_and_detach(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make("auto", keepalive_interval=60)
    client.attach()
    client._fenced = True
    calls = len(fabric.calls)
    assert client._keepalive_tick() is True and len(fabric.calls) == calls
    client._fenced = False
    thread = client._keepalive_thread
    assert thread is not None and thread.is_alive()
    client.detach()
    thread.join(10)
    assert not thread.is_alive() and client._keepalive_tick() is False
    other = make("require", keepalive_interval=60)
    other.attach()
    second = other._keepalive_thread
    assert second is not None
    other.close()
    second.join(10)
    assert not second.is_alive()


def test_loop_sends_only_after_inactivity_and_logs_no_code(
    fabric: FakeFabric, tmp_path: Path,
) -> None:
    config = FabricConfig(
        WORKSPACE, LAKEHOUSE, livy_client="custom", keepalive_interval=60, session_timeout=3,
        execution_timeout=3, request_timeout=2, poll_interval=0.01,
    )
    client = LivyClient(config, ClosableCredential(), adapter_log=AdapterLog(tmp_path / "logs"))
    client._keepalive_stop.set()
    assert client._keepalive_thread is not None
    client._keepalive_thread.join(10)
    try:
        show(client)
        ticks = iter([False, False, True, False, True])

        def wait(timeout: float | None = None) -> bool:
            return next(ticks)

        client._keepalive_stop.wait = wait  # type: ignore[method-assign]
        client._keepalive_loop()
        assert keepalives(fabric) == []
        client._last_activity -= 120
        client._keepalive_loop()
        assert len(keepalives(fabric)) == 1
        with client._lock:
            client._keepalive_tick()
    finally:
        client.close()
    entries = [
        json.loads(line) for path in (tmp_path / "logs").glob("*.jsonl")
        for line in path.read_text(encoding="utf-8").splitlines()
    ]
    events = [entry for entry in entries if entry["event"].startswith("keepalive_")]
    assert [entry["event"] for entry in events] == ["keepalive_sent", "keepalive_skipped"]
    assert events[1]["reason"] == "busy"
    assert all(set(entry) >= {"livy_session_id", "reason"} for entry in events)
    assert all("code" not in entry and "sql" not in entry for entry in events)


# Keeper credentials and process launch -------------------------------------------


@pytest.mark.parametrize("arguments,expected", [
    (("azure-cli", None, None), KeeperCredential("azure-cli")),
    (("azure-cli", WORKSPACE, None), KeeperCredential("azure-cli", WORKSPACE)),
    (("client-certificate", WORKSPACE, LAKEHOUSE, {"certificate_path": "c.pem"}),
     KeeperCredential("client-certificate", WORKSPACE, LAKEHOUSE, "c.pem")),
    (("client-certificate", WORKSPACE, LAKEHOUSE,
      {"certificate_path": "c.pem", "certificate_password": SECRET}), None),
    (("client-secret", WORKSPACE, LAKEHOUSE, {"client_secret": SECRET}), None),
    (("access-token", None, None, {"access_token": SECRET}), None),
    (("interactive", WORKSPACE, LAKEHOUSE), None),
])
def test_only_secret_free_credentials_can_be_recreated_by_a_keeper(
    arguments: tuple[Any, ...], expected: KeeperCredential | None,
) -> None:
    options = arguments[3] if len(arguments) == 4 else {}
    assert keeper_credential(*arguments[:3], **options) == expected


def test_unsupported_credential_rejects_keep_alive_for_before_detaching(
    fabric: FakeFabric, cache: Path,
) -> None:
    spark = FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, livy_client="custom", reattach="auto",
        authentication="access-token", access_token=SECRET, session_timeout=3,
        execution_timeout=3, request_timeout=2, poll_interval=0.01,
    )
    with pytest.raises(FabricReattachError, match="keep_alive_for requires"):
        spark.detach(keep_alive_for=60)
    spark.sql("SELECT 1").show()
    spark.stop()
    assert ("DELETE", "/sessions/s1") in fabric.paths()


class LaunchedKeeper:
    def __init__(self, line: bytes) -> None:
        self.stdin = io.BytesIO()
        self.stdout = io.BytesIO(line)
        self.killed = False
        self.waited = False
        self.handover = b""
        original = self.stdin.close

        def close() -> None:
            self.handover = self.stdin.getvalue()
            original()

        self.stdin.close = close  # type: ignore[method-assign]

    def poll(self) -> int | None:
        return None

    def kill(self) -> None:
        self.killed = True

    def wait(self, timeout: float | None = None) -> int:
        self.waited = True
        return 0


def test_keeper_launch_is_detached_and_carries_no_secrets(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FABRIC_ACCESS_TOKEN", SECRET)
    monkeypatch.setenv("AZURE_CLIENT_SECRET", SECRET)
    monkeypatch.setenv("AZURE_CLIENT_CERTIFICATE_PASSWORD", SECRET)
    launches: list[tuple[Any, dict[str, Any], LaunchedKeeper]] = []

    def popen(command: Any, **kwargs: Any) -> LaunchedKeeper:
        child = LaunchedKeeper(b'{"status": "keeping"}\n')
        launches.append((command, kwargs, child))
        return child

    monkeypatch.setattr(keeper.subprocess, "Popen", popen)
    client = make("auto")
    client._keeper = KeeperCredential("azure-cli")
    client.attach()
    client.detach(keep_alive_for=1800)
    command, kwargs, child = launches[-1]
    assert command == [sys.executable, "-m", "fabric.spark.livy.connect.keeper"]
    env = kwargs["env"]
    assert SECRET not in json.dumps([command, env])
    for name in ("FABRIC_ACCESS_TOKEN", "AZURE_CLIENT_SECRET", "AZURE_CLIENT_CERTIFICATE_PASSWORD"):
        assert name not in env
    if sys.platform == "win32":
        assert kwargs["creationflags"] & subprocess.DETACHED_PROCESS
        assert kwargs["creationflags"] & subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        assert kwargs["start_new_session"] is True
    handover = json.loads(child.handover)
    assert SECRET not in child.handover.decode()
    assert set(handover) == {
        "version", "directory", "key", "slot", "deadline", "interval", "credential",
    }
    assert handover["interval"] == keeper.DEFAULT_INTERVAL and handover["slot"] == "default"
    assert ("DELETE", "/sessions/s1") not in fabric.paths()


KEEPER_ALLOWED = (
    "PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "TEMP", "TMP", "HOME", "USERPROFILE",
    "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA", "XDG_CACHE_HOME", "XDG_CONFIG_HOME",
    "AZURE_CONFIG_DIR", "LANG", "LC_ALL", "LC_CTYPE", "SSL_CERT_FILE", "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE",
)


def isolated_environment(monkeypatch: pytest.MonkeyPatch, **values: str) -> None:
    for name in list(os.environ):
        monkeypatch.delenv(name)
    for name, value in values.items():
        monkeypatch.setenv(name, value)


def test_keeper_environment_is_an_allowlist(monkeypatch: pytest.MonkeyPatch) -> None:
    allowed = {name: f"value-{index}" for index, name in enumerate(KEEPER_ALLOWED)}
    isolated_environment(
        monkeypatch, **allowed, PYTHONSTARTUP="x.py", FABRIC_DEBUGGER_SAFE_MODE="true",
        HTTPS_PROXY="http://proxy.example:8080",
    )
    environment = keeper.keeper_environment()
    assert {name.upper(): value for name, value in environment.items()} == allowed


@pytest.mark.parametrize("name,value", [
    ("AZURE_STORAGE_CONNECTION_STRING", f"AccountKey={SECRET}"),
    ("AZURE_DEVOPS_EXT_PAT", SECRET),
    ("IDENTITY_HEADER", SECRET),
    ("HTTPS_PROXY", f"http://user:{SECRET}@proxy.example:8080"),
    ("DATABASE_URL", f"postgres://user:{SECRET}@db.example/app"),
    ("GH_PAT", SECRET),
    ("APIKEY", SECRET),
    ("SAS_URL", f"https://account.example/c?sig={SECRET}"),
])
def test_keeper_environment_drops_credential_bearing_variables(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str,
) -> None:
    isolated_environment(monkeypatch, PATH="bin", **{name: value})
    environment = keeper.keeper_environment()
    assert name not in environment and SECRET not in json.dumps(environment)


def test_keeper_proxy_is_opt_in_and_never_carries_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    isolated_environment(
        monkeypatch, FABRIC_KEEPER_PROXY="true",
        HTTPS_PROXY=f"http://user:{SECRET}@proxy.example:8080/path?token={SECRET}",
        HTTP_PROXY="ftp://proxy.example", NO_PROXY="localhost,.example.com,10.0.0.0/8",
    )
    environment = keeper.keeper_environment()
    assert environment == {
        "HTTPS_PROXY": "http://proxy.example:8080", "NO_PROXY": "localhost,.example.com,10.0.0.0/8",
    }
    monkeypatch.setenv("NO_PROXY", f"user:{SECRET}@host")
    assert "NO_PROXY" not in keeper.keeper_environment()


def test_unconfirmed_keeper_start_reports_after_detaching(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    children: list[LaunchedKeeper] = []

    def popen(command: Any, **kwargs: Any) -> LaunchedKeeper:
        children.append(LaunchedKeeper(b"unexpected\n"))
        return children[-1]

    monkeypatch.setattr(keeper.subprocess, "Popen", popen)
    client = make("auto")
    client._keeper = KeeperCredential("azure-cli")
    client.attach()
    with pytest.raises(FabricReattachError, match="did not confirm startup") as error:
        client.detach(keep_alive_for=60)
    assert error.value.session_id == "s1" and children[0].killed
    assert client._detached and record(cache).phase == "ready"


def test_keeper_timeout_kills_before_closing_a_pipe_with_a_blocked_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    child = LaunchedKeeper(b"")
    killed = threading.Event()
    assert child.stdout is not None

    def read(_size: int | None = None) -> bytes:
        killed.wait(5)
        return b""

    def close() -> None:
        assert child.killed, "Closing a buffered pipe can wait for its blocked reader."

    def kill() -> None:
        child.killed = True
        killed.set()

    child.stdout.readline = read  # type: ignore[method-assign]
    child.stdout.close = close  # type: ignore[method-assign]
    child.kill = kill  # type: ignore[method-assign]
    monkeypatch.setattr(keeper, "_START_TIMEOUT", 0.01)
    try:
        with pytest.raises(FabricReattachError, match="did not confirm startup"):
            keeper.await_keeper(child, "s1")  # type: ignore[arg-type]
        assert child.killed
    finally:
        killed.set()


def test_failed_keeper_handover_closes_pipes_and_reaps_the_child(
    fabric: FakeFabric, monkeypatch: pytest.MonkeyPatch,
) -> None:
    child = LaunchedKeeper(b"")

    def broken_pipe(_data: object) -> int:
        raise BrokenPipeError

    child.stdin.write = broken_pipe  # type: ignore[method-assign]
    monkeypatch.setattr(keeper.subprocess, "Popen", lambda *a, **k: child)
    client = make("auto")
    client._keeper = KeeperCredential("azure-cli")
    client.attach()
    with pytest.raises(FabricReattachError, match="did not confirm startup"):
        client.detach(keep_alive_for=60)
    assert child.killed and child.waited
    assert child.stdin.closed and child.stdout.closed
    assert client._detached and fabric.session().state == "idle"


def test_unresponsive_keeper_is_terminated_and_its_real_pipe_is_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(keeper, "_START_TIMEOUT", 0.05)
    started = time.monotonic()
    with subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    ) as child:
        with pytest.raises(FabricReattachError, match="did not confirm startup"):
            keeper.await_keeper(child, "s1")
        assert child.poll() is not None
        assert child.stdout is not None and child.stdout.closed
    assert time.monotonic() - started < 5


@pytest.mark.parametrize("change", [
    {"version": 2}, {"key": "x"}, {"slot": "../x"}, {"deadline": "tomorrow"},
    {"interval": 5}, {"interval": True}, {"directory": "relative"}, {"extra": 1},
    {"credential": {"authentication": "access-token", "tenant_id": None, "client_id": None,
                    "certificate_path": None, "send_certificate_chain": False}},
])
def test_keeper_handover_is_strict(change: dict[str, Any]) -> None:
    handover = {
        "version": 1, "directory": str(Path.cwd().absolute()), "key": "a" * 64,
        "slot": "default", "deadline": "2026-12-17T20:00:00Z", "interval": 300,
        "credential": KeeperCredential("azure-cli").to_message(),
    }
    keeper._handover(json.dumps(handover).encode())
    with pytest.raises(ValueError):
        keeper._handover(json.dumps({**handover, **change}).encode())


# Keeper lifecycle (in-process, simulated service) ---------------------------------


def detached(cache: Path) -> dict[str, Any]:
    client = make("auto")
    client.attach()
    client.detach()
    path = next((cache / "fabric-spark-livy-connect" / "reattach").glob("*.json"))
    return {
        "version": 1, "directory": str(path.parent), "key": path.stem, "slot": "default",
        "deadline": keeper.deadline_after(30), "interval": 0.05,
        "credential": KeeperCredential("azure-cli").to_message(),
    }


def test_keeper_sends_keepalives_until_its_deadline_then_clears_itself(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    handover = detached(cache)
    handover["deadline"] = keeper.deadline_after(2)
    monkeypatch.setattr(keeper, "_TAKEOVER_POLL", 0.05)
    announce = io.BytesIO()
    assert keeper.keep(handover, announce) == "deadline"
    assert len(keepalives(fabric)) >= 2
    saved = record(cache)
    assert saved.keeper is None and saved.keeper_exit is None and saved.in_flight is None
    assert fabric.session().state == "idle"


def test_takeover_hands_the_slot_to_a_reattaching_client(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    handover = detached(cache)
    handover["interval"] = 3600
    monkeypatch.setattr(keeper, "_TAKEOVER_POLL", 0.05)
    result: list[str] = []
    worker = threading.Thread(target=lambda: result.append(keeper.keep(handover, None)))
    worker.start()
    deadline = time.monotonic() + 10
    while record(cache).keeper is None and time.monotonic() < deadline:
        time.sleep(0.02)
    assert record(cache).keeper == Keeper(os.getpid(), handover["deadline"])
    attached = make("require")
    info = attached.attach().info
    worker.join(10)
    assert result == ["takeover"]
    assert info.attached and info.keeper_deadline == handover["deadline"]
    assert record(cache).keeper is None
    assert not list((cache / "fabric-spark-livy-connect" / "reattach").glob("*.takeover"))
    attached.close()


def test_keeper_records_a_gone_session_and_never_touches_the_journal(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    handover = detached(cache)
    path = Path(handover["directory"]) / f"{handover['key']}.json"
    unresolved = Operation(
        "0f0e0d0c-0b0a-4908-8706-050403020100", "a" * 32, "write", True, None,
        "2026-12-17T19:00:00Z",
    )
    from fabric.spark.livy.connect.session_reattach import parse_record

    path.write_bytes(replace(parse_record(path.read_bytes()), in_flight=unresolved).to_bytes())
    fabric.sessions["s1"].state = "dead"
    monkeypatch.setattr(keeper, "_TAKEOVER_POLL", 0.05)
    assert keeper.keep(handover, None) == "session_gone"
    saved = record(cache)
    assert saved.keeper is None and saved.keeper_exit == "session_gone"
    assert saved.in_flight == unresolved
    info = make("new").attach().info
    assert info.keeper_exit == "session_gone"


def test_keeper_refuses_a_different_identity_without_writing(
    fabric: FakeFabric, cache: Path,
) -> None:
    handover = detached(cache)
    path = Path(handover["directory"]) / f"{handover['key']}.json"
    before = path.read_bytes()
    other = "b" * 64
    (path.parent / f"{other}.json").write_bytes(before)
    assert keeper.keep({**handover, "key": other}, None) == "identity"
    assert (path.parent / f"{other}.json").read_bytes() == before


def test_keeper_pins_identity_across_credential_refresh(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from azure.core.credentials import AccessToken
    from test_session_reuse import token

    class ChangingCredential(ClosableCredential):
        calls = 0

        def get_token(self, *scopes: str, **kwargs: Any) -> Any:
            self.calls += 1
            return AccessToken(
                token(**({} if self.calls == 1 else {"oid": WORKSPACE})), 4_000_000_000,
            )

    handover = detached(cache)
    handover["deadline"] = keeper.deadline_after(2)
    monkeypatch.setattr(keeper, "_TAKEOVER_POLL", 0.01)
    monkeypatch.setattr(keeper, "create_credential", lambda *a, **k: ChangingCredential())
    calls = len(fabric.calls)
    assert keeper.keep(handover, None) == "keepalive_failed"
    assert len(fabric.calls) == calls
    assert record(cache).keeper_exit == "keepalive_failed"


def test_keeper_requests_cannot_outlive_its_remaining_lifetime(
    fabric: FakeFabric,
) -> None:
    client = make("auto")
    client.attach()
    latest = time.monotonic() + 0.5
    deadlines: list[float] = []
    request = client._request

    def observe(method: str, path: str, deadline: float, *args: Any, **kwargs: Any) -> Any:
        deadlines.append(deadline)
        return request(method, path, deadline, *args, **kwargs)

    client._request = observe  # type: ignore[method-assign]
    fabric.session().state = "dead"
    try:
        assert client.keep_alive_until(time.time() + 0.1, 0, lambda: False, 0.01) == "session_gone"
        assert deadlines and max(deadlines) <= latest
    finally:
        client.close()


def test_stale_keepers_are_ignored(fabric: FakeFabric, cache: Path) -> None:
    probe = subprocess.Popen([sys.executable, "-c", "pass"])
    probe.wait(30)
    future = keeper.deadline_after(600)
    base = session_reattach.Record.creating(session_reattach.Binding(
        WORKSPACE, LAKEHOUSE, None, None, "custom",
    ))
    assert not keeper_active(replace(base, keeper=Keeper(probe.pid, future)))
    assert not keeper_active(replace(base, keeper=Keeper(os.getpid(), "2020-01-01T00:00:00Z")))
    assert keeper_active(replace(base, keeper=Keeper(os.getpid(), future)))
    handover = detached(cache)
    path = Path(handover["directory"]) / f"{handover['key']}.json"
    from fabric.spark.livy.connect.session_reattach import parse_record

    path.write_bytes(replace(
        parse_record(path.read_bytes()), keeper=Keeper(probe.pid, future),
    ).to_bytes())
    info = make("require").attach().info
    assert info.keeper_deadline == future
    assert not list(path.parent.glob("*.takeover"))
