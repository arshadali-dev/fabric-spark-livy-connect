"""Offline tests for client-termination-safe session reattach and keepalives."""

from __future__ import annotations

import ast
import base64
import io
import json
import math
import os
import subprocess
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect import process_bridge as process
from fabric.spark.livy.connect import session_reattach as reattach
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricReattachError
from fabric.spark.livy.connect.process_bridge import CredentialOptions
from fabric.spark.livy.connect.session_reattach import (
    Binding,
    Operation,
    PreviousOperation,
    ReattachInfo,
    Record,
    RecordStore,
    RestoredState,
    SlotGuard,
    parse_probe,
    parse_record,
    reattach_key,
    validate_keep_alive_for,
)
from fabric.spark.livy.connect.session_reuse import reuse_key

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
SECRET = "opaque-offline-token"


def config(**changes: object) -> FabricConfig:
    return FabricConfig(WORKSPACE, LAKEHOUSE, livy_client="custom", **changes)  # type: ignore[arg-type]


# Configuration and API surface ---------------------------------------------------


@pytest.mark.parametrize("mode", ["off", "auto", "require", "new"])
@pytest.mark.parametrize("slot", ["default", "a", "A1_b.c-d", "9" + "x" * 63])
def test_reattach_modes_and_slots_are_accepted(mode: str, slot: str) -> None:
    if mode == "off" and slot != "default":
        with pytest.raises(ValueError, match="reattach_slot requires reattach"):
            config(reattach=mode, reattach_slot=slot)
        return
    settings = config(reattach=mode, reattach_slot=slot)
    assert (settings.reattach, settings.reattach_slot) == (mode, slot)


@pytest.mark.parametrize("mode", ["", "AUTO", "on", None, True, "auto "])
def test_unknown_reattach_modes_are_rejected(mode: object) -> None:
    with pytest.raises(ValueError, match="reattach must be"):
        config(reattach=mode)


@pytest.mark.parametrize("slot", [
    "", ".hidden", "-x", "_x", "../escape", "a/b", "a\\b", "a" * 65, "caf\u00e9", "a b",
    "a\n", None, 7, "x\x00",
])
def test_slot_names_are_anchored_bounded_and_path_safe(slot: object) -> None:
    with pytest.raises(ValueError, match="reattach_slot must be"):
        config(reattach="auto", reattach_slot=slot)


def test_conflicting_session_lifecycles_are_rejected() -> None:
    for mode in ("auto", "require", "new"):
        with pytest.raises(ValueError, match="livy_session_reuse=True"):
            config(reattach=mode, livy_session_reuse=True)
        assert config(reattach=mode, high_concurrency=True).high_concurrency
    assert config(livy_session_reuse=True)


@pytest.mark.parametrize("value", [60, 60.0, 61.5, 1800, None])
def test_keepalive_interval_bounds_accept(value: float | None) -> None:
    assert config(keepalive_interval=value).keepalive_interval == value
    assert config(keepalive_interval=value, reattach="auto").keepalive_interval == value


@pytest.mark.parametrize("value", [
    59.999, 0, -60, 1800.001, True, "120", math.nan, math.inf, 10**400, [120],
])
def test_keepalive_interval_bounds_reject(value: object) -> None:
    with pytest.raises(ValueError, match="keepalive_interval must be"):
        config(keepalive_interval=value)


def test_keepalive_is_rejected_with_high_concurrency() -> None:
    with pytest.raises(ValueError, match="keepalive_interval cannot be combined"):
        config(keepalive_interval=120, high_concurrency=True)


def test_detach_on_interrupt_is_a_separate_tracked_only_opt_in() -> None:
    assert config().detach_on_interrupt is False
    assert config(reattach="auto", detach_on_interrupt=True).detach_on_interrupt is True
    with pytest.raises(ValueError, match="requires reattach other than 'off'"):
        config(detach_on_interrupt=True)
    for value in (1, "true", None):
        with pytest.raises(ValueError, match="detach_on_interrupt must be boolean"):
            config(reattach="auto", detach_on_interrupt=value)


@pytest.mark.parametrize("value", [None, 1, 0.5, 1800, 86_400])
def test_keep_alive_for_accepts_bounded_seconds(value: float | None) -> None:
    validate_keep_alive_for(value)


@pytest.mark.parametrize("value", [0, -1, 86_400.5, True, "60", math.nan, math.inf, 10**400])
def test_keep_alive_for_rejects_out_of_range_values(value: object) -> None:
    with pytest.raises(ValueError, match="keep_alive_for must be"):
        validate_keep_alive_for(value)


def test_process_bridge_forwards_reattach_and_keepalive_options() -> None:
    settings = config(
        reattach="require", reattach_slot="nightly.etl", keepalive_interval=90.5,
        detach_on_interrupt=True,
    )
    credentials = CredentialOptions(authentication="access-token", access_token=SECRET)
    encoded = process._encode_message(
        process._request(settings, credentials, None), process._MAX_REQUEST_BYTES,
    )
    decoded = process._decode_request(process._read_message(io.BytesIO(encoded), len(encoded)))
    assert decoded[0] == settings
    assert type(decoded[0].keepalive_interval) is float
    off = process._decode_request(process._request(config(), credentials, None))[0]
    assert (off.reattach, off.reattach_slot, off.keepalive_interval) == ("off", "default", None)


@pytest.mark.parametrize("key,value", [
    ("reattach", None), ("reattach", 1), ("reattach", "AUTO"), ("reattach_slot", True),
    ("reattach_slot", "../x"), ("keepalive_interval", "120"), ("keepalive_interval", True),
    ("keepalive_interval", 30), ("detach_on_interrupt", 1), ("detach_on_interrupt", None),
])
def test_process_bridge_strictly_decodes_reattach_options(key: str, value: object) -> None:
    request = process._request(
        config(reattach="auto"),
        CredentialOptions(authentication="access-token", access_token=SECRET), None,
    )
    values = request["config"]
    assert isinstance(values, dict)
    values[key] = value
    with pytest.raises(process._ProtocolError):
        process._decode_request(request)


def test_reattach_errors_are_typed_and_name_only_the_session() -> None:
    error = FabricReattachError("marker_mismatch", session_id="abc-123")
    assert error.reason == "marker_mismatch" and error.session_id == "abc-123"
    assert str(error).endswith("Livy session ID: abc-123.")
    with pytest.raises(ValueError, match="Unknown reattach failure reason"):
        FabricReattachError("free text " + SECRET)


def test_reattach_info_round_trips_strictly() -> None:
    info = ReattachInfo(
        mode="auto", attached=True, created_new=False, livy_session_id="s-1",
        previous_livy_session_id=None, discarded_reason=None,
        previous_operation=PreviousOperation("write", "unknown"),
        restored=RestoredState(1, 2, 3, 4), fenced=True,
        keeper_deadline="2026-12-17T20:00:00Z", keepalive_interval=120.0,
    )
    assert ReattachInfo.from_message(info.to_message()) == info
    for key, value in (
        ("mode", "off"), ("attached", 1), ("livy_session_id", "../x"),
        ("discarded_reason", "free text"), ("restored", [1, 2, 3]),
        ("restored", [1, 2, 3, True]), ("previous_operation", {"kind": "rm", "outcome": "ok"}),
        ("keeper_deadline", "tomorrow"), ("keepalive_interval", 5), ("keeper_exit", "x"),
    ):
        message = info.to_message()
        message[key] = value
        with pytest.raises(ValueError, match="Invalid reattach information"):
            ReattachInfo.from_message(message)
    message = info.to_message()
    message["extra"] = SECRET
    with pytest.raises(ValueError):
        ReattachInfo.from_message(message)
    assert replace(info, fenced=False).fenced is False


def test_untracked_session_rejects_detach_and_acknowledge(monkeypatch: pytest.MonkeyPatch) -> None:
    credential = Mock()
    credential.scopes = ("scope",)
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.create_credential", Mock(return_value=credential),
    )
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", Mock())
    with FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE) as spark:
        assert spark.reattach_info is None
        with pytest.raises(FabricReattachError, match="requires reattach"):
            spark.detach()
        with pytest.raises(FabricReattachError, match="requires reattach"):
            spark.acknowledge_reattach()
        with pytest.raises(ValueError, match="keep_alive_for"):
            spark.detach(keep_alive_for=86_401)


# Record module ----------------------------------------------------------------------

SCOPES = ("scope",)


def identity_token(**changes: object) -> str:
    claims = {
        "tid": "33333333-3333-4333-8333-333333333333",
        "oid": "44444444-4444-4444-8444-444444444444",
        "appid": "55555555-5555-4555-8555-555555555555", **changes,
    }
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"e30.{encoded}.synthetic-signature-{SECRET}"


def ready_record(**changes: Any) -> Record:
    record = Record.creating(Binding.from_config(config(reattach="auto")))
    return reattach.replace(record, phase="ready", livy_session_id="0042", **changes)


def operation(kind: str = "write", statement_id: int | None = 3) -> Operation:
    return Operation(
        "0f0e0d0c-0b0a-4908-8706-050403020100", "a" * 32, kind,
        kind not in reattach.NON_MUTATIONS, statement_id, "2026-12-17T19:00:00Z",
    )


def test_key_extends_reuse_scope_with_kind_and_slot() -> None:
    settings = config(reattach="auto")
    key = reattach_key(settings, identity_token(), SCOPES)
    assert len(key) == 64 and key != reuse_key(settings, identity_token(), SCOPES)
    assert key == reattach_key(settings, identity_token(exp=1), SCOPES)
    assert key != reattach_key(replace(settings, reattach_slot="other"), identity_token(), SCOPES)
    assert key != reattach_key(
        settings, identity_token(oid="66666666-6666-4666-8666-666666666666"), SCOPES,
    )
    assert key == reattach_key(replace(settings, reattach="require"), identity_token(), SCOPES)
    with pytest.raises(FabricReattachError, match="identity-bearing") as error:
        reattach_key(settings, SECRET, SCOPES)
    assert SECRET not in str(error.value)
    with pytest.raises(ValueError, match="identity fields"):
        reuse_key(settings, identity_token(), SCOPES, extra={"tenant": "x"})


def test_record_round_trips_and_contains_no_secret(tmp_path: Path) -> None:
    record = ready_record(
        in_flight=operation(), previous=reattach.replace(operation(), outcome="unknown"),
        keepalive=operation("keepalive", None), selected_database="`sales`.dbo",
        keeper=reattach.Keeper(1234, "2026-12-18T19:00:00Z"), python_udfs=True,
    )
    data = record.to_bytes()
    assert parse_record(data) == record
    assert SECRET.encode() not in data and b"token" not in data.lower()
    assert len(data) <= reattach.MAX_RECORD_BYTES


def _mutate(record: Record, change: object) -> bytes:
    value = json.loads(record.to_bytes())
    if callable(change):
        change(value)
    return json.dumps(value).encode()


@pytest.mark.parametrize("change", [
    lambda v: v.update(version=2), lambda v: v.update(version=True),
    lambda v: v.update(extra=SECRET), lambda v: v.pop("health"),
    lambda v: v.update(phase="attached"), lambda v: v.update(livy_session_id="../x"),
    lambda v: v.update(livy_session_id=None), lambda v: v.update(phase="creating"),
    lambda v: v.update(creation_id="not-a-uuid"),
    lambda v: v.update(session_name="fabric-connect-other"),
    lambda v: v.update(attachment_id=v["attachment_id"].upper()),
    lambda v: v["binding"].update(backend="other"),
    lambda v: v["binding"].update(workspace_id="x"),
    lambda v: v["binding"].update(extra=1),
    lambda v: v.update(selected_database="a\nb"), lambda v: v.update(selected_database="${x}"),
    lambda v: v.update(selected_database=""), lambda v: v.update(health="good"),
    lambda v: v.update(capabilities_used={"python_udfs": 1, "streaming": False}),
    lambda v: v.update(in_flight={"op_id": "x"}),
    lambda v: v.update(in_flight=dict(json.loads(
        ready_record(in_flight=operation()).to_bytes())["in_flight"], mutation=False)),
    lambda v: v.update(in_flight=dict(json.loads(
        ready_record(in_flight=operation()).to_bytes())["in_flight"], nonce="A" * 32)),
    lambda v: v.update(in_flight=dict(json.loads(
        ready_record(in_flight=operation()).to_bytes())["in_flight"], statement_id=-1)),
    lambda v: v.update(in_flight=dict(json.loads(
        ready_record(in_flight=operation()).to_bytes())["in_flight"], kind="keepalive",
        mutation=False)),
    lambda v: v.update(last_disposition={"op_id": operation().op_id, "kind": "write",
                                         "outcome": "unknown"}),
    lambda v: v.update(keeper={"pid": 0, "deadline": "2026-12-18T19:00:00Z"}),
    lambda v: v.update(keeper={"pid": 1, "deadline": "2026-13-18T19:00:00Z"}),
    lambda v: v.update(keeper_exit="free text"), lambda v: v.update(updated_at="now"),
])
def test_tampered_records_are_invalid(change: object) -> None:
    with pytest.raises(FabricReattachError, match="invalid or was modified") as error:
        parse_record(_mutate(ready_record(), change))
    assert SECRET not in str(error.value)


@pytest.mark.parametrize("raw", [
    b"", b"[]", b"not json", b'{"version":1,"version":1}', b"\xff",
    b'{"version":NaN}', b"[" * 5000, b" " * (reattach.MAX_RECORD_BYTES + 1),
])
def test_malformed_duplicate_and_oversize_records_are_invalid(raw: bytes) -> None:
    with pytest.raises(FabricReattachError, match="invalid"):
        parse_record(raw)


def test_duplicate_keys_inside_nested_objects_are_invalid() -> None:
    data = ready_record().to_bytes().replace(b'"backend":', b'"backend":"sdk","backend":', 1)
    with pytest.raises(FabricReattachError, match="invalid"):
        parse_record(data)


def test_store_is_atomic_private_and_lease_exclusive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(reattach, "reattach_directory", lambda: tmp_path / "reattach")
    key = "a" * 64
    store, keeper = RecordStore.acquire(key, time.monotonic() + 5, threading.Event())
    try:
        assert keeper is None and store.read() is None
        record = ready_record()
        store.write(record)
        assert store.read() == record
        assert not list((tmp_path / "reattach").glob("*.tmp"))
        with pytest.raises(FabricReattachError, match="Timed out"):
            RecordStore.acquire(key, time.monotonic() + 0.3, threading.Event())
        script = (
            "import sys, threading, time\n"
            "from pathlib import Path\n"
            "from fabric.spark.livy.connect import session_reattach as r\n"
            "from fabric.spark.livy.connect.errors import FabricReattachError\n"
            "try:\n"
            "    s, _ = r.RecordStore.acquire(sys.argv[2], time.monotonic() + 0.5,\n"
            "                               threading.Event(), directory=Path(sys.argv[1]))\n"
            "except FabricReattachError as e:\n"
            "    print(e.reason)\n"
            "else:\n"
            "    print(s.read().livy_session_id); s.close()\n"
        )
        locked = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path / "reattach"), key],
            capture_output=True, text=True, timeout=60, check=True,
        )
        assert locked.stdout.strip() == "slot_busy"
    finally:
        store.close()
    released = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path / "reattach"), key],
        capture_output=True, text=True, timeout=60, check=True,
    )
    assert released.stdout.strip() == "0042"
    if sys.platform != "win32":
        assert (tmp_path / "reattach").stat().st_mode & 0o077 == 0
    with pytest.raises(FabricReattachError, match="closed"):
        store.read()


def test_record_write_waits_briefly_for_a_concurrent_reader_on_windows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "record.json"
    replace = os.replace
    busy = [2]

    def open_elsewhere(source: Any, destination: Any) -> None:
        if busy[0]:
            busy[0] -= 1
            raise PermissionError(13, "The file is open in another process.")
        replace(source, destination)

    monkeypatch.setattr(reattach.os, "replace", open_elsewhere)
    monkeypatch.setattr(reattach.sys, "platform", "win32")
    reattach._atomic_write(target, b"record")
    assert target.read_bytes() == b"record" and not list(tmp_path.glob("*.tmp"))
    busy[0] = 1000
    monkeypatch.setattr(reattach.time, "sleep", lambda seconds: None)
    with pytest.raises(FabricReattachError, match="Cannot access"):
        reattach._atomic_write(target, b"other")
    assert target.read_bytes() == b"record" and not list(tmp_path.glob("*.tmp"))


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX ownership and mode checks.")
def test_shared_record_directory_is_refused(tmp_path: Path) -> None:
    directory = tmp_path / "reattach"
    directory.mkdir(mode=0o755)
    directory.chmod(0o755)
    with pytest.raises(FabricReattachError, match="not private"):
        reattach.ensure_private_directory(directory)


def test_linked_record_directory_is_refused(tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.mkdir()
    link = tmp_path / "reattach"
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError:
        if sys.platform != "win32":
            pytest.skip("Symbolic links are unavailable.")
        # Junctions need no privilege and are reparse points like symbolic links.
        subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(link), str(target)],
            check=True, capture_output=True, timeout=30,
        )
    with pytest.raises(FabricReattachError, match="not private"):
        reattach.ensure_private_directory(link)


def test_record_write_does_not_reuse_or_remove_an_existing_staging_file(tmp_path: Path) -> None:
    target = tmp_path / "record.json"
    stale = target.with_name(target.name + ".tmp")
    stale.write_bytes(b"earlier interrupted write")
    stale.chmod(0o644)
    reattach._atomic_write(target, b"record")
    assert target.read_bytes() == b"record"
    assert stale.read_bytes() == b"earlier interrupted write"
    if sys.platform != "win32":
        assert target.stat().st_mode & 0o077 == 0


def test_record_staging_collision_keeps_both_existing_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "record.json"
    target.write_bytes(b"previous record")
    identifier = reattach.uuid4()
    staging = target.with_name(f"{target.name}.{identifier.hex}.tmp")
    staging.write_bytes(b"another writer")
    monkeypatch.setattr(reattach, "uuid4", lambda: identifier)
    with pytest.raises(FabricReattachError, match="Cannot access"):
        reattach._atomic_write(target, b"replacement")
    assert target.read_bytes() == b"previous record"
    assert staging.read_bytes() == b"another writer"


def test_failed_record_write_keeps_previous_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, _ = RecordStore.acquire(
        "b" * 64, time.monotonic() + 5, threading.Event(), directory=tmp_path,
    )
    try:
        first = ready_record()
        store.write(first)

        def fail(source: object, target: object) -> None:
            raise OSError(SECRET)

        monkeypatch.setattr(reattach.os, "replace", fail)
        with pytest.raises(FabricReattachError, match="Cannot access") as error:
            store.write(ready_record(health="failed"))
        assert SECRET not in str(error.value)
        assert store.read() == first
        assert not list(tmp_path.glob("*.tmp"))
    finally:
        store.close()


def test_process_wide_slot_guard_refuses_second_client_immediately() -> None:
    guard = SlotGuard("c" * 64)
    try:
        with pytest.raises(FabricReattachError, match="already uses this reattach slot"):
            SlotGuard("c" * 64)
        SlotGuard("d" * 64).release()
    finally:
        guard.release()
        guard.release()
    SlotGuard("c" * 64).release()


def _literal_values(lines: list[str]) -> list[object]:
    tree = ast.parse("def _fabric_operation():\n" + "\n".join("    " + line for line in lines))
    return [node.value for node in ast.walk(tree) if isinstance(node, ast.Constant)]


def test_registry_and_probe_code_embed_values_only_as_literals() -> None:
    op_id = operation().op_id
    variable = "_fabric_owned_" + "e" * 32
    attachment = "1f0e0d0c-0b0a-4908-8706-050403020100"
    for lines, expected in (
        (reattach.registry_object(op_id, variable, True, False), {op_id, variable}),
        (reattach.registry_object_removed(variable), {variable}),
        (reattach.registry_function(op_id, "my_udf"), {op_id, "my_udf"}),
        (reattach.registry_stream(op_id), {op_id}),
        (reattach.registry_stream_stopped((attachment, op_id)), {attachment, op_id}),
        (reattach.marker_probe(attachment), {attachment}),
    ):
        assert expected <= set(_literal_values(lines))
    for bad in (
        lambda: reattach.registry_object("x'); import os; ('", variable, False, False),
        lambda: reattach.registry_object(op_id, "x'); import os; ('", False, False),
        lambda: reattach.registry_function(op_id, "a'b"),
        lambda: reattach.registry_function(op_id, "UPPER"),
        lambda: reattach.registry_stream_stopped(("x", "y")),
        lambda: reattach.marker_probe("'); import os; ('"),
    ):
        with pytest.raises(ValueError):
            bad()
    assert "attachment_id" not in "\n".join(reattach.marker_probe(None)).split("_marker.get")[0]


def test_probe_results_are_strictly_bounded() -> None:
    marker = "1f0e0d0c-0b0a-4908-8706-050403020100"
    op_id = operation().op_id
    run = "2f0e0d0c-0b0a-4908-8706-050403020100"
    valid: dict[str, Any] = {
        "marker": marker,
        "objects": [[op_id, "_fabric_owned_" + "a" * 32, False, False, True]],
        "functions": [[op_id, "my_udf", True]],
        "streams": [[op_id, run, run, "q1", False, True, True]],
    }
    probe = parse_probe(valid, max_objects=4, max_streams=2)
    assert probe.marker == marker and probe.streams[0].active
    assert parse_probe({"marker": None}, max_objects=4, max_streams=2).marker is None
    unnamed = {**valid, "streams": [[op_id, run, run, None, False, True, True]]}
    assert parse_probe(unnamed, max_objects=4, max_streams=2).streams[0].name is None
    for change in (
        {"marker": "x"}, {"objects": [[op_id, "evil", False, False, True]]},
        {"functions": [[op_id, "a b", True]]}, {"streams": [[op_id, run, run, "q", 1, 1, 1]]},
        {"objects": valid["objects"] * 5}, {"extra": 1},
        {"functions": valid["functions"] * 2},
    ):
        with pytest.raises(FabricReattachError, match="ownership marker"):
            parse_probe({**valid, **change}, max_objects=4, max_streams=2)