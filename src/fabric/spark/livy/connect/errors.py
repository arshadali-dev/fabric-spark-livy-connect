"""Safe, user-facing connector failures."""

from dataclasses import dataclass


@dataclass(frozen=True)
class PreviousOperation:
    """The classified outcome of an operation the previous client did not finish."""

    kind: str
    outcome: str


class FabricSparkError(RuntimeError):
    """A connector failure whose message is safe to surface to the application."""


class FabricAuthenticationError(FabricSparkError):
    """Fabric credentials could not be acquired or were rejected."""


class FabricLivyError(FabricSparkError):
    """A Fabric Livy request or execution failed."""


class FabricRemoteError(FabricLivyError):
    """A remote failure described using only adapter-controlled diagnostics.

    ``spark_exception`` and ``condition`` hold only allowlisted identifiers, never remote
    text, so the bridge can raise the matching typed Spark exception in the client.
    """

    def __init__(
        self, message: str, *, spark_exception: str | None = None,
        condition: str | None = None,
    ) -> None:
        super().__init__(message)
        self.spark_exception = spark_exception
        self.condition = condition


class FabricRemoteAnalysisError(FabricRemoteError):
    """A recognized Spark analysis failure, with no remote message parameters."""

    def __init__(self, condition: str, summary: str, *, terminal: bool) -> None:
        self.terminal = terminal
        super().__init__(
            f"Remote Spark analysis failed (AnalysisException) [{condition}]. {summary} "
            "See the Fabric Spark driver logs for full diagnostics.",
            spark_exception="AnalysisException", condition=condition,
        )


class FabricStreamingQueryError(FabricRemoteError):
    """A streaming query terminated with an exception; only Spark conditions are retained."""

    def __init__(self, error_class: str | None, cause: str | None) -> None:
        self.error_class = error_class
        self.cause = cause
        detail = f" [{cause}]" if cause else ""
        super().__init__(
            f"The remote streaming query failed{detail}. "
            "See the Fabric Spark driver logs for full diagnostics."
        )


class FabricTimeoutError(FabricLivyError):
    """A finite execution or session deadline expired."""


class FabricLivyRequestError(FabricLivyError):
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code
        super().__init__(f"Fabric Livy rejected the request (HTTP {status_code}).")


class FabricSessionReuseError(FabricSparkError):
    """Reusable-session identity, metadata, or locking could not be verified."""


class FabricUnknownOutcomeError(FabricLivyError):
    """A request may have executed and must not be blindly repeated."""


class FabricResultError(FabricLivyError):
    """A display payload is incomplete, malformed, or exceeds the allowed size."""


class FabricResultLimitError(FabricResultError):
    """A complete remote statement explicitly rejected its bounded result."""


class FabricPythonError(FabricLivyError):
    """An allowlisted remote Python compatibility or registration failure."""


class FabricLoggingError(FabricSparkError):
    """An explicitly requested diagnostic log could not be written."""


REATTACH_REASONS = {
    "not_tracked": "This operation requires reattach='auto', 'require' or 'new'.",
    "closed": "The tracked session is already closed or detached.",
    "identity": (
        "Reattach requires an identity-bearing Fabric token with tenant and object IDs. "
        "Set reattach='off' if the credential uses an opaque token."
    ),
    "slot_in_use": (
        "Another client in this process already uses this reattach slot. Close or detach "
        "it first, or choose a different reattach_slot."
    ),
    "slot_busy": (
        "Timed out waiting for another process to release this reattach slot. Close or "
        "detach the other client, or choose a different reattach_slot."
    ),
    "storage": (
        "Cannot access the private reattach record. Check user-cache permissions and disk "
        "space, or set reattach='off'."
    ),
    "storage_insecure": (
        "The reattach record directory is not private to this user; it was not used."
    ),
    "record_invalid": (
        "The reattach record for this slot is invalid or was modified. It was kept; use "
        "reattach='new' to abandon it."
    ),
    "binding_mismatch": (
        "The reattach record does not match this workspace, lakehouse, environment, schema "
        "or backend. It was kept; use reattach='new' to abandon it."
    ),
    "no_record": "No tracked session exists for this slot; reattach='require' never creates one.",
    "session_gone": (
        "The tracked Livy session no longer exists; reattach='require' never creates one. "
        "Use reattach='auto' or 'new'."
    ),
    "session_gone_unresolved": (
        "The tracked Livy session ended with an unresolved operation or an unhealthy "
        "record, so it was not replaced automatically. Check any affected destination, "
        "then use reattach='new'."
    ),
    "creation_unresolved": (
        "A previous session creation for this slot has an unconfirmed outcome; a Livy "
        "session may exist. Use reattach='new' to abandon it."
    ),
    "creation_failed": "Fabric rejected the session creation; no tracked session was created.",
    "creation_not_started": (
        "No new session was created: the creation request was not sent because the attach "
        "deadline expired or the client closed. The slot's previous record was kept; retry."
    ),
    "binding_unverified": (
        "The Livy session does not match the record's creation binding. It was not "
        "attached or deleted; use reattach='new' to abandon it."
    ),
    "marker_mismatch": (
        "The Livy session does not carry this slot's ownership marker. It was not attached "
        "or deleted; use reattach='new' to abandon it."
    ),
    "remote_unverified": (
        "The tracked session could not be verified (authentication, transport or an "
        "unknown remote state). The record was kept; retry later."
    ),
    "operation_running": (
        "An operation from the previous client is still running and was not interrupted. "
        "The record was kept; retry after it finishes."
    ),
    "capability_python_udfs": (
        "The tracked session holds state that needs allow_python_udfs=True. Enable it, or "
        "use reattach='new'."
    ),
    "capability_streaming": (
        "The tracked session holds streaming queries that need allow_streaming=True. "
        "Enable it, or use reattach='new'."
    ),
    "cleanup_pending": (
        "A previous close of this slot's session was not confirmed. Use reattach='new' "
        "to retry its cleanup."
    ),
    "cleanup_unconfirmed": (
        "Deletion of the abandoned Livy session could not be confirmed. A cleanup record "
        "was kept; retry with reattach='new'."
    ),
    "keeper_credential": (
        "keep_alive_for requires Azure CLI authentication or certificate authentication "
        "without a password; other credentials cannot be recreated without passing secrets."
    ),
    "keeper_hc": (
        "keep_alive_for is unavailable with high_concurrency=True: activity in one REPL "
        "would also extend the shared HC compute."
    ),
    "keeper_failed": (
        "The session was detached, but its keepalive process did not confirm startup. "
        "Fabric's inactivity timeout applies."
    ),
}


class FabricReattachError(FabricSparkError):
    """A tracked session could not be safely attached, created, detached or released."""

    def __init__(
        self, reason: str, *, session_id: str | None = None,
        previous_livy_session_id: str | None = None,
        previous_operation: PreviousOperation | None = None,
    ) -> None:
        if reason not in REATTACH_REASONS:
            raise ValueError("Unknown reattach failure reason.")
        self.reason = reason
        self.session_id = session_id
        # For high_concurrency=True, the previous HC allocation ID.
        self.previous_livy_session_id = previous_livy_session_id
        self.previous_operation = previous_operation
        suffix = f" Livy session ID: {session_id}." if session_id is not None else ""
        if previous_livy_session_id is not None:
            suffix += f" Previous Livy session ID: {previous_livy_session_id}."
        if previous_operation is not None:
            suffix += (
                f" Previous operation: {previous_operation.kind} "
                f"({previous_operation.outcome})."
            )
        super().__init__(REATTACH_REASONS[reason] + suffix)


class UnsupportedOperationError(FabricSparkError):
    """The requested operation is outside the supported preview capabilities."""
