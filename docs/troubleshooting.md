# Cleanup, troubleshooting and diagnostics

[Back to the quick start](../README.md)

## Session cleanup and troubleshooting

| Mode | Remote close policy |
| --- | --- |
| Classic, default `livy_session_reuse=False` | Delete the session created or owned by this client |
| Classic, explicit `livy_session_reuse=True` | Publish a reusable ID only after successful, healthy Livy work; otherwise delete the owned session |
| Classic session that started a streaming query | Never retain for reuse; stop owned active queries when healthy and idle, then delete the session. Delete directly if unhealthy or uncertain; retain checkpoint files |
| `high_concurrency=True` | Attempt cancellation of known unfinished work, then release only this client's HC allocation; never delete shared compute |
| Tracked, `reattach` other than `"off"` | Mark the record as closing, then delete the session (with HC, release only the allocation) like the default; remove the record only after confirmed deletion, otherwise keep a cleanup record. `detach()` and a killed process keep the session |

Transient owned-session/allocation DELETE failures retry within a
`request_timeout` cleanup budget (30 seconds by default). Authentication,
permanent HTTP, and HTTPS-verification failures are not retried. Creation,
statement submission, and HC cancellation POSTs are never automatically replayed.
In HC, cancellation receives at most half the remote-cleanup budget so release
can still be attempted. Close can separately wait up to `request_timeout` for
the current local operation to release its lock.

If a `with`-block operation and adapter/PySpark cleanup both fail, the context
manager raises an exception group containing the **operation error first and
cleanup error second**. Normally this is `ExceptionGroup`; a body interruption
such as `KeyboardInterrupt` can require `BaseExceptionGroup`. A single failure
keeps its normal exception type. Inspect both errors rather than assuming the
last cleanup message explains why the workload failed.

- **"Livy cleanup could not be confirmed":** the remote resource may remain
  active. Classic cleanup includes a sanitized failure reason. Check the owned
  ID and its state in Fabric; repeated `stop()` calls do not start another
  deletion attempt once close has completed. Never stop shared HC compute to
  clean up just one client.
- **"Fabric could not start your high-concurrency (HC) session":** acquisition
  did not reach a usable session/REPL, so the requested Spark operation was not
  submitted. The message includes a recognized state (`Failed` or `Deleting`)
  and the HC allocation ID; unexpected state text is reported as `unrecognized`
  rather than exposing arbitrary server content. The state alone is not the
  underlying cause. Check Fabric Monitoring hub startup details, available Spark
  capacity and the selected published Fabric Environment, if configured. Close
  the client and create a new `FabricSparkSession` after addressing the issue;
  the adapter does not automatically reacquire or replay work. The HC allocation
  ID is a diagnostic identifier, not the shared compute activity name. Do not
  stop shared HC compute to clean up this client.
- **Reuse enabled, but the session stopped:** confirm the saved constructor
  setting was in effect before starting the process. An old environment setting
  has no effect. Check for failed/uncertain Livy work and cleanup errors; only
  healthy remote contexts are retained. A Python exception outside Livy does
  not by itself mark otherwise successful remote work unhealthy. A session that
  started a streaming query is never warm-retained, even after termination.
- **SQL rejected locally versus SQL pass-through failure:** the default is
  `sql_passthrough=False`. Opting in forwards otherwise unsupported SQL eagerly
  at `spark.sql()` time, not at a later action. Such commands are treated as
  possibly mutating even when they look read-only; remote failure or an
  unconfirmed outcome requires closing the client and checking remote state
  before resubmitting. Read-limit recovery below does not apply to pass-through.
  Settings/resource/cache commands and SQL `STREAM` relations stay locally
  rejected. See [SQL pass-through](api-guide.md#dataframe-api-equivalent).
- **FMLV SQL or refresh rejected:** use a schema-enabled lakehouse and a runtime
  that supports Fabric materialized lake views. Incremental refresh requires
  source change data feed; file ingestion requires an absolute OneLake URI and
  `FULL` refresh. Notebook `@fmlv` decorators and scheduling are not supported
  connector APIs. FMLV SQL does not require the streaming opt-in. See the
  [FMLV SQL contract](api-guide.md#fabric-materialized-lake-views).
- **Streaming disabled or incompatible with HC:** pass `allow_streaming=True`
  on a dedicated classic session, not an HC allocation. Supply an explicit finite
  trigger and writer checkpoint; `sql_passthrough=True` does not enable
  streaming, and `processingTime`, listeners and `processAllAvailable` are not
  implemented. See [streaming scope](api-guide.md#structured-streaming-phase-1-opt-in).
- **Streaming failure or wait timeout:** a typed Spark start rejection or a
  query's `StreamingQueryException` leaves the client usable; a rejected
  `toTable` start may already have created its target. A transport failure or
  lost start acknowledgement remains fail-closed and must not be replayed.
  `awaitTermination(timeout)` returning `False` does not stop the query: call
  `query.stop()` after the wait returns, or close the owning session. Do not
  issue concurrent actions while waiting. Query handles cannot be recovered
  after process exit; inspect the owned session in Fabric if cleanup was
  unconfirmed. See [query control](api-guide.md#query-control) and
  [lifetime and cost](api-guide.md#lifetime-cost-and-limits).
- **Remote Spark analysis errors:** recognized failures retain a safe Spark
  condition such as `TABLE_OR_VIEW_NOT_FOUND` and an actionable explanation.
  Known exception classes are identified without copying remote SQL, object
  names, values, credentials or tracebacks. Full diagnostics remain in the
  Fabric Spark driver logs; unrecognized failures use a redacted message.
  Failed reads and analysis requests raise the matching PySpark exception
  (`AnalysisException`, `ParseException`, `ArithmeticException`,
  `NumberFormatException`, `IllegalArgumentException`, `SparkRuntimeException`,
  `QueryExecutionException` or `PythonException`), so `except AnalysisException:`
  works. `getCondition()` and `getSqlState()` return the condition and SQLSTATE for
  the six recognized analysis conditions and are `None` otherwise. Message
  parameters are always empty. Write failures and unrecognized failures stay
  `SparkConnectGrpcException`, because a failed write may still have changed data.
  Materialized lake view and Fabric streaming table statements run as writes, so
  their `[MLV_...]` conditions stay in the message only (see below).
  After a confirmed terminal, recognized read-analysis failure, a new operation
  can use the same owned session/REPL following a health/identity check. The
  failed statement is never replayed. This recovery is disabled for writes,
  sessions with Python execution enabled or owned cache/checkpoint state,
  nonterminal/truncated errors, and uncertain outcomes. These failures still
  require closing the client. A session recovered from an analysis failure is
  deleted on close rather than published for warm reuse.
- **Fabric materialized lake view fails with an `[MLV_...]` condition:** the
  connector keeps only Fabric's condition and a hint. The failure ends the client;
  open a new one to continue. Common conditions:
  - `MLV_CONSTRAINT_VIOLATION`: rows broke an `ON MISMATCH FAIL` constraint. Fix the
    source rows or use `ON MISMATCH DROP`.
  - `MLV_SOURCE_ENTITY_NOT_FOUND`: a source table or view was dropped or is
    inaccessible. Restore the source, or drop and recreate the view.
  - `MLV_SCHEMA_MISMATCH`: `CREATE OR REPLACE` changed the output columns. Drop the
    view and create it again.
  - `MLV_INGEST_CHANGES_REQUIRED`: an `APPEND_ONLY` or `MIRROR` file-ingesting view
    was refreshed without `FULL`. Use `REFRESH MATERIALIZED LAKE VIEW name FULL`.
  - `MLV_INGEST_SCHEMA_DRIFT`: files no longer match a `FIXED`-schema view. Restore
    matching files or recreate the view with `'schema_mode' = 'DYNAMIC'`.
  Full diagnostics remain in the Fabric Spark driver logs. In a lakehouse without
  schemas, MLV SQL may fail with `ParseException` where Fabric has not enabled MLVs
  for such lakehouses.
- **Fabric streaming table fails with `MLV_STREAMING_INVALID_CONNECTION`:** on
  Fabric Runtime 2.0, Livy sessions cannot resolve the Kafka connection, so `CREATE`
  and `REFRESH STREAMING TABLE` fail even with a valid connection. The failure ends
  the client, and a failed `CREATE` leaves a draft table that SQL cannot drop:
  delete its `Tables/<schema>/<name>` folder in OneLake. Create and refresh these
  tables from a Fabric notebook instead. See
  [Fabric streaming tables](api-guide.md#fabric-streaming-tables-opt-in).
- **"The plan nests more deeply than the local bridge can decode":** the local
  protobuf decoder accepts about 100 nesting levels, which is roughly 48 chained
  DataFrame transformations such as repeated `withColumn` calls. Nothing was sent
  to Fabric and the client stays usable. Add columns with one `withColumns({...})`
  or `select(...)`, or materialize an intermediate result with `localCheckpoint()`
  or a table and continue from it.
- **Typed result exceeds `max_result_rows` or `max_result_bytes`:** a complete,
  recognized remote size-limit rejection from a read returns no partial result
  and leaves the same client usable. Request fewer rows/columns or a smaller
  result explicitly; the rejected operation is never replayed automatically.
  This does not apply to malformed/truncated responses, transport failures,
  arbitrary remote errors, cleanup failures or write-result overflows. A write
  may already have changed data; an unconfirmed write result still blocks the
  client and requires checking the destination before any retry.
- **`FabricReattachError`:** a tracked session was not attached, created or
  released safely. The message names the reason and, when known, the Livy
  session ID; the error's `reason` attribute is a stable code. When
  `reattach="new"` was replacing a session, `previous_livy_session_id` (with
  HC, the allocation ID) and `previous_operation` name it and its unresolved
  operation. The record is kept unless the message says otherwise. Common cases:
  - *ownership marker* or *creation binding*: the session is not the one this
    slot created, or its interpreter restarted. It was neither attached nor
    deleted. Inspect it in Fabric; `reattach="new"` abandons the slot and
    reports the ID instead of deleting an unverified session.
  - *unconfirmed outcome* for a creation: a crash happened between journaling a
    creation and Fabric's reply, and no unique session with the slot's name was
    found yet. HC allocations cannot be listed, so with HC this always applies.
    Use `reattach="new"`.
  - *creation request was not sent*: the attach deadline expired or the client
    closed before Fabric was asked for a session. Nothing was created and the
    slot's previous record is unchanged; retry.
  - *keep_alive_for is unavailable with high_concurrency=True*: HC keepalives
    would extend shared compute; reattach an HC slot within Fabric's idle
    lifetime of its allocation instead.
  - *still running*: an operation from the previous client has not finished. It
    is never interrupted or repeated; retry the attach later.
  - *allow_python_udfs* or *allow_streaming*: the session holds state that needs
    that option. Enable it, or use `reattach="new"`.
  - *retry its cleanup* or *cleanup record was kept*: a previous close or
    abandon could not confirm deletion. `reattach="new"` retries it. An
    unresolved operation of the abandoned session stays in the record and is
    named in the message and in `reattach_info.previous_operation` (for
    example *Previous operation: write (unknown)*); check its destination.
  - *already uses this reattach slot* or *Timed out waiting for another
    process*: another client owns the slot. Detach or close it, or choose
    another `reattach_slot`.
  - *keepalive process did not confirm startup*: the session was detached, but
    no keeper runs, so Fabric's inactivity timeout applies.
- **"This reattached session is fenced":** the previous client left a write or
  other mutation whose outcome is failed or unknown, or ended unhealthy.
  `reattach_info.previous_operation` names its kind and outcome. Check the
  affected destination, then call `spark.acknowledge_reattach()`. Nothing is
  replayed automatically.
- **"detected by a keepalive":** with `keepalive_interval`, an idle keepalive
  found the session gone or its interpreter failed. No operation was submitted;
  create a new session (or use `reattach="auto"`).
- **No printed output yet:** startup, session-lease waits, and remote statement
  polling can precede the first result. A `livy_statement_prepared` log event
  does not prove acceptance or completion. Check Fabric state and the complete
  traceback, not only the last cleanup message.
- **SDP interrupted but driver stop not confirmed:** the error preserves the
  underlying cancellation failure. The borrowed-session helper does not close
  your session, and an interruption is not rollback. Close/reconcile the owning
  session and inspect Fabric before retrying or deleting its storage. The CLI
  reports a failure, not a successful stop, when cancellation cannot be confirmed.
- **SDP `dry-run` starts Spark:** this is remote graph validation and consumes
  capacity, not an offline syntax command. Use offline tests or `--help` without
  authorization; obtain explicit approval for either run mode. SDP cannot use HC
  or reattach, and its `allow_pipelines` flag does not enable Kafka SQL.

Forced process/debugger termination does not guarantee cleanup or reuse.
With an opt-in tracked mode it leaves an attachable record instead; see
[reattach](sessions.md#reattach-after-client-termination).
Release acknowledgement is not proof that Fabric has already reclaimed compute,
and session closure is not a transaction rollback.

Do not rely on garbage collection to close a session. The Fabric session finalizer
deliberately performs no cleanup. Use `with FabricSparkSession(...)` or
`spark.stop()` in `finally`.

### Monitoring hub activity names

Fabric generates activity names; the adapter does not send a custom activity
name or derive it from the Python filename. Classic runs have been observed as
`<LakehouseName>_<LivySessionId>`. Fabric
[documents HC names](https://learn.microsoft.com/en-us/fabric/data-engineering/high-concurrency-livy#monitoring)
as `HC_<LakehouseName>_<LivySessionId>`, using the **underlying** Livy session ID,
not the HC allocation or REPL ID.

Tracked sessions (opt-in `reattach`) are created with a `fabric-connect-<uuid>`
Livy session name, which Fabric may also display.

Several HC clients may therefore share one monitoring activity. The optional
`session_tag` requests packing; it does not set that activity's name. Correlate
actual IDs in the adapter logs rather than relying on a display-name format.

## Optional adapter logging

Set `ADAPTER_LOGGING=true` before session construction. Logs append to daily
`adapter-YYYY-MM-DD.jsonl` files, rolling over on the next event after local midnight.
Disabled logging creates no files.

Writers in separate client/helper processes lock each complete record before
appending and flushing it to the shared daily file. Lock contention waits up to
10 seconds, then raises an explicit logging error instead of silently dropping
the record. A persistent `.adapter.lock` sidecar leaves the JSONL files readable
by log viewers during writes. Use a local directory with operating-system
file-lock support; do not remove the sidecar while writers are running.

The December 11 repeat parsed 794 records with zero malformed lines across the
logged HC runs, including helper processes. This scoped check verifies the
concurrent-write fix, not payload redaction or every filesystem's lock semantics.
See [current validation](development.md#current-validation).

Source/editable installs use repository-root `logs`, regardless of launch directory.
Installed packages detect a checkout above the working directory, otherwise using
the initial working directory's `logs`. Override with `adapter_log_directory`;
relative overrides are fixed at construction and do not enable logging themselves.

Records include timestamp, process/session/operation IDs, incoming `logical_plan`,
and exact `livy_statement_prepared` code. A prepared statement is **not proof of
successful submission**. Replaying a response does not log or submit another
workload. Log-write failures are explicit and prevent unlogged statement submission.

Classic reuse events carry `livy_session_id`. HC lifecycle events are
`livy_hc_acquired`, `livy_hc_ready`, and `livy_hc_release_requested`; readiness
records correlate `hc_session_id`, `livy_session_id`, and `repl_id`. The local
Connect `session_id` is a different identifier. An HC release-requested event
records API acknowledgement, not verified terminal cleanup. Raw packing tags
are omitted from lifecycle events. These events are not a complete HTTP/polling
trace or durable reuse journal; interpret them alongside successful context exit.
Retain the full application traceback when diagnosing failures.

**Logs contain full queries, identifiers, literals, local-data payloads, and write
options.** They do not redact these payloads, apart from a best-effort credential
filter. The filter blanks:
- values after keys that name SASL, JAAS, password, secret, token, credential, key,
  keystore, truststore, certificate or cert settings;
- literals that embed such a key;
- PEM blocks (`-----BEGIN ...`);
- in text that mentions Kafka, everything from the first `OPTIONS`;
- every option value of a data source, read, write or stream start that mentions Kafka. Authentication headers/credentials
and result rows are not separate diagnostic fields. Restrict access and manage
retention/disk usage; logs are Git-ignored and excluded from package builds.

Open JSONL with a viewer, or launch the local Log Explorer from a repository
checkout (the viewer is not included in the wheel):

```powershell
.\.venv\Scripts\python.exe tools\log_dashboard.py
```

Alternatively use [open_log_dashboard.cmd](../tools/open_log_dashboard.cmd).
The read-only loopback server opens a browser and discovers root logs. Use
`--directory "D:\other\logs"` or `--no-browser` as needed; Ctrl+C stops it.
Refresh to see appended events, filter/group by IDs, expand payloads, or compare
two rows. Limits are 20 MiB/file, 60 MiB/selection, and 50,000 entries; malformed
lines/read failures are reported. Processing stays local, with no external uploads
or persistent browser storage. The viewer does not redact content.

## Debugging in VS Code

With a repository checkout, select its `.venv` interpreter and the **Fabric: batch analytics
(debugger-safe)** profile in [launch.json](../.vscode/launch.json), then set breakpoints
in [batch_analytics.py](../examples/batch_analytics.py) and press F5.

The profile sets `FABRIC_DEBUGGER_SAFE_MODE=true` and `subProcess=false`, moving
the same bridge/authentication/Livy backend into an automatically managed local
helper. Otherwise a breakpoint can pause the bridge needed by synchronous
DataFrame inspection and appear to hang. Normal runs stay in-process.

You can instead pass `debugger_safe=True`; keep `subProcess=false` and do not
attach to the helper. Credentials cross an anonymous pipe, not argv, environment,
or temporary files. Startup/cleanup failures are explicit, with no silent fallback.

Variable inspection may request settings/schema or eager-display data and start a
Livy session while paused. Avoid watches that repeatedly execute actions. Remote
Spark computations cannot be stepped through locally. A queued Fabric session is
also a possible wait, distinct from debugger deadlock; startup has a finite deadline.
Prefer normal context exit: helper cleanup on parent-pipe EOF is attempted, but
forced debugger termination does not guarantee remote cancellation or reuse.
