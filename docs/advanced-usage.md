# Advanced workloads

[Back to the quick start](../README.md)

## FMLV, streaming and SDP entry points

[Fabric materialized lake view SQL (FMLV)](api-guide.md#fabric-materialized-lake-views)
supports create, refresh, inspect, rename and drop on a schema-enabled lakehouse.
This is native SQL lifecycle support, not notebook `@fmlv` decorators or a
streaming query; it does not require `allow_streaming=True`.

[Finite-trigger Structured Streaming](api-guide.md#structured-streaming-phase-1-opt-in)
is a separate, disabled-by-default opt-in for dedicated classic sessions. See
the [runnable FMLV and streaming examples](examples.md) for generated-data checks,
explicit billable authorization and scoped cleanup. Batch checkpoint settings
below do not configure a streaming writer's `checkpointLocation`.

[Spark Declarative Pipelines](api-guide.md#spark-declarative-pipelines-opt-in)
uses a third path: `allow_pipelines=True` compiles SQL/Python definitions locally
and invokes Fabric's Spark 4.1 engine in-process on a dedicated driver session.
Use its installed `spark-pipelines` CLI or borrowed-session `run_pipeline` helper;
no hosted Connect server is deployed. HC, reattachment and detached runs are not
supported; writes stay in the same lakehouse and storage must be remote.

[Fabric Kafka streaming tables](api-guide.md#fabric-streaming-tables-opt-in)
are yet another, experimental SQL gate (`allow_fabric_streaming_tables=True`),
not SDP or `allow_streaming`. Livy connection resolution remains service-blocked;
no inline credentials, arbitrary Kafka source, automatic replay or destructive
OneLake table cleanup is provided. New dev8 SDP examples are offline-tested only;
historical live results do not qualify this new path.

The December 11 repeat exercised compatible state, ML and Python workloads on
both backends. These are scoped live results, not universal runtime or provider
certification; see [current validation](development.md#current-validation).

## Numeric expression precision

Python `Decimal` literals retain their fractional digits and widen the client's
declared decimal precision/scale when needed, up to Spark's 38-digit limit.
Values requiring more precision fail before submission rather than round
silently. The same compiler handles filters, arithmetic and write predicates,
including Delta merge assignments and conditional overwrites.

Single integer `fillna` values that cannot round-trip through a double use a
precision-preserving map on the remote driver. Numeric target types are resolved
there, not by an extra client-side Fabric action. Global fills quote column names;
explicit subsets retain Spark's resolution rules. Nonnumeric columns remain
unchanged. Floating-point target columns still have their declared type's normal
precision limits.

`F.bitwise_not` and `F.positive` use the corresponding numeric Spark functions,
separately from logical NOT. An explicit `approx_count_distinct` relative standard
deviation must be a finite double literal and is passed without an added cast.
These changes do not relax function allowlists or retry failed remote operations.

Float and double literals may be `NaN`, `Infinity` or `-Infinity`
(`F.lit(float("nan"))`), as in Spark Connect. Python `timedelta` literals compile to
`interval day to second` values with microsecond precision. Pivot values,
replacement maps, window frame offsets and function options that must be finite
still reject non-finite numbers.

## Owned cache and checkpoint state

`cache()`, `persist(StorageLevel...)`, `unpersist(blocking=...)` and `storageLevel`
use owned remote DataFrame state, not locally replayed responses. Native
shared-state operations are **classic-session-only**; they do not change the
existing HC analytics contract. Remote cache size is not bounded by the final
result-row limit. Always close the session explicitly.

Durable checkpoints require an explicit `checkpoint_storage_root`. Use storage
already accessible to the remote Spark runtime:

```python
with FabricSparkSession(
    workspace_id="<workspace-id>",
    lakehouse_id="<lakehouse-id>",
    authentication="azure-cli",
    checkpoint_storage_root=(
        "abfss://<workspace>@onelake.dfs.fabric.microsoft.com/"
        "<lakehouse>/Files/checkpoints"
    ),
) as spark:
    cached = spark.range(10).persist()
    cached.count()
    saved = cached.checkpoint(eager=True)
    cached.unpersist(blocking=True)
    saved.show()
```

The root must be an absolute `abfss`, `hdfs` or `s3a` URI without query/fragment
credentials or parent-directory traversal. Durable files are written under an
owned location and **are not automatically deleted**; arrange their retention
and cleanup separately. Checkpoint handles do not survive adapter-session
termination or provide operation recovery across process restart.

These batch DataFrame checkpoints are separate from Structured Streaming's
`writeStream.option("checkpointLocation", ...)`. The batch
`checkpoint_storage_root` setting does not configure streaming checkpoints;
see [streaming sinks and checkpoints](api-guide.md#sinks-output-modes-and-checkpoints).

`localCheckpoint(eager=...)` needs no durable storage root but retains Spark's
unreliable, executor-local semantics: losing cached blocks can lose the result.
An explicit local-checkpoint storage level requires remote runtime support.
Eager checkpoints materialize on creation; lazy checkpoints defer materialization.
Neither guarantees transactional rollback or low remote memory usage.

The registry defaults are `max_remote_objects=128` and
`max_remote_plan_bytes=1_048_576`; object identities/retained plan bytes are bounded
independently of result limits. The identity budget counts objects issued over
the session lifetime, not just currently live handles. Cache lookup is tied to
the originating plan identity; it is not a global Spark cache inspection API.
Unknown, released and foreign handles are rejected, and failed/uncertain state
operations are not automatically replayed.
Checkpoint results and their finalizers remain bound to the originating Fabric
session, even when another session is active or the call runs on a worker thread.
Checkpoint decoding temporarily selects that owner only on the calling thread;
it does not replace the process-wide default session.

HC permits owned **local** checkpoints, but rejects cache/persist/unpersist,
storage-level analysis and durable checkpoints. Durable checkpoint directory
changes are restored on the classic SparkContext; no shared HC directory is
mutated. Dropped checkpoint handles retain their backing state until session
close so dependent checkpoints/views do not lose it prematurely.

**Classic sessions that use owned state or register Python functions are not
warm-retained**, even with `livy_session_reuse=True`. Cleanup releases owned
in-memory state and then deletes the owned classic context. Durable files remain
the caller's retention responsibility. Ordinary analytics-only warm reuse is
unchanged. Cleanup failures remain visible, including paired state-cleanup and
session-release failures.

## Opt-in Python and pandas execution

Python execution is disabled by default (`allow_python_udfs=False`). Opt in on
the session only for code and serialized plans you trust:

```python
from fabric.spark.livy.connect import FabricSparkSession
from pyspark.sql.connect import functions as F
from pyspark.sql.types import LongType

with FabricSparkSession(
    workspace_id="<workspace-id>",
    lakehouse_id="<lakehouse-id>",
    authentication="azure-cli",
    allow_python_udfs=True,
) as spark:
    @F.udf(returnType=LongType(), useArrow=False)
    def increment(value):
        return None if value is None else value + 1

    spark.range(3).select(increment("id").alias("incremented")).show()
```

This capability uses the pinned client's serialized callable payloads rather
than a new approved-function registry. Payloads are checked without local
unpickling, then decoded remotely only after compatibility checks. The default
`max_python_udf_bytes` budget is **262,144 bytes (256 KiB)**, independent of final
result and local-Arrow input limits.

**This is trusted remote Python execution, not a sandbox.** Closures can capture
sensitive values and execute with the remote runtime's permissions. Never capture
credentials or unrelated application objects. Opt-in adapter logging can include
serialized closures as well as source/data; treat those logs as sensitive.
Disabling the flag rejects serialized Python plans; merely obtaining an active
session does not enable them.

The local and remote Python **major/minor versions must match**: the Fabric
Runtime 2.0 target uses **Python 3.13**. The execution profile requires
**remote PySpark 4.1.x** and the **same bundled cloudpickle version** as the
pinned 4.1.1 client (**3.1.2**). Vectorized operations additionally
require **pandas >= 2.2 and PyArrow >= 15**, plus every module imported by your
function on the remote driver/executors. Other runtime versions are explicitly
rejected rather than assumed compatible. Configure these dependencies in the
published Fabric Environment. An otherwise successful Python 3.13 client connection does not prove
compatibility with a Python 3.11 worker. Unsupported runtime/schema/evaluation
combinations must be fixed explicitly, not retried using another execution mode.

The subset includes scalar Python UDFs (ordinary or Arrow-optimized), scalar and
scalar-iterator pandas UDFs, `mapInPandas`/`mapInArrow`, grouped
`applyInPandas`/`applyInArrow`, and their cogrouped equivalents with declared schemas.
Grouped aggregate/window UDFs, table UDFs, stateful streaming Python families and
unsupported resource-profile/ordering options remain rejected. Trusted streaming
`foreachBatch` callbacks are covered under
[Structured Streaming](api-guide.md#trusted-foreachbatch).
Return shape, nulls, key arguments and Arrow
conversion follow the native operation's contract. A complete group or cogroup
can occupy worker memory regardless of batch size; bounded final results do not
bound group size, scan cost, Python side effects or peak memory.

`spark.udf.register` accepts simple, unqualified ASCII names (up to 128
characters). Names must be unused remotely or previously registered by this
adapter session; existing built-ins or other remote functions are not overwritten.
Successful registrations become available to supported named-function expressions
and SQL. Registration names are bounded by `max_remote_objects`, cleaned up on
healthy close, and do not survive as reusable session state. Failed registration
does not publish a local name; remote failures or lost acknowledgements must not
be blindly retried. The client-only DataFrame-debugging configuration is fixed
to `false`; it does not query or mutate a remote SQLConf.

## Stateless ML transformers

Use the standard `pyspark.ml.feature` classes on supported DataFrames:

```python
from pyspark.ml.feature import Tokenizer, StopWordsRemover

tokens = Tokenizer(inputCol="text", outputCol="tokens").transform(spark.table("documents"))
filtered = StopWordsRemover(inputCol="tokens", outputCol="filtered").transform(tokens)
filtered.select("filtered").show()
```

Supported transformers are **Tokenizer**, **RegexTokenizer**,
**StopWordsRemover** and **Binarizer**. Explicit client parameters are validated
and passed to the native remote transformer. Single-column default output names
retain the client UID. Multi-column StopWordsRemover/Binarizer forms require
paired input/output names; thresholds must be finite. Parameter arrays are
limited to 4,096 items. Native Spark validates input schemas and regex/locale
semantics; validation failures are not converted into empty success results.
The pinned client cannot infer ML parameter types from empty Python lists
(including `stopWords=[]`); such inputs can fail before reaching the adapter.
No global client monkey-patch or silent replacement of those parameters is applied.

Composition means chaining these transforms with each other and supported
DataFrame operations. Binarizer's
scalar numeric inputs avoid the currently unsupported vector-UDT transport.
Schema inspection and typed results retain the existing supported-type and
row/byte bounds.

StopWordsRemover construction performs two allowlisted remote metadata calls for
its default locale and English stop words, even before `transform`. Its static
`loadDefaultStopWords` accepts the native documented language set. This can start
the lazy Fabric session; no arbitrary remote object/method invocation is enabled.
See [the runnable example](../examples/stateless_ml.py).

## Remote file readers

The batch `DataFrameReader` subset supports CSV, JSON, Parquet, and text,
including `format(...).load(...)`, explicit schemas, remote schema inference,
string options, and multiple paths:

```python
orders = (
    spark.read.schema("id BIGINT, amount DOUBLE")
    .option("header", True)
    .csv(["Files/input/orders-a.csv", "Files/input/orders-b.csv"])
)
orders.groupBy("id").sum("amount").show()

events = spark.read.option("multiLine", True).json("Files/input/events.json")
history = spark.read.parquet("abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>/Files/history")
lines = spark.read.text("Files/input/notes.txt")
```

Paths are resolved by **remote Fabric Spark**, not the client filesystem. A
relative `Files/...` path refers to the attached lakehouse.
Use remotely accessible storage and credentials
already authorized for it. Schema inference and reader options retain the remote
provider's semantics; incompatible options or runtime restrictions can still
fail remotely. JDBC, custom providers, and executable reader extensions are not
enabled; streaming reads use the separate opt-in
[Structured Streaming](api-guide.md#streaming-sources) subset.

Generic `load()` requires an explicit allowlisted `format`; the adapter does not
guess the remote session's default provider. Explicit client-local paths
(`file:`, Windows drive/UNC paths) and ambiguous combinations of path arguments
and path options are rejected. Use a path argument or one `path` option, not both;
the internal `paths` option is unsupported.

Reader plans compose with the existing transformations, schema/explain, typed
results, and write APIs. Result limits apply to returned data, not remote input
size or inference/scan cost. No new credential audience or storage-copy service
is introduced.

Named Delta tables also support time travel through the standard reader API:

```python
snapshot = spark.read.option("versionAsOf", 0).table("dbo.orders")
at_time = spark.read.option("timestampAsOf", "2026-10-07 04:00:00").table("dbo.orders")
```

Option names are case-insensitive. Supply one snapshot selector, not both;
duplicate case variants and other named-table options are rejected. Versions
must be canonical decimal integers from `0` through `9223372036854775807`,
without signs, whitespace or leading zeros. Timestamps accept ISO dates or
date-times (space or `T` separator, up to six fractional-second digits and
optional `Z` or `+/-HH:MM` offset). Timestamp text is forwarded unchanged for
Spark to interpret; the adapter does not convert timezones.
Native Delta history retention and permissions apply.
Snapshots compose with supported transformations, joins and batch writes.

### Reader and benchmark validation

[milestone1_analytics.py](../examples/milestone1_analytics.py) provides generated-data,
remote-reader, and benchmark checks. It selects Azure CLI authentication,
loads root `.env` target settings, disables warm reuse, and closes its owned
session/HC allocation on success or failure.

```powershell
# Read-only generated-data answers and catalog identity.
.\.venv\Scripts\python.exe examples\milestone1_analytics.py

# Read-only CSV/JSON/Parquet/text checks against existing remote fixtures.
.\.venv\Scripts\python.exe examples\milestone1_analytics.py --suite readers --fixture-root Files/milestone1-fixtures

# Optional existing namespace and table-existence assertions.
.\.venv\Scripts\python.exe examples\milestone1_analytics.py --namespace lakehouse.validation --expect-table orders --expect-missing-table deliberately_absent

# Complete argument, fixture and reference-manifest contracts.
.\.venv\Scripts\python.exe examples\milestone1_analytics.py --help

# OFFLINE: validate local arguments and list required fixture paths, without auth.
.\.venv\Scripts\python.exe examples\milestone1_analytics.py --suite readers --fixture-root Files/milestone1-fixtures --preflight-only
```

The fixture root must contain `numbers.csv` (header `id,label`, rows `1,alpha`
and `2,beta`), `numbers.json` (the same two rows as JSON objects),
`numbers.parquet` (`id BIGINT, label STRING`, same two rows), and `lines.txt`
(lines `alpha` and `beta`). Each path may instead be a Spark data directory with
exactly those rows. Provision/upload fixtures separately; the reader mode does
not create or delete them. Typed schemas and duplicate-preserving unordered
answers are checked, not merely successful execution.

`--namespace` reports Spark's native current database without assuming a leaf or
multipart representation. Add `--expect-database <exact-value>` only when that
expected value is known. All modes also accept `--debugger-safe` and
`--high-concurrency`.

For controlled benchmark data already accessible to Fabric:

```powershell
.\.venv\Scripts\python.exe examples\milestone1_analytics.py --suite tpch --sql-file .\tpch.sql --expected .\tpch-expected.json --input-schema lakehouse.tpch --scale-factor 1

# WRITES: requires a dedicated existing output schema and absent output tables.
.\.venv\Scripts\python.exe examples\milestone1_analytics.py --suite coffee --sql-file .\coffee.sql --expected .\coffee-expected.json --input-schema lakehouse.coffee --allow-writes --output-schema lakehouse.coffee_validation
```

SQL and trusted expected-answer JSON files are loaded **locally**. The parser
supports 22 TPC-H statements (`{schema}`/`{SF}` substitutions)
and coffee Q00 warm-up plus Q01-Q17 headers, including its warm-up without a
semicolon. Third-party SQL and datasets are not bundled.

Add `--preflight-only` to any mode, including the benchmark commands above, to
validate local SQL/reference contracts and write opt-in, report query IDs, input
tables, fixture paths and planned output tables, then exit **before** loading
`.env`, authentication or session creation. The same input/output options are
required as for live execution. This does not verify answer provenance, remote
data, permissions, destination availability or provider/runtime compatibility;
no reference row values or SQL text are printed.

The manifest must supply every expected query's column names/types, rows,
ordered/unordered comparison choice, and explicit numeric tolerances; the full
format is in `--help`. Use an independent trusted reference for the same dataset
and scale, not answers generated from the run being validated. Default reference
results allow 9,999 rows, leaving one extra row to detect unexpected output;
increase `--max-result-rows`/`--max-result-bytes` explicitly when necessary.

Coffee Q06/Q10/Q15 are rewritten to **non-replacing Delta CREATE TABLE AS SELECT**
in the designated output schema. Existing outputs abort before execution;
no automatic retries, drops, overwrite fallback, or output cleanup occur.
Created table contents are read back and compared with trusted answers.

Local preparation validates SQL, inputs, references, and write opt-in. Missing
remote input tables or existing output tables fail the live pre-execution checks
(they cannot be checked by `--preflight-only`). Any execution
failure, timeout, or answer mismatch stops the run and closes the client; no
failed query is counted as a pass. Inspect uncertain outputs manually before
starting a fresh client/run.

**Validate benchmarks against your own dataset.** Generated-data and offline
checks do not certify the 22 TPC-H queries, 17 coffee queries, or three Delta
outputs. Those runs require supplied SQL, trusted answers, permissions, and
explicit writable destinations.
