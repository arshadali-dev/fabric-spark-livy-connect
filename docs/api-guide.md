# Supported APIs and workloads

[Back to the quick start](../README.md)

Begin with the independent [DataFrame and Spark SQL examples](../README.md#4-provide-your-fabric-ids).
The [current qualification](development.md#current-validation) covers both SDK
and explicit custom transport; it does not expand the API subset below.

## How it works

A preview Python connector for **SQL, batch DataFrames, opt-in finite-trigger
Structured Streaming and Spark Declarative Pipelines on Microsoft Fabric Spark**.
It uses the real OSS Spark Connect client and an
automatically managed, authenticated local bridge to execute ordinary PySpark
through existing Fabric Livy APIs. No remote adapter, hosted gateway, local Java,
or Fabric platform changes are required.

Microsoft's Fabric Livy SDK is now the default API backend. Install the separate
SDK and connector wheels from [dist](../dist); the custom REST backend remains an
explicit fallback. See [installation](installation.md#install) and [SDK migration](installation.md#fabric-livy-sdk-default).

## Supported scope

Use familiar Spark SQL and DataFrame APIs to discover data, run batch analytics,
read and write remote data, manage views and table structure, and retrieve typed
results locally. The connector also supports owned cache/checkpoint state,
selected stateless ML transforms, opt-in Python/pandas execution on compatible
remote runtimes, and the separately gated streaming and pipeline subsets below.

### Capabilities at a glance

| Capability | What you can do |
| --- | --- |
| [SQL and DataFrame analytics](#dataframe-api-equivalent) | Filter, project, join, combine, aggregate, pivot and window data; inspect schemas and execution plans |
| [SQL pass-through](#dataframe-api-equivalent) | Explicitly forward otherwise unsupported SQL to Fabric; eager, bounded, possibly mutating execution with local denied-family checks and no automatic replay |
| [Expressions and broadcast](#analytics-expressions-generators-and-broadcast) | Use supported scalar functions, sequence/map/hash/random expressions, generator aliases and broadcast joins |
| [Typed results](#dataframe-api-equivalent) | Retrieve rows, Arrow tables and pandas DataFrames, or iterate a bounded materialized result |
| [Catalog and namespaces](#catalog-discovery) | Discover logical Fabric schemas, tables, views, columns and functions; use SQL `SHOW`/`DESCRIBE`, existence checks and namespace selection/setup |
| [Remote file readers](advanced-usage.md#remote-file-readers) | Read CSV, JSON, Parquet and text with schemas, inference, options and multiple remote paths |
| [Small local DataFrames](#small-local-dataframes) | Create DataFrames from Python, pandas, NumPy or Arrow data, with configurable row/byte limits |
| [Session SQL settings](#session-scoped-sql-settings) | Get/set/unset seven supported settings, including partition overwrite mode and the materialized lake view refresh-hint setting |
| [Views and table lifecycle](#views-and-table-lifecycle) | Create/replace/drop views; rename, alter or truncate tables; manage supported columns and table properties |
| [Materialized lake views](#fabric-materialized-lake-views) | Create table-based or OneLake file-ingesting Fabric materialized lake views with constraints, refresh hints, partitions and properties; refresh, rename, drop, list and show their definitions |
| [Batch writes](#batch-writes) | Use V1/V2 writers, merge and SQL writes for supported remote tables and file formats |
| [Structured Streaming](#structured-streaming-phase-1-opt-in) | Opt into finite `availableNow`/`once` streams from Delta tables or remote files into Delta tables, file paths or `foreachBatch`, with query status, progress and await controls |
| [Spark Declarative Pipelines](#spark-declarative-pipelines-opt-in) | Opt into SQL/Python pipeline definitions, blocking runs, refresh selection and remote dry-run through the Fabric driver's engine; dedicated sessions only |
| [Fabric Kafka streaming tables](#fabric-streaming-tables-opt-in) | Separate experimental CREATE/REFRESH SQL gate with strict options and redacted diagnostics; Livy connection resolution remains service-blocked |
| [Cache and checkpoints](advanced-usage.md#owned-cache-and-checkpoint-state) | Cache/persist/unpersist in classic sessions; create owned local checkpoints in classic/HC or durable checkpoints with an explicit classic-session storage root |
| [Stateless ML](advanced-usage.md#stateless-ml-transformers) | Compose Tokenizer, RegexTokenizer, StopWordsRemover and Binarizer through standard `pyspark.ml` APIs |
| [Python and pandas execution](advanced-usage.md#opt-in-python-and-pandas-execution) | Opt into scalar Python/pandas UDFs, registration, and pandas/Arrow map, grouped and cogrouped operations on remote PySpark 4.1.x with matching Python 3.13 major/minor and bundled cloudpickle |
| [Session modes](sessions.md#optional-high-concurrency) | Use classic sessions, optional healthy [warm reuse](sessions.md#optional-livy-session-reuse), HC with an owned REPL per client, or opt-in [reattach after client termination](sessions.md#reattach-after-client-termination) with bounded keepalives |
| [Authentication](installation.md#authentication) | Choose Azure CLI, interactive browser, client secret, client certificate or an access token; select an existing published Fabric Environment |
| [Development tools](troubleshooting.md#debugging-in-vs-code) | Use debugger-safe helper mode, [adapter logging](troubleshooting.md#optional-adapter-logging), the local Log Explorer and runnable [examples](examples.md#examples) |
| [Workload validation](advanced-usage.md#reader-and-benchmark-validation) | Run generated-data checks, validate remote reader fixtures, or compare benchmark results with supplied trusted answers |

The connector targets [Fabric Runtime 2.0](https://learn.microsoft.com/en-us/fabric/data-engineering/runtime-2-0),
with Spark 4.1 and Python 3.13, through the pinned `pyspark-client==4.1.1`.
It implements a documented Spark Connect subset. Python execution is disabled
by default and requires remote PySpark 4.1.x, local/remote Python 3.13
major/minor agreement, and an exact bundled cloudpickle match (3.1.2 for this
client). Ordinary analytics does not establish Python UDF compatibility.
See [current validation](development.md#current-validation) for tested capabilities and runtime
coverage, and the sections below for each API's prerequisites.

**Structured Streaming is opt-in and limited to finite triggers** (see
[Structured Streaming](#structured-streaming-phase-1-opt-in)); open-ended
triggers, listeners and `foreach` remain unsupported. Other exclusions are JDBC
reads/writes and arbitrary data-source providers,
catalog APIs outside the documented subset, global temporary views, parameterized SQL,
general-purpose public cancellation, and concurrent actions within one session.
SDP has its own bounded driver interruption contract. Process-restart
recovery is available only through the opt-in
[reattach](sessions.md#reattach-after-client-termination) options, which never
re-execute an unfinished operation.
Supported SQL can read provider-qualified remote paths.

The returned objects are upstream Spark Connect DataFrames. An inherited method
being visible does not mean its execution plan is supported: unsupported plans,
functions, options, and unknown protocol fields fail explicitly. This is a
documented subset, not full Spark Connect parity.

## Catalog discovery

Use the standard Spark catalog APIs; Spark calls schemas "databases":

```python
databases = spark.catalog.listDatabases()  # Optional pattern="sales*"
for database in databases:
    print(database.name, database.catalog, database.locationUri)
    for table in spark.catalog.listTables(database.name):  # Optional pattern="orders*"
        print(table.name, table.namespace, table.tableType, table.isTemporary)
```

- Discovery uses remote SQL `SHOW SCHEMAS`/`SHOW TABLES`, database descriptions,
  and native table metadata through the existing Livy backend.
  It is **not a direct OneLake Catalog REST request**:
  the first call can start Spark and consume capacity. Results reflect the
  namespaces visible to that Spark session and identity, not an inventory of
  every workspace/lakehouse in the tenant.
- Fabric can expose encoded physical metastore IDs through its native database
  APIs. Listings instead return the **logical qualified namespace** supplied by
  Spark SQL; table namespaces contain its parsed components. Descriptions,
  locations, table types and temporary flags retain Spark metadata. Names are
  never decoded from opaque IDs or inferred from storage-directory basenames.
  Keeping qualification avoids collisions between equal schema names in different
  lakehouses. The example displays the leaf schema name and full namespace separately.
- Patterns use Spark SQL `SHOW ... LIKE` semantics, not JDBC `%` matching.
  On the validated Fabric runtime they match qualified schema names:
  use `pattern="*sf100"` to match a namespace ending in `sf100`; `"sf100"` alone
  did not match. Identifiers are parsed and quoted; SQL variable-substitution
  tokens and NUL pattern values are rejected.
- `listTables()` without a database uses constructor `default_schema` when set,
  otherwise the remote current database. A successful `setCurrentDatabase` or
  SQL `USE` overrides that constructor default for subsequent operations.
  Explicit database arguments take precedence. Neither listing operation
  changes the current database.
- Each call returns a complete bounded list or an explicit error, never a silently
  truncated list. Existing `max_result_rows`, `max_result_bytes`, timeouts,
  authentication, classic/HC routing, helper mode, and cleanup apply. Spark's
  catalog API materializes its metadata list remotely; these are result transport
  limits, not pagination or a remote peak-memory guarantee.
- `currentDatabase()`, `currentCatalog()`, `tableExists(name, dbName=None)`, and
  `setCurrentDatabase(name)` are also supported. Table existence is decided by
  Spark, including qualified names and existing views, not guessed from listings.
  Current-namespace inspection honors the effective database selection and
  resolves physical IDs through SQL database metadata. Its logical qualified
  value uses the same canonical spelling as `getDatabase(...).name` and
  `listDatabases()` entries: components are quoted only when needed, with
  embedded dots/backticks preserved. The returned name can be reused as an
  identifier without losing namespace qualification.
- Additional read-only metadata APIs return the standard PySpark records:

  | API | Result |
  | --- | --- |
  | `listCatalogs(pattern=None)` | Catalog names and descriptions |
  | `getDatabase(dbName)`, `databaseExists(dbName)` | One logical database record, or an existence Boolean |
  | `getTable(tableName)` | Table/view metadata with logical namespace components |
  | `listColumns(tableName, dbName=None)` | Column names, descriptions, types, nullable/partition/bucket/cluster flags |
  | `listFunctions(dbName=None, pattern=None)` | Built-in, temporary, and persistent function metadata visible to Spark |
  | `getFunction(functionName)`, `functionExists(functionName, dbName=None)` | One function record, or an existence Boolean |

  Database lookups resolve SQL database descriptions, not storage paths.
  Table and persistent-function lookups resolve physical namespaces through the
  same descriptions; temporary/built-in namespaces retain Spark's metadata.
  Database existence returns `False` only for recognized schema-not-found errors;
  permission errors and other failures propagate. Function inspection does not
  execute or register UDFs. Legacy `dbName` arguments remain accepted where exposed
  by the pinned client, with its normal deprecation warnings.
- SQL `USE [DATABASE|SCHEMA] name` and
  `CREATE SCHEMA|DATABASE [IF NOT EXISTS] name` execute eagerly. Schema creation
  requires permission and support from the selected Fabric catalog. Namespace
  `LOCATION`, comments/properties, catalog switching, and other DDL are not
  enabled by this subset.
- Namespace selection takes effect only after confirmed success and is honored
  by subsequent DataFrame, SQL, and catalog operations. An unconfirmed selection
  makes the client unusable, just like other ambiguous remote operations; close
  it rather than retrying. Warm reuse still preserves remote state and does not
  promise a session reset.
- Session-local temporary-view creation/replacement and drop are supported as
  described under [Views and table lifecycle](#views-and-table-lifecycle). Global temporary views,
  catalog switching and other catalog methods outside this subset remain unsupported.

```python
print(spark.catalog.currentCatalog(), spark.catalog.currentDatabase())
print(spark.catalog.tableExists("lakehouse.schema.orders"))
spark.catalog.setCurrentDatabase("lakehouse.schema")
# Optional setup; requires schema-creation permissions:
spark.sql("CREATE SCHEMA IF NOT EXISTS lakehouse.validation")
spark.sql("USE lakehouse.validation")
```

After `az login` and target configuration, run the read-only discovery example:

```powershell
.\.venv\Scripts\python.exe examples\catalog_discovery.py
```

The example checks metadata and prints an aligned table of names, types,
temporary flags, catalogs, and namespaces beneath each schema heading. Empty
listings are valid; failures propagate and the context manager performs cleanup.
It disables warm reuse. Available metadata depends on the selected Fabric
catalog, runtime, and the caller's permissions.

To use discovered schema/table names in a query, run
[catalog_queries.py](../examples/catalog_queries.py):

```powershell
.\.venv\Scripts\python.exe examples\catalog_queries.py
```

It selects the first non-temporary table/view in the discovered schemas, quotes
each logical namespace component and table name, then runs both
`SELECT * FROM <qualified-name> LIMIT 5` and `spark.table(name).limit(5)`.
The example prints actual table data (up to five rows per preview, with displayed
values truncated to 40 characters). It performs no writes or namespace changes,
skips empty schemas/temporary views, and closes its owned session. Catalog order
and row order are not guaranteed; the previews need not contain identical rows.
To narrow discovery in code, pass a pattern such as `"*sf100"` to
`query_discovered_table(spark, pattern="*sf100")`.

## SQL catalog discovery

Clients can also use `spark.sql(...)` directly:

```python
spark.sql("SHOW SCHEMAS").show(truncate=False)
spark.sql("SHOW DATABASES LIKE '*sf100'").show(truncate=False)
spark.sql("SHOW NAMESPACES LIKE '*sf100'").show(truncate=False)
spark.sql("SHOW TABLES").show(truncate=False)
spark.sql("SHOW TABLES IN `workspace`.`lakehouse`.`sf100` LIKE '*'").show(truncate=False)
rows = spark.sql("SHOW SCHEMAS").collect()
# For an existing table, preserve Spark's column/type/comment metadata:
spark.sql("DESCRIBE TABLE `workspace`.`lakehouse`.`sf100`.`orders`").show(truncate=False)
```

Supported read-only metadata commands include:

| SQL command | Optional details |
| --- | --- |
| `SHOW CATALOGS`, `SHOW SCHEMAS`, `SHOW DATABASES`, `SHOW NAMESPACES` | `LIKE 'pattern'`; schema/database/namespace listings do not accept `IN`/`FROM` in this subset |
| `DESCRIBE [TABLE] table`, `DESC [TABLE] table` | Basic table description, including qualified/quoted names; no modifiers or column/partition descriptions |
| `DESCRIBE HISTORY table`, `DESC HISTORY table` | Delta history, optionally `LIMIT n` with a nonnegative 32-bit integer |
| `SHOW TABLES`, `SHOW VIEWS` | `IN`/`FROM namespace`, `LIKE 'pattern'` |
| `SHOW COLUMNS IN table` | `FROM` synonym and separate `IN`/`FROM namespace |
| `SHOW CREATE TABLE table` | `AS SERDE`, when supported by the table/provider |
| `SHOW TBLPROPERTIES table` | A single property key in parentheses |
| `SHOW PARTITIONS table` | A partial or full `PARTITION (key=value, ...)` specification |
| `SHOW [ALL\|SYSTEM\|USER] FUNCTIONS` | Optional `IN`/`FROM namespace`, optional `[LIKE] 'pattern'` or multipart function name |
| `SHOW TABLE EXTENDED` | Optional namespace, required `LIKE 'pattern'`, optional partition specification |

One optional trailing semicolon is accepted. Quote each namespace component
separately when needed. SQL text and
Spark's result column names/types are preserved; schema listings normally have
`namespace`, and table listings have `namespace`, `tableName`, `isTemporary`.
These are raw Spark SQL metadata results, not the enriched `spark.catalog` records.
Basic DESCRIBE results retain Spark's native `col_name`, `data_type`, `comment`
rows, including null comments, blank rows and partition-information sections.
`EXTENDED`/`FORMATTED`, `AS JSON`, and descriptions of functions, databases,
queries, individual columns or partitions remain unsupported.
Without IN/FROM, table listing honors the effective default/current namespace.
The commands do not select a new namespace or write data. Partition specifications
accept named keys and scalar literals, not expressions, dynamic partitions or
intervals. Property lookup accepts a quoted or dotted property key. Table/view
and catalog/schema patterns require `LIKE`; function patterns also allow Spark's
form without `LIKE`.

Like SELECT, these reads execute on an action or analysis request. `.show()` is
a bounded preview; `.collect()`, `.toArrow()`, and `.toPandas()` return complete
results within configured row/byte limits or raise an error. Existing DataFrame
projections/filters/limits can be applied to the result. Patterns use Spark's
matching semantics, including qualified schema names. With the strict default,
other SHOW commands and unsupported/malformed metadata are rejected locally with
a metadata-specific error, not an error listing SQL write statements. The opt-in
[SQL pass-through](#dataframe-api-equivalent) can forward otherwise unsupported
commands; parameterized SQL, multiple statements, NUL and `${...}` substitution
remain rejected in either mode.

Run the metadata-only [SQL catalog example](../examples/catalog_sql.py):

```powershell
.\.venv\Scripts\python.exe examples\catalog_sql.py
```

Set its `namespace` argument to your logical SQL namespace to also demonstrate
IN/FROM. The example displays at most 100 metadata rows per command, collects the
complete bounded schema listing, and closes its owned session.

For a paired SQL/PySpark demonstration, run
[catalog_metadata.py](../examples/catalog_metadata.py):

```powershell
.\.venv\Scripts\python.exe examples\catalog_metadata.py
```

It lists catalogs, schemas and `abs` function metadata, then inspects the first
managed/external table discovered. It displays column flags and runs SHOW VIEWS,
COLUMNS, CREATE TABLE, TBLPROPERTIES and TABLE EXTENDED. SHOW PARTITIONS runs only
when column metadata reports partition columns. Set `pattern="*sf100"` in the
example to narrow schema discovery. There are no business-row queries or writes,
no namespace selection, and no CLI arguments; the owned session is closed.
Empty listings are valid. Provider/runtime restrictions (including partition
metadata and SerDe support), permissions and result-limit failures remain explicit
errors, not skipped successes. See [current validation](development.md#current-validation) for
scoped live evidence; it does not certify every metadata form on every provider.

## DataFrame API equivalent

Use `pyspark.sql.connect.functions` and `pyspark.sql.connect.window.Window`.
Plans compile into ordinary remote PySpark, not a replacement Python DataFrame
API or a remote Spark Connect server.

| Area | Supported subset |
| --- | --- |
| Inputs/basic transforms | Named tables, validated SQL query input, `range`, `select`/`selectExpr`, column add/rename/drop, casts, filters, limits, global and partition-local sorting |
| Partitioning/sampling | `repartition` (count and/or columns), `coalesce`, `repartitionByRange`, `repartitionById`, `sample` with or without replacement |
| Reshaping/statistics | `unpivot`/`melt`, `describe`, `summary` (count, mean, stddev, min, max, count_distinct, approx_count_distinct and percentiles such as `75%`) |
| Joins | Inner, left/right/full outer, semi, anti, cross; key names/lists or supported Column conditions; explicit broadcast hints |
| Sets/nulls | Union/union-by-name including missing columns; intersection/difference with all/distinct semantics; deduplication; null fill/drop/replace |
| Aggregation | Global/grouped aggregation, `rollup`, `cube`, pivot with explicit values |
| Windows | Partition/order, validated integer row/range frames, ranking, lag/lead, supported aggregate functions |
| Expressions | Validated arithmetic/comparison/boolean/null expressions, `when`/`otherwise`, casts, field/index access, allowlisted numeric/string/date/collection functions |
| Analysis | `schema`, `columns`, `dtypes`, `printSchema`, `explain`, `isLocal`, `isStreaming`, `inputFiles`, remote version, and DDL schema parsing |
| Results | `show`, `collect`, `count`, `head`, `first`, `take`, `toArrow`, `toPandas`, `toLocalIterator`, within the limits below |

Not all options are supported: lateral/as-of joins, implicit pivot discovery,
grouping sets, `tail`, `randomSplit`, `sampleBy`, overlapping renames, and
non-default cast modes remain rejected. Functions use a name/arity allowlist.
Use distinct aliases in joins; after shape-changing operations, bind columns to
the new output, not an earlier frame. Unsupported/stale bindings fail explicitly;
schema-dependent ambiguities may be rejected by Spark's analyzer.

SQL accepts one validated, non-parameterized SELECT, supported metadata SHOW,
or a supported write/setup/lifecycle command.
SELECT/SHOW execution is lazy; schema/analysis and creation-time configuration requests
can contact Fabric before a display action. Unsupported syntax is rejected rather
than rewritten. This validator is **not an authorization sandbox**.

**SQL pass-through (opt-in; default `sql_passthrough=False`).**
With `FabricSparkSession(..., sql_passthrough=True)`,
a statement that every local validator rejects is not refused: `spark.sql(...)`
runs it verbatim in Fabric, eagerly and exactly once, as a possibly mutating
command, and returns its materialized result within the normal result limits.
This lets newer Fabric Spark SQL extensions and keywords, including materialized
lake view syntax beyond the [documented subset](#fabric-materialized-lake-views),
work without a connector release. Consequences:

- Fabric, not the connector, parses and analyzes these statements. Errors arrive
  as sanitized remote failures, which block further use of that client, instead
  of local `UNIMPLEMENTED` rejections; unconfirmed outcomes are never retried.
- Pass-through SHOW/SELECT-like statements execute at `spark.sql()` time, not lazily.
- Parameterized SQL, NUL, `${...}` variable substitution, statements over 256,000 UTF-8 bytes
  and malformed `USE`/`CREATE SCHEMA` statements are still rejected locally.
- These are **always** rejected locally, even with the opt-in:
  `SET`/`RESET` (they would bypass the `spark.conf` allowlist below),
  `CACHE`/`UNCACHE`/`CLEAR CACHE`, `ADD JAR|FILE|ARCHIVE`, class-based
  `CREATE FUNCTION` (only SQL-bodied `name(params) ... RETURN ...` functions pass,
  so `USING` resources never do), `EXECUTE IMMEDIATE`, `BEGIN ... END` compound statements,
  SQL `STREAM` relations (in pass-through, an unquoted `stream` anywhere must end
  the statement or be followed by `)`, `,`, `;` or `.`; backtick-quote other uses;
  see [Structured Streaming](#structured-streaming-phase-1-opt-in)),
  and any `;` other than trailing ones or any SQL comment (`--`, `/*`), even inside
  a literal. Comments are refused because Spark's lexer and the local tokenizer
  end them differently, which could otherwise hide a denied statement.

Without the opt-in (the default), unsupported syntax is rejected locally.
Enabling pass-through does not enable streaming, Python execution or arbitrary
session settings. Select each opt-in independently through the
[constructor configuration](installation.md#configuration).

`show()` uses Spark's remote formatter and returns a framed display string.
Typed actions instead return bounded Arrow batches with the original Spark schema,
preserving supported nested, decimal, binary, temporal, nullability, and metadata
details. Each bounded typed Arrow response is normalized to one record batch
for client 4.1.1's row-count contract, preserving schema, rows, and byte bounds.
This is not incremental retrieval or a relaxation of result limits.
They do not parse printed tables. Schema/explain requests use analysis,
not table collection. Selected creation/timezone/display/Arrow/pandas settings
can be read. The small session-scoped SQL configuration allowlist below also
supports mutation; arbitrary runtime or cluster settings remain blocked.

Client 4.1.1 result configuration includes a read-only `binaryAsBytes` request,
forwarded to the remote runtime so native binary-result behavior is preserved.
Three local-relation chunking settings are also admitted as read-only
compatibility requests; they do not expand the supported data-transfer paths.
The local bridge advertises immutable plan-compression settings: threshold
`-1` and algorithm `NONE`. Plans remain uncompressed and subject to the existing
validation and size bounds. These compatibility reads are separate from the
seven mutable session SQL settings.

## Analytics, session settings and views

### Analytics expressions, generators and broadcast

Supported expressions include `rand` (optional seed), `sequence`
(optional step), `create_map`/SQL `map` (key/value pairs), `element_at`, and `sha2`.
Their supported SQL-expression forms include date sequences with literal
interval steps. Function arity, expression-depth and plan-size limits apply.
Plans nested deeper than the local decoder allows (about 48 chained
transformations) fail before submission with an UNIMPLEMENTED message; see
[troubleshooting](troubleshooting.md#session-cleanup-and-troubleshooting).
This built-in expression profile does not enable Python by
itself; serialized UDFs require the separate explicit session opt-in below.

The allowlist also covers side-effect-free built-ins: hashing (`md5`, `sha`, `sha1`,
`crc32`); strings (`left`, `right`, `repeat`, `replace`, `levenshtein`, `btrim`,
`overlay`, `position`, `mask`, `printf`, `regexp_count`/`_extract_all`/`_substr`/`_instr`,
`to_char`/`to_number`, URL and UTF-8 helpers); `try_add`/`try_subtract`/`try_multiply`/
`try_divide`/`try_mod`; math (`conv`, shifts, `factorial`, `width_bucket`, bit helpers);
dates (`make_date`, `make_dt_interval`, `date_part`/`extract`, `date_diff`, `dateadd`,
`convert_timezone`, `window`, `session_window`, `to_timestamp_ntz`/`_ltz`, `try_to_*`);
arrays/maps/structs (`slice`, `flatten`, `array_append`/`_prepend`/`_insert`/`_compact`,
`arrays_zip`, `map_keys`/`_values`/`_entries`/`_concat`, `named_struct`, `inline`);
JSON/CSV (`get_json_object`, `json_tuple`, `from_json`, `to_json`, `schema_of_json`,
`from_csv`, `to_csv`); and aggregates (`count_if`, `max_by`, `min_by`, `median`, `mode`,
`percentile`, `approx_percentile`, `listagg`/`string_agg`, `regr_*`, `bit_and`/`_or`/`_xor`).
Reflection (`reflect`, `java_method`), file and identity functions (`input_file_name`,
`current_user`), error raisers, XML/XPath and functions whose results the bridge cannot
return (VARIANT, TIME, year-month intervals, sketches) remain rejected. `uuid` and
`product` are rejected because Spark SQL does not accept the client's call form.

Direct `explode`/`explode_outer` support two output aliases for map results;
`posexplode`/`posexplode_outer` support two or three for array/map results.
Spark checks that aliases match the actual input type. Multi-output aliases
remain restricted to supported direct generators, not arbitrary expressions
or `withColumn`/`withColumns`.

`F.broadcast(df)` and parameterless `df.hint("broadcast")` are supported
(hint spelling is case-insensitive). Other hints and hint parameters remain
unsupported; the broadcast hint does not bypass runtime memory constraints.

### Session-scoped SQL settings

The standard `spark.conf.get`, `set`, `unset` and `isModifiable` APIs support:

| Key | Accepted values for set |
| --- | --- |
| `spark.sql.shuffle.partitions` | Positive 32-bit integer |
| `spark.sql.adaptive.enabled` | Boolean |
| `spark.sql.autoBroadcastJoinThreshold` | Integer bytes, from `-1` (disabled) through the signed 64-bit maximum |
| `spark.sql.session.timeZone` | Non-empty timezone string; Spark validates the zone |
| `spark.sql.ansi.enabled` | Boolean |
| `spark.sql.sources.partitionOverwriteMode` | `static` or `dynamic`, case-insensitive; dynamic `INSERT OVERWRITE` retains untouched partitions |
| `spark.materialized.lake.views.dv.auto.create.enabled` | Boolean; Fabric requires `true` before creating a [materialized lake view](#fabric-materialized-lake-views) with `REFRESH_HINT` |

```python
spark.conf.set("spark.sql.shuffle.partitions", 4)
print(spark.conf.get("spark.sql.shuffle.partitions"))
print(spark.conf.isModifiable("spark.sql.shuffle.partitions"))
spark.conf.unset("spark.sql.shuffle.partitions")
```

These settings belong to the owned Spark session/REPL, not the cluster or process.
They persist until changed/unset or the session ends; warm reuse may retain them.
They are not automatically restored after every action. Unknown keys, duplicate
batch keys, silent updates and invalid locally-checkable values are rejected.
Remote modifiability is checked before applying a batch, but updates are not
transactional. Fabric reads the materialized lake view setting without registering
it, so `isModifiable` reports `False` for it and that check is skipped for this key only.
A failed or unconfirmed update blocks further use of that client,
just like other mutations; close it instead of replaying or attempting a reset.
Changing arbitrary Hadoop, credential, extension or result-transport settings,
and general SQL `SET` commands, are not enabled; the opt-in
[SQL pass-through](#dataframe-api-equivalent) also keeps `SET`/`RESET` rejected.

### Views and table lifecycle

```python
spark.range(3).createTempView("sample_view")
spark.sql("SELECT * FROM sample_view").show()
spark.range(2).createOrReplaceTempView("sample_view")
assert spark.catalog.dropTempView("sample_view")
```

Temporary views are local to the owned session/REPL. `createTempView` does not
replace an existing view; `createOrReplaceTempView` explicitly opts into replacement.
`dropTempView` returns whether the view existed. Global temporary-view APIs are
not supported. Warm reuse can retain session views, so use unique names or
explicit cleanup.

The persistent SQL lifecycle subset includes:

- `CREATE [OR REPLACE] VIEW ... AS SELECT ...` and `CREATE [OR REPLACE] TEMPORARY VIEW`.
  Optional column aliases are supported; `IF NOT EXISTS` is limited to persistent
  views without `OR REPLACE`.
- `DROP VIEW|TABLE [IF EXISTS] name`.
- `ALTER TABLE name RENAME TO new_name`.
- `ALTER TABLE name RENAME COLUMN old_name TO new_name` for top-level columns.
- `ALTER TABLE name DROP COLUMN|COLUMNS col1[, col2 ...]`, with optional parentheses.
  Lists are limited to 100 distinct top-level names; quoted names are supported.
- `ALTER TABLE name ADD COLUMNS (...)`, with unpositioned primitive, decimal,
  array, map or struct fields and optional column comments.
- `ALTER TABLE name SET TBLPROPERTIES (...)` and
  `UNSET TBLPROPERTIES [IF EXISTS] (...)`. Properties that override providers,
  locations, paths, ownership, connections, SQL configuration or options are rejected.
- `TRUNCATE TABLE name`.
- `RESTORE TABLE name TO VERSION AS OF n`, with a nonnegative signed-64-bit
  version. Delta history is available through lazy `DESCRIBE HISTORY name [LIMIT n]`
  metadata reads. Timestamp-based RESTORE and other RESTORE options are not enabled.

These operations execute eagerly, once per retained operation, and return
materialized results rather than side-effecting SQL plans. They honor the effective
namespace, existing authentication, bounds and classic/HC/helper lifecycle.
They require runtime/provider support and permissions. Global
views, partition-specific lifecycle operations, PURGE/CASCADE, external locations
and automatic repair/retry are not enabled. Use `TEMPORARY`, not the `TEMP` shorthand.
Spark column rename/drop requires a capable v2 provider.
For Delta, metadata-only rename/drop requires column mapping and compatible
protocol/runtime support; the adapter does **not** upgrade existing tables or
enable mapping automatically. Dropping column metadata does not erase its
underlying file data. See [Delta's column mapping requirements](https://docs.delta.io/delta-column-mapping/).
CREATE/REPLACE TABLE and data writes are described under [Batch writes](#batch-writes).
Python execution has a separate [opt-in contract](advanced-usage.md#opt-in-python-and-pandas-execution).

### Fabric materialized lake views

`spark.sql(...)` accepts the documented Spark SQL for Fabric
[materialized lake views](https://learn.microsoft.com/fabric/data-engineering/materialized-lake-views/create-materialized-lake-view)
(MLVs, also referred to here as FMLV):

- `CREATE [OR REPLACE] MATERIALIZED LAKE VIEW [IF NOT EXISTS] name ... AS query`.
  Optional parenthesized blocks hold data-quality constraints,
  `CONSTRAINT c CHECK (condition) [ON MISMATCH DROP|FAIL]`, and one
  `REFRESH_HINT h UNIQUE (column, ...)`. `PARTITIONED BY (...)`, `COMMENT '...'`
  and `TBLPROPERTIES (...)` follow, each at most once. The query can be a SELECT,
  set operation or CTE.
- File ingestion: `USING OneLake_Files OPTIONS ('format' = 'csv'|'parquet',
  'path' = 'abfss://...', ...)` with an optional FROM-less `AS SELECT`. Fabric
  requires an absolute OneLake URI and rejects relative `Files/...` paths. From a
  Spark session, `APPEND_ONLY` and `MIRROR` file-ingesting views refresh only with
  `FULL` (Fabric's scheduled refresh supplies their file changes); `FULL`-mode views
  refresh the folder as a snapshot either way. Options are
  limited to the documented CSV/Parquet keys; `mode` is rejected because Fabric
  manages malformed rows.
- `REFRESH MATERIALIZED LAKE VIEW name [FULL]`.
- `ALTER MATERIALIZED LAKE VIEW name RENAME TO new_name`.
- `DROP MATERIALIZED LAKE VIEW [IF EXISTS] name`.
- `SHOW MATERIALIZED LAKE VIEWS [IN|FROM schema]` and
  `SHOW CREATE MATERIALIZED LAKE VIEW name`, which are lazy metadata reads like
  the other SHOW forms.

```python
spark.sql("""
    CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.order_totals
    (CONSTRAINT positive_amount CHECK (amount > 0) ON MISMATCH DROP)
    PARTITIONED BY (region)
    AS SELECT region, order_id, amount FROM bronze.orders
""")
refresh = spark.sql("REFRESH MATERIALIZED LAKE VIEW silver.order_totals")
metrics = {row.metric_name: row.metric_value for row in refresh.collect()}
print(metrics["RefreshPolicy"])  # IncrementalRefresh, FullRefresh or NoRefresh
spark.sql("SHOW MATERIALIZED LAKE VIEWS IN silver").show()
```

Mutations execute eagerly and once, like the lifecycle commands above; an
unconfirmed outcome is not retried. `CREATE` and `REFRESH` return Fabric's result
as `metric_name`/`metric_value` rows, including `RefreshPolicy`,
`TotalRowsProcessed` and, for views with constraints, `TotalRowsDropped` and
`TotalViolations`. Names can have up to four parts
(`workspace.lakehouse.schema.name`; quote names such as `` `My Workspace` `` with
backticks), so a view can read tables and views in other schemas and lakehouses of
the workspace. The SQL text is sent unchanged: Fabric performs
semantic checks, permissions, lineage and refresh, and MLVs require a
schema-enabled lakehouse. A schema-enabled lakehouse names a schema-less
lakehouse's tables `workspace.lakehouse.dbo.table`. Before creating a view with
`REFRESH_HINT`, set
`spark.conf.set("spark.materialized.lake.views.dv.auto.create.enabled", "true")`.
For incremental refresh, enable change data feed on source tables with
`ALTER TABLE ... SET TBLPROPERTIES (delta.enableChangeDataFeed = true)`. Fabric
chooses the refresh policy; query shapes it cannot maintain incrementally, such as
window functions or `AVG`, fall back to a full refresh. `CREATE OR REPLACE` can
change a view's query but not its output columns: drop and recreate the view instead.

When Fabric rejects an MLV statement, the error keeps Fabric's condition, such as
`[MLV_CONSTRAINT_VIOLATION]`, `[MLV_SOURCE_ENTITY_NOT_FOUND]`,
`[MLV_SCHEMA_MISMATCH]` or `[MLV_INGEST_SCHEMA_DRIFT]`, plus a short hint for known
conditions. No SQL, names, paths or option values are copied from Fabric's message.
Like other failed writes, the failure ends the client; check the view before
retrying. See [troubleshooting](troubleshooting.md).

MLV statements outside this grammar, such as newer clauses, refresh modes or
undocumented OneLake_Files options and formats, are rejected locally with an
MLV-specific error. With the opt-in [SQL pass-through](#dataframe-api-equivalent)
(`sql_passthrough=True`), they run in Fabric, which accepts or rejects them; for
example, Fabric reports `[MLV_INGEST_JSON_NOT_ENABLED]` for JSON file ingestion
where it is not enabled.

FMLV SQL does not require `allow_streaming=True`: native Fabric refresh is
separate from `readStream`/`writeStream`. For generated-data validation, use the
[FMLV lifecycle example](examples.md#validate-materialized-lake-views-with-generated-data).

PySpark `@fmlv` decorator definitions are not available: Fabric re-executes their
defining notebook during lineage refresh. Refresh schedules, execution definitions
and on-demand lineage runs use the Fabric REST API, not Spark.

### Analytics and lifecycle example

```powershell
.\.venv\Scripts\python.exe examples\milestone2_3_analytics.py
```

The default run checks sequence/map/hash answers and a seeded random range,
generator aliases and a broadcast join, temporarily changes shuffle partitions,
and verifies creation,
querying, replacement and deletion of one uniquely named session view.
It restores the previous shuffle setting after success; on failure, execution
stops and the context closes the owned session rather than retrying restoration.
Warm reuse is disabled.

Persistent writes are off by default. To exercise them, explicitly call
`run_persistent_lifecycle(spark, "lakehouse.validation", allow_writes=True)` in a
dedicated existing namespace. The example prints unique object names, refuses
existing destinations, verifies data/schema changes and cleans up after success.
To additionally validate column rename/drop, explicitly pass `column_mapping=True`.
Only the new UUID-named Delta table is created with name mapping and minimum
reader/writer protocol versions 2/5; existing tables are never upgraded.
This requires a compatible Fabric runtime and destination permissions.
On a failure it stops without retrying mutations or dropping objects with an
uncertain outcome; use the printed names for manual inspection/cleanup.
For workload-specific result comparisons, see
[Reader and benchmark validation](advanced-usage.md#reader-and-benchmark-validation).

## Small local DataFrames

`createDataFrame` keeps OSS inference/conversion for Python iterables, pandas,
NumPy, and PyArrow inputs. Explicit schemas, DDL schema strings, and empty inputs
with an explicit schema work within the Arrow-compatible type subset:

```python
# Inside your session context.
rows = spark.createDataFrame(
    [(1, "Books"), (2, "Electronics")],
    "id BIGINT, category STRING",
)
rows.show()
```

Defaults are **10,000 rows / 1 MiB serialized Arrow IPC**. Configure
`max_local_rows` and `max_local_bytes` to change them. Excess input raises
`UnsupportedOperationError`; it is never silently truncated or staged. Incoming
relations and aggregate payloads in composed plans are also checked. Top-level
duplicate names are preserved; nested duplicate struct fields, UDTs, executable
serializers, and cached-artifact uploads are rejected.

Data is embedded in the workload and reconstructed in Fabric without permanent
staging. Repeated actions may resend it. Configuration/DDL requests and local
conversion may happen before byte validation: these are transport limits, not a
network-free constructor or peak-memory guarantee. For large inputs, ingest into
OneLake and read remotely. Enabled plan/code logs include local-data payloads.

## Batch writes

Writes execute remotely without collecting their input to the client. Use
dedicated destinations while validating permissions and semantics.

| API | Supported translation |
| --- | --- |
| `df.write` modes | `append`, `overwrite`, `error` (error-if-exists, default), `ignore` |
| V1 destinations | `save`, `saveAsTable`, `insertInto`; Delta, Parquet, ORC, CSV, JSON, text, XML |
| Writer configuration | Supported options, partitioning, bucketing/sorting, clustering |
| `df.writeTo` | `create`, `replace`, `createOrReplace`, `append`, `overwrite(condition)`, `overwritePartitions`; supported provider/properties/layout settings |
| `df.mergeInto` | Matched update/delete, unmatched insert, unmatched-by-source update/delete, schema-evolution requests |
| SQL | Non-parameterized INSERT/INSERT OVERWRITE, CREATE/REPLACE TABLE including CTAS, UPDATE, DELETE, MERGE |

```python
# Inside your session context; this modifies the destination.
rows.write.format("delta").mode("append").saveAsTable("dbo.customer_categories")
```

- `insertInto` matches columns by position. Append is not an upsert. Use
  `mode("error")` for error-if-exists behavior.
- Paths refer to remote storage. Provider/runtime/catalog restrictions apply to
  formats, layout, V2 operations, merge, and schema evolution; no fallback changes
  the requested semantics. XML needs `.option("rowTag", "ROW")` on the tested
  runtime; use the same value when reading.
- SQL writes execute eagerly at `spark.sql(...)` and return materialized results,
  so later `collect`/`show` calls do not repeat the command. Table names can have
  up to four parts (`` `My Workspace`.lakehouse.schema.table ``), so a write can
  target another lakehouse in the workspace.
- Explicit `USING delta` table definitions support generated columns with
  validated deterministic scalar expressions, including derived partition keys:

  ```python
  spark.sql("""
      CREATE TABLE dbo.events (
          id INT, dt DATE, m INT GENERATED ALWAYS AS (MONTH(dt))
      ) USING delta PARTITIONED BY (m)
  """)
  ```

  The original SQL is executed natively; Delta validates column references,
  types and generated-value constraints. The subset includes unqualified
  columns, literals, arithmetic, scalar casts, `to_date/year/month/day`,
  `upper/lower/length/substring/concat/coalesce`, and `abs/round`.
  Typed CREATE/REPLACE definitions can include `NOT NULL` and `COMMENT`;
  generated columns in CTAS, arbitrary functions and identity columns are not enabled.
- Duplicate requests with the same retained operation ID replay responses, not
  writes. **An unknown outcome is never blindly retried.** Timeouts, disconnects,
  and closing do not guarantee rollback; reconcile the destination before retrying.
  There is no exactly-once guarantee across process restarts.

## Structured Streaming (phase 1, opt-in)

Streaming is disabled by default (`allow_streaming=False`). Opt in on a dedicated
session; `allow_streaming=True` cannot be combined with `high_concurrency=True`.
Phase 1 runs **finite** queries only: every query needs
`trigger(availableNow=True)` (or the deprecated `trigger(once=True)`) and an
explicit `checkpointLocation`.

```python
from fabric.spark.livy.connect import FabricSparkSession

with FabricSparkSession(
    workspace_id="<workspace-id>",
    lakehouse_id="<lakehouse-id>",
    authentication="azure-cli",
    allow_streaming=True,
) as spark:
    query = (
        spark.readStream.table("dbo.orders")
        .writeStream.option("checkpointLocation", "Files/checkpoints/orders_copy")
        .queryName("orders_copy")
        .trigger(availableNow=True)
        .toTable("dbo.orders_copy")
    )
    if not query.awaitTermination(600):
        raise TimeoutError("The streaming query did not terminate within 600 seconds.")
    progress = query.lastProgress
    print(progress.numInputRows if progress is not None else 0)
```

Each query starts in the background on the remote Spark driver of the owning
Livy session. Running the same query again with the same checkpoint processes
only new data: Spark keeps the query `id` and assigns a new `runId`.

For runnable generated-data table/restart and file-source/path-sink scenarios,
see the [streaming examples and safety instructions](examples.md#run-the-finite-trigger-streaming-examples).

### Streaming sources

| Source | API | Requirements and options |
| --- | --- | --- |
| Delta table | `spark.readStream.table(name)` | The table must exist and be Delta (checked remotely before the query starts). Options: `maxFilesPerTrigger`, `maxBytesPerTrigger`, `ignoreDeletes`, `ignoreChanges`, `skipChangeCommits`, `startingVersion`, `startingTimestamp`, `withEventTimeOrder` |
| Delta path | `spark.readStream.format("delta").load(path)` | Same Delta options; no user schema |
| Files | `spark.readStream.format(f).schema(s).load(path)` for `parquet`, `csv`, `json` or `text` | Exactly one remote path; an explicit schema for Parquet, CSV and JSON. Options: `maxFilesPerTrigger`, `latestFirst`, `fileNameOnly`, `maxFileAge`, plus CSV `header`, `sep`, `delimiter`, `quote`, `escape`, `nullValue`, `dateFormat`, `timestampFormat`, `encoding`, `multiLine`, `comment`; JSON `multiLine`, `primitivesAsString`, `dateFormat`, `timestampFormat`, `encoding`; Parquet `mergeSchema`; text `wholetext`, `lineSep` |

Option keys are ASCII and case-insensitive; anything outside these allowlists,
case-folded duplicates, a `path` option, `cleanSource`, `sourceArchiveDir` and the
Delta change-feed options `readChangeFeed`/`readChangeData` are rejected locally.
Client-local paths are never uploaded.

Streaming DataFrames reuse the batch transformation subset (projections,
filters, supported joins and aggregations) plus
`withWatermark(column, "<1-999999> seconds|minutes|hours|days")`. The event-time
`window()`/`session_window()` grouping functions are in the function allowlist;
windowed streaming aggregations have offline coverage only, not live validation.
A streaming DataFrame can only start a query or answer
`schema`/`columns`/`printSchema`/`isStreaming`/`explain`; batch actions, writes,
views, cache and checkpoints reject it before any remote call. Streaming plans
cannot include `spark.sql(...)` relations; build static join or union inputs
with `spark.table(...)` or the DataFrame API. Spark SQL's `STREAM(table)` /
`STREAM table` relation is rejected in every SQL read and write, including
materialized lake view queries, with or without `allow_streaming`, and
`sql_passthrough=True` never forwards it. An unquoted table
named `stream` is accepted only at the end
of a relation (for example `FROM stream` or `FROM a, stream`); quote it as
`` `stream` `` elsewhere. Likewise, call a user function named `stream` qualified
(`db.stream(...)`) or quoted (`` `stream`(...) ``).

### Sinks, output modes and checkpoints

| Sink | API | Output modes | Sink options |
| --- | --- | --- | --- |
| Delta table | `toTable(name)` (format omitted or `delta`; an existing target must be Delta) | `append`, `complete` | `checkpointLocation`, `mergeSchema`, `userMetadata` |
| Delta path | `format("delta").start(path)` | `append`, `complete` | `checkpointLocation`, `mergeSchema`, `userMetadata` |
| Parquet or JSON path | `format("parquet"/"json").start(path)` | `append` | `checkpointLocation`, `compression` |
| CSV path | `format("csv").start(path)` | `append` | `checkpointLocation`, `compression`, `header`, `sep` |
| `foreachBatch` | `foreachBatch(function).start()` | `append`, `complete`, `update` | `checkpointLocation` |

- Use exactly one target. A sink path can be the `start(path)` argument or a
  single `path` option, not both. `partitionBy` applies to table and path sinks;
  `clusterBy` only to Delta sinks; they cannot be combined. Name a query only
  with `queryName(...)` (an identifier of at most 128 characters).
- `checkpointLocation` is required for every sink. It must be a remote path and
  must not equal or contain the sink path or a streaming source path, or be
  contained by them. This check is lexical; it cannot detect two spellings of
  the same location (for example a `Files/...` path and its `abfss://` URI).
- **The checkpoint belongs to one query.** Reuse it only to resume that same
  query. The connector never deletes checkpoints; remove them yourself when a
  query is retired.

### Query control

| API | Behavior |
| --- | --- |
| `id`, `runId`, `name`, `isActive`, `status` | Spark's values for the owned run; `status` messages are Spark's own text and can include resolved storage paths |
| `lastProgress`, `recentProgress` | Spark's exact progress JSON parsed by the pinned client. `recentProgress` is oldest to newest and drops whole oldest entries to fit `max_result_bytes` |
| `explain(extended=False)` | Spark's query plan text |
| `exception()` | `None` while healthy; otherwise a `StreamingQueryException` carrying only the Spark condition, never the remote message or stack trace |
| `awaitTermination(timeout=None)` | Waits in remote slices of at most 20 seconds under one end-to-end budget; returns `False` on timeout. A failed query raises `StreamingQueryException` on every call without poisoning the session |
| `stop()` | Stops the run; stopping a terminated run is a no-op |
| `spark.streams.active`, `get(id)` | Active runs started by this session; `get` returns `None` for other IDs |
| `spark.streams.awaitAnyTermination(timeout=None)`, `resetTerminated()` | Spark semantics for this session's runs |

### Lifetime, cost and limits

- The connector manages a query's lifetime through the Livy session it owns.
  `stop()` or leaving the `with` block stops owned active runs when the session is
  healthy and idle, then deletes the Livy session; if the session is unhealthy or
  a start outcome is unknown, it deletes the session directly, which also stops
  its queries. An unconfirmed deletion is reported with the Livy session ID.
  A session that started a query is never retained for warm reuse.
- If the process exits **without** closing the session, the Livy session and any
  running query continue on Fabric, which ends sessions after a period of
  inactivity. The connector keeps no persistent handle, so a new client cannot
  reattach to, inspect or stop that query. Close sessions explicitly; phase 1
  allows only finite triggers partly for this reason.
- **Do not run other actions while waiting.** A wait occupies the session's
  single execution slot; concurrent calls on the same session fail until it
  returns. Prefer finite timeouts.
- A session can start at most 32 query runs, including terminated ones; a start
  is a write that is never retried, and a lost acknowledgement makes the session
  unusable for further work. A duplicate active query name is rejected without
  changing the existing query. When Spark itself rejects a start (for example
  `complete` output without an aggregation), no query runs and the session stays
  usable; a `toTable` target may already have been created.
- Queries consume Fabric capacity while they run. Each control call or wait slice
  is a remote statement.

### Trusted `foreachBatch`

`foreachBatch` sends a cloudpickled Python function to the remote driver. It
requires **both** `allow_streaming=True` and `allow_python_udfs=True`, and the
same Python, PySpark and cloudpickle compatibility as
[Python UDFs](advanced-usage.md#opt-in-python-and-pandas-execution). The payload is
never unpickled on the client; the remote driver checks versions before loading it.

```python
def upsert(batch, batch_id):
    # `batch` is a classic PySpark DataFrame on the Fabric driver.
    (batch.write.format("delta").mode("append")
        .option("txnAppId", "orders_upsert").option("txnVersion", batch_id)
        .saveAsTable("dbo.orders_audit"))

query = (
    spark.readStream.table("dbo.orders")
    .writeStream.option("checkpointLocation", "Files/checkpoints/orders_audit")
    .trigger(availableNow=True)
    .foreachBatch(upsert)
    .start()
)
```

- The callback receives a **classic** DataFrame. Use `batch.sparkSession` and
  import `pyspark.sql.functions` inside the function; never capture the client
  session, credentials or connector objects.
- A batch can be replayed after a failure or restart. Make the callback
  idempotent by `batch_id`, for example with Delta `txnAppId`/`txnVersion`.
- Avoid printing from callbacks. Output written while another connector action
  runs can make that action fail with an invalid-result error.

### Deferred in phase 1

`processAllAvailable` (use `availableNow` with `awaitTermination`),
`processingTime`, continuous and default (unbounded) triggers, streaming query
listeners (`addListener`/`removeListener`), `foreach`,
`dropDuplicatesWithinWatermark`, `rate`/`memory`/`console`/Kafka sources and sinks,
Delta change-feed reads, stateful Python (`applyInPandasWithState`,
`transformWithStateInPandas`), high-concurrency sessions, and detaching or
reattaching to queries across client processes.

## Spark Declarative Pipelines (opt-in)

The dev8 handoff is offline/hosted-qualified only; no new maintainer live Fabric
qualification was run. Use the [guarded generated-data runner](../examples/spark_declarative_pipelines.py)
and [SQL/Python project](../examples/sdp_pipeline/README.md). SDP streaming datasets
are distinct from standalone finite-trigger streams and Fabric Kafka streaming tables.

[Spark Declarative Pipelines](https://spark.apache.org/docs/4.1.1/declarative-pipelines-programming-guide.html)
(SDP) are disabled by default (`allow_pipelines=False`). Opt in on a dedicated session;
`allow_pipelines=True` cannot be combined with `high_concurrency=True`. SQL files and
the unmodified `pyspark.pipelines` Python API (`@dp.materialized_view`, `@dp.table`,
`@dp.temporary_view`, `@dp.append_flow`, `dp.create_streaming_table` and
`dp.create_sink`) are supported. Fabric exposes no Spark Connect server, so the bridge
validates every definition locally as it arrives, keeps the dataflow graph locally and,
on `StartRun`, registers it with Spark 4.1's pipeline engine on the Fabric driver in one
Livy statement. Events stream back while the run executes.

### Running a pipeline

`dry-run` validates on **remote Fabric**, consumes capacity and may create graph
state/storage; it is not an offline or read-only permission check. `init` is local.
Obtain authorization before either run command.

The `spark-pipelines` command matches the launcher in full Spark distributions
(pyspark-client ships neither that launcher nor a Spark Connect server):

```powershell
spark-pipelines init --name my_pipeline
cd my_pipeline
$env:FABRIC_WORKSPACE_ID = "<workspace-id>"
$env:FABRIC_LAKEHOUSE_ID = "<lakehouse-id>"
spark-pipelines dry-run
spark-pipelines run
spark-pipelines run --refresh dbo.orders --full-refresh dbo.events
spark-pipelines run --full-refresh-all --spec path/to/spark-pipeline.yml
```

It supports `init`, `run` and `dry-run`, the OSS flags (`--spec`, `--full-refresh`,
`--full-refresh-all`, `--refresh`), and the OSS spec discovery: `spark-pipeline.yml` or
`spark-pipeline.yaml` in the current directory or a parent. The Fabric target comes from
`--workspace-id`, `--lakehouse-id` and `--environment-id`, or from `FABRIC_WORKSPACE_ID`,
`FABRIC_LAKEHOUSE_ID` and `FABRIC_ENVIRONMENT_ID` in the environment or in a `.env` file
in the current directory or a parent. Other options are `--authentication azure-cli|interactive`
(secret-free flows only), `--tenant-id`, `--pipeline-error-detail` and
`--allow-python-udfs`. `init` writes the OSS sample project with a
`Files/spark-pipelines/<name>` storage root.

From Python, `run_pipeline` uses an existing session:

```python
from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.pipeline_cli import run_pipeline

with FabricSparkSession(
    workspace_id="<workspace-id>",
    lakehouse_id="<lakehouse-id>",
    authentication="azure-cli",
    allow_pipelines=True,
) as spark:
    run_pipeline(spark, "my_pipeline/spark-pipeline.yml", dry=True)
    run_pipeline(spark, "my_pipeline/spark-pipeline.yml", full_refresh=["dbo.events"])
    spark.table("dbo.orders_summary").show()
```

Session ownership follows OSS. The command creates its own session and stops it when the
run ends. `run_pipeline(spark, spec)` borrows the caller's session and never stops it.
A run blocks while it streams events. Ctrl-C (`KeyboardInterrupt`) or
`spark.interruptAll()` requests bounded stop on the Fabric driver. After a confirmed
stop the session remains usable. If Ctrl-C cannot confirm driver stop, the helper
raises an explicit error rather than silently claiming success; close the owning
session and inspect Fabric before retrying or deleting checkpoints. Session
closure/stop is not transactional rollback. In debugger-safe mode, a pipeline session starts its isolated bridge
process in its own process group, so a console Ctrl-C reaches the run only through
this interrupt. Detached runs are a planned follow-up that would compose with session
reattach.

The spec `storage` must be `Files/<folder>` in the session lakehouse or an absolute
`abfss://` URI; it holds streaming checkpoints. Spec `configuration` entries become graph
SQL settings; they must be allowlisted session settings and are not applied to the
session itself. The spec `database` (or `schema`) sets the default schema, falling back
to the session `default_schema` and then to the lakehouse default.

### SQL files

Pipeline `.sql` files accept the statements that OSS `SqlGraphRegistrationContext`
accepts:

| Statement | Notes |
| --- | --- |
| `SET key = value` | Allowlisted session settings; applies to later flows in the file |
| `USE {NAMESPACE\|DATABASE\|SCHEMA} schema` | Also `spark_catalog.schema`; a bare `USE x` is rejected, as in OSS |
| `SET CATALOG spark_catalog` | Fabric has only the session catalog. As in OSS, it clears the current schema, so follow it with `USE SCHEMA` before unqualified definitions |
| `CREATE MATERIALIZED VIEW name [(columns)] [USING delta] [PARTITIONED BY (...)] [COMMENT '...'] [TBLPROPERTIES (...)] AS query` | |
| `CREATE STREAMING TABLE name [...] [AS query]` | `STREAM(table)` or `STREAM table` after `FROM` or `JOIN` |
| `CREATE FLOW name [COMMENT '...'] AS INSERT INTO target BY NAME query` | Flow names are unqualified |
| `CREATE [OR REPLACE] VIEW name [(columns)] [COMMENT '...'] [TBLPROPERTIES (...)] AS query` | Persisted catalog view |
| `CREATE [OR REPLACE] {TEMPORARY\|TEMP} VIEW name [(columns)] AS query` | Pipeline-scoped |

- Dataset, view and flow-target names may be `name`, `schema.name` or
  `spark_catalog.schema.name`, in any schema of the session lakehouse. Names in other
  lakehouses are rejected. Queries may read tables in other schemas, and tables in other
  lakehouses as `lakehouse.schema.table`.
- Comments and hints are allowed only between statements.
- `CREATE MATERIALIZED LAKE VIEW` is a Fabric materialized lake view, not a pipeline
  dataset; run it with `spark.sql()` outside the pipeline.

### Python definitions

Python files use `pyspark.pipelines` unchanged. Each flow's query passes the same
relation, expression and function allowlists as `spark.sql`/DataFrame actions. In
addition:

- Python UDFs need `allow_python_udfs=True` and the same Python major.minor and
  cloudpickle versions locally and on Fabric.
- Remote reads need remote paths; cached or checkpointed DataFrames are rejected.
- Size bounds apply.
- `spark.sql(...)` inside a query function may use `STREAM(...)` relations.
- While definitions are registered, `spark.sql` accepts only read queries and other
  commands (writes, view creation) are rejected, as OSS blocks them.
- Tables use the Delta format. Sinks support `format="delta"` with a remote `path` option.
  Kafka and other sinks are rejected.
- Source locations keep only file base names.

### How Fabric is handled

- **Parsing.** Fabric's parser extension claims `CREATE ... STREAMING TABLE` and
  materialized lake view syntax. Each run therefore uses a private clone of the Livy
  session's SparkSession whose parser chain omits Fabric's extension layers (Delta and
  the other extensions stay). All pipeline SQL is parsed with that chain, including
  `spark.sql` relations in Python flows and the engine's own SQL. The session you query
  is unchanged.
- **Schemas.** Fabric resolves logical schemas such as `dbo` through encoded namespaces.
  The clone's parser encodes every schema-qualified name the way Fabric's analyzer does,
  so pipeline datasets compare and register consistently. Event messages show the
  logical names. Pipelines require a schema-enabled lakehouse.
- **Refresh.** On current Fabric runtimes, the engine's
  `TRUNCATE TABLE spark_catalog.schema.table` is mis-resolved. A cheap per-session probe
  detects this, and while it is present the engine's statement is rewritten to the
  equivalent two-part name. Refreshes then truncate in place, keeping the table identity
  and Delta history. Once Fabric fixes the resolution, the probe reports no issue and
  nothing is rewritten.

### Errors, limits and lifetime

- Event messages are Spark's. Errors keep only exception names and Spark conditions by
  default. `pipeline_error_detail="full"` (or `--pipeline-error-detail full`) relays
  Spark's full event and error messages. They can contain data values, file paths and
  table contents, so enable it only for development.
- A failed or rejected run leaves the session usable.
- A session can start 32 runs, one at a time; a run occupies the session's execution
  slot until it finishes.
- Events are bounded (10,000 per run, 4 KB per message, 32 KB in full-detail mode).
- Each event poll and start result fits `max_result_bytes`, which must be at least
  16,384 with `allow_pipelines=True`. An event message or full error detail that would
  not fit after JSON escaping is shortened rather than failing the session.

### Fabric streaming tables (opt-in)

Fabric's own streaming tables are disabled by default
(`allow_fabric_streaming_tables=False`). With the opt-in, `spark.sql` runs them
outside pipelines through Fabric's parser, alongside materialized lake views:

```python
spark = FabricSparkSession(
    workspace_id="<workspace-id>",
    lakehouse_id="<lakehouse-id>",
    authentication="azure-cli",
    allow_fabric_streaming_tables=True,
)
```

```sql
CREATE [OR REPLACE] STREAMING TABLE [IF NOT EXISTS] name [(column type, ...)]
  [TBLPROPERTIES ('refresh_mode' = 'APPEND_ONLY', ...)]
  AS SELECT ... FROM STREAM KAFKA_ENDPOINT OPTIONS (
    'connectionId' = '<fabric-connection-uuid>', 'subscribe' = '<topic>', 'format' = 'json'
  ) [WHERE ...];
REFRESH STREAMING TABLE name;
```

- Fabric defines the semantics and validates the options and properties. Kafka
  credentials come from the Fabric connection named by `connectionId`; inline
  credential options are rejected. Fabric accepts a Kafka connection (Confluent Cloud
  type, server `host:port`) with Basic credentials that allows use from code; an
  Eventstream custom endpoint's Kafka endpoint works with the `$ConnectionString`
  user name and its connection string.
- The connector validates the statement structure. OPTIONS values never appear in its
  errors. In any logged text that mentions Kafka, the opt-in adapter log redacts
  everything from the first `OPTIONS` to the end, whatever comments, hints, quoting or
  spacing follow it. When Fabric rejects a streaming-table operation, the connector's
  error keeps Fabric's `MLV_STREAMING_*` condition and nothing else from its message.
- The connector runs `CREATE` and `REFRESH`. Fabric has no `DROP` or `ALTER STREAMING
  TABLE` form, and it rejects `DROP TABLE` and `DROP MATERIALIZED LAKE VIEW` for Kafka
  streaming tables (`MLV_STREAMING_OPERATION_NOT_SUPPORTED`). To remove one, delete its
  `Tables/<schema>/<name>` folder in OneLake, for example with
  `notebookutils.fs.rm(path, True)` in a notebook; the lakehouse catalog follows.
- Without the opt-in, every streaming-table statement is rejected locally, as it was
  before this feature. SQL pass-through never runs streaming-table statements.
- Inside pipeline `.sql` files, `CREATE STREAMING TABLE` is always the SDP statement,
  whatever this option says. With `allow_pipelines=True`, `spark.sql()` still rejects
  the SDP form (`CREATE STREAMING TABLE t AS SELECT ... FROM STREAM(src)`) as
  pipeline-only.

> **Current Fabric limitation:** on Fabric Runtime 2.0, Livy sessions, and so this
> connector, cannot resolve the Kafka connection. `CREATE` and `REFRESH` fail with
> `MLV_STREAMING_INVALID_CONNECTION` even for a connection that works from a Fabric
> notebook. A failed `CREATE` still leaves a draft table of that name; remove it as
> described above. Until Fabric lifts this, create and refresh these tables from a
> notebook; the connector reads them like any other table.

> **Warning:** `CREATE STREAMING TABLE` and `REFRESH STREAMING TABLE` start
> Fabric-managed ingestion that outlives the session and `close()`. With the default
> `sync_mode`, Fabric ingests when the table is created or refreshed; `'sync_mode' =
> 'CONTINUOUS'` keeps a job running and consuming capacity until the table is removed.
> `allow_streaming` does not cover them: it governs finite Structured Streaming queries
> that the session owns and stops.
