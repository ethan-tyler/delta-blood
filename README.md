# Delta Blood

Delta Blood is a read-only Delta Lake reader written in Blood. It resolves a committed version into a schema, live files, and partition values. The [Iceblood](https://github.com/nicosuave/iceblood) adapter uses that snapshot to run SQL.

## Quickstart

Use Apple Silicon macOS or x86-64 Linux with Git, Python 3, and the [Iceblood build prerequisites](https://github.com/nicosuave/iceblood/blob/88e881de0f0c67ee7900a125a4fe4f281809363c/docs/getting-started.md). From the repository root, run the commands below. If Blood 0.0.25 is already on `PATH`, start at `materialize`.

```sh
integrations/iceblood/blood.sh ../blood-0.0.25 && export PATH="$(cd ../blood-0.0.25 && pwd):$PATH"
export ICEBLOOD_REMOTE="$PWD/../ice.git"
integrations/iceblood/iceblood.sh materialize ../iceblood-scratch
integrations/iceblood/iceblood.sh test ../iceblood-scratch
integrations/iceblood/iceblood.sh sql ../iceblood-scratch \
  "SELECT state, sum(amount) AS revenue
   FROM delta_scan('$PWD/fixtures/orders', version => 2)
   GROUP BY state ORDER BY state"
```

The bundled table returns `IN,150` and `OH,180`. To query your own table, pass the directory containing `_delta_log`. Omit `version` to read the latest snapshot.

```sql
SELECT * FROM delta_scan('/path/to/table') LIMIT 10;
```

Iceblood also accepts `read_delta` with the same options. Use `delta_scan` for SQL shared with DuckDB.

## Supported tables

- Local tables with immutable files, JSON commits, classic Parquet checkpoints and V2 checkpoints.
- Delta reader 1, reader 2 with flat `name` mapping, and reader 3 with writer 7. Reader 3 requires both feature arrays. The supported reader features are `columnMapping`, `timestampNtz`, `deletionVectors`, `v2Checkpoint` and `vacuumProtocolCheck`, which only binds `VACUUM`. Both arrays may be empty. Each reader feature must also appear in the writer list.
- Flat `long`, `integer`, `string`, `boolean`, `date`, and `decimal(p,s)` columns. Decimal data requires matching Parquet precision and scale, up to 38 digits. Iceblood returns `DOUBLE` for `AVG` and division.
- Nonpartition `timestamp` (UTC instant) and `timestamp_ntz` (wall time), stored in Parquet as INT96 or as INT64 microseconds or milliseconds. INT64 needs the TIMESTAMP annotation or the older TIMESTAMP_MICROS or TIMESTAMP_MILLIS. As in Spark, both types read all of these, whatever the file says of UTC. INT64 nanoseconds and INT64 without an annotation are refused. Only `timestamp_ntz` requires the `timestampNtz` feature.
  - INT96 values lose what is below a microsecond. Milliseconds and INT96 whose microseconds don't fit in 64 bits are refused, where Spark fails for milliseconds and returns a wrong time for INT96.
  - Two numbers of microseconds fit in 64 bits, but stand for `infinity` and `-infinity` in Iceblood: 9223372036854775807 and -9223372036854775807. To Spark they are times near the years 294247 and -290308. They are refused, however they are stored.
- A timestamp that can't be read, for one of the reasons here, is only refused if a query needs it: not if its row is deleted or the scan's filters leave it out. A condition that is only evaluated after the scan, such as one on a computed value or a nested field, doesn't count as such a filter. A test for null may read the values, too, and so be refused.
- Spark before 3.0, and later versions with `spark.sql.parquet.datetimeRebaseModeInWrite=LEGACY`, store `date` and `timestamp` values in an older calendar, in which dates before 1582-10-15 and timestamps before 1900 have other numbers.
  - Dates are converted as Spark 4.1.1 does, those before year 1 too. Days that only the old calendar has, such as 1500-02-29, become the next day. A filter finds them by that day, where Spark can miss them unless `spark.sql.parquet.filterPushdown` is off.
  - Timestamps aren't converted, as the result depends on a time zone. Values from 1900 on are the same in both calendars and are read. An older one is refused. `timestamp_ntz` is read as it is stored.
  - INT96 has a rule of its own. It is in the old calendar if Spark before 3.1 wrote it, or a later version with `spark.sql.parquet.int96RebaseModeInWrite=LEGACY`. Without a Spark version, as Impala writes it, it is read as it is stored.
  - A query that reads a `date` column is refused if it isn't clear that the file is old, or if its counts of rows and nulls contradict each other. It is clear if the version that the file gives starts with `0.`, `1.` or `2.` and a digit, or if the file has a version and Spark's key for the old calendar. A version counts as new only if it starts with a number, a dot and a digit, is plain ASCII and comes at or after `3.0.0`, or `3.1.0` for INT96, as text, which is how Spark compares it. Any other, such as `10.0.0` or `3.0`, may be either.
  - For dates, the reader trusts the exact current bounds and null counts in the footer and doesn't compare them with the deprecated bounds. They decide whether the dates of an old file are converted.
  - For timestamps, bounds in the footer don't turn off the checks for values that have to be refused, with one exception: INT64 microseconds in a file that isn't old, with the newer TIMESTAMP annotation and its UTC flag set for `timestamp` or unset for `timestamp_ntz`. There the reader trusts exact current bounds that leave out both numbers for infinity. If those are false, such a number can come back as `infinity` or `-infinity`, and a filter can miss rows.
  - Null counts in the footer are trusted for columns of all types.
  - A flat `date` column that a file stores without the Parquet DATE annotation is refused.
- Nonpartition `binary`, `float` and `double` require unannotated BYTE_ARRAY, FLOAT and DOUBLE respectively. The reader ignores Delta log bounds for these types and both timestamp types.
- Experimental S3, R2 and Microsoft Fabric OneLake reads require `immutable => true` and credentials scoped to the table root. Keep referenced objects under immutable keys and use a new root when rebuilding a table. The bundled tests exercise all three on loopback.
- Experimental unmapped structs, arrays and maps with scalar leaves. Nested partition columns, name mapping on nested tables and nested type widening are refused. Containers are limited to 32 levels and 65,536 parts per column. As on flat tables, a name in a data file may differ from the schema's in case, and the exact name wins. As in Spark, a missing required struct child in a present struct column fails the read. An explicit null in a physically present child reads as null. Map keys must be required. Iceblood can display required fields as nullable.
- Experimental portable deletion vectors, inline (`i`) or stored under the table root by UUID (`u`). Absolute paths and legacy bitmap formats are unsupported. The adapter validates vector counts and positions and disables trusted statistics for snapshots with active vectors. Standalone callers must apply each `File.vector` to that file's physical rows before filtering or counting.

`id` mapping, timestamp travel, and multipart V1 checkpoints are outside the supported scope.

Tables whose commits go through a catalog or a coordinator are refused, as the log may lack their latest commits. That is any version with the feature `catalogManaged` or `catalogOwned-preview`, or with the feature or a property of legacy coordinated commits, such as `coordinatedCommits-preview` or `delta.coordinatedCommits.commitCoordinator-preview`. Versions from before a coordinator, or after a downgrade that removed both its feature and its properties, can be read. The exception is `managed-commit-dev`, which Delta Spark 3.2 listed as a reader feature, too: a version stays refused, even after a downgrade, while reading it takes a commit or checkpoint with that protocol.

Counts and pruning bounds from the Delta log are off by default. Set `trust_log_stats => true` only when you trust the publisher’s counts and bounds. Inaccurate statistics can change query results.

## Checkpoint replay

The Iceblood adapter reads each checkpoint Parquet file in physical row order through one scan worker, even when the query uses a larger pool. It validates each batch against a single replay state, including tombstones and duplicate file identities. The footer supplies a bounded reservation hint. The adapter checks the delivered row positions and count before applying later JSON commits. A failed scan publishes no snapshot.

Memory still grows with the live files and the distinct checkpoint paths. The adapter releases each projected batch after replay and releases duplicate tracking before building the snapshot. The standalone API also accepts a complete projection through `start_replay`. Incremental callers use `begin_checkpoint`, feed batches in order, and call `CheckpointReplay.finish` with the matching log segment.

`Snapshot.protocol` and `Snapshot.metadata` return the whole protocol and metadata of the version. A missing feature list is `.None`, an empty one is `.Some([])`. The name, description and creation time are `.NotLoaded` where a checkpoint projection left them out, as the adapter's does, or a commit has a value of the wrong type. They are `.Absent` only where the log was read and has none. An `Unsupported` error that is about a table feature has its name in `feature`.

V2 accepts UUID JSON and Parquet manifests and classic-name Parquet checkpoints with V2 metadata. JSON manifests are limited to 64 MiB. Supply either inline file actions or references to Parquet files under `_delta_log/_sidecars/` by basename or a URI matching that exact table directory. The adapter checks declared sizes and pins remote sidecars by strong ETag. It scans one sidecar at a time and checks duplicate identities across the entire checkpoint. Remote manifests and sidecars share a 512 MiB limit. Standalone callers can pass the trusted root to `json_checkpoint_at` or `begin_checkpoint_at` for URI references. For basenames use `json_checkpoint` or incremental projection, then supply all declared sidecars in order to `CheckpointReplay.include` before finishing.

A checkpoint that the reader refuses as unsupported is passed over where the log is complete without it: the adapter replays an older checkpoint or the JSON commits instead. Where the commits it covers are gone, the first refusal is the error. A corrupt checkpoint always fails. Standalone callers get the same listing from `pass_over` and plan again.

## OneLake (experimental)

Use the canonical OneLake host and a table-scoped [Iceblood Azure secret](https://github.com/nicosuave/iceblood/blob/88e881de0f0c67ee7900a125a4fe4f281809363c/docs/storage.md). For example, with a Microsoft Entra token for Azure Storage in `ONELAKE_TOKEN`:

```sql
CREATE SECRET fabric (
    TYPE azure, PROVIDER access_token, ACCESS_TOKEN getenv('ONELAKE_TOKEN'),
    SCOPE 'abfss://MyWorkspace@onelake.dfs.fabric.microsoft.com/Sales.Lakehouse/Tables/dbo/orders'
);

SELECT count(*) FROM read_delta(
    'abfss://MyWorkspace@onelake.dfs.fabric.microsoft.com/Sales.Lakehouse/Tables/dbo/orders',
    immutable => true
);

ATTACH 'abfss://MyWorkspace@onelake.dfs.fabric.microsoft.com/Sales.Lakehouse/Tables/dbo/orders'
    AS orders (TYPE delta, IMMUTABLE true);
```

For [GUID addressing](https://learn.microsoft.com/en-us/fabric/onelake/onelake-access-api), replace both `MyWorkspace` and `Sales.Lakehouse` with their GUIDs. Use this form for workspace names containing characters outside ASCII letters, digits, underscores and hyphens. The path must be plain text without URI escapes, query parameters or fragments.

The adapter uses Azure Blob listing, HEAD and GET through Iceblood. Tests cover a simulated Blob endpoint. Live OneLake compatibility is unverified. The same Delta protocol, schema and checkpoint limits apply.

## Benchmarks

The [December 2026 SF1 report](benchmarks/2026-12-29-sf1) compares a pre-release Iceblood + Delta Blood build with DuckDB + Delta and delta-rs + DataFusion on local Delta tables. It includes timings for all 22 queries and a closer look at how each engine handled the joins in Q8.

## Development

The standalone snapshot reader is in [`pkg/delta`](pkg/delta). It depends only on Blood’s standard library. Run `blood test` from the repository root for the core tests. The Iceblood `test` command above builds the CLI and runs the integration checks against [synthetic fixtures](fixtures/README.md).

## License

[MIT](LICENSE), copyright Ethan Urbanski. Iceblood-derived code retains [Nico Ritschel’s MIT notice](integrations/iceblood/LICENSE).
