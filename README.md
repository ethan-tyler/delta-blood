# Delta Blood

Delta Blood is a read-only Delta Lake reader written in Blood. It resolves a committed version into a schema, live files, and partition values. The [Iceblood](https://github.com/nicosuave/iceblood) adapter uses that snapshot to run SQL.

## Quickstart

Use Apple Silicon macOS or x86-64 Linux with Git, Python 3, and the [Iceblood build prerequisites](https://github.com/nicosuave/iceblood/blob/4b1544880848bb68b7911297c96ac2af1582b87e/docs/getting-started.md). From the repository root, run the commands below. If Blood 0.0.24 is already on `PATH`, start at `materialize`.

```sh
integrations/iceblood/blood.sh ../blood-0.0.24 && export PATH="$(cd ../blood-0.0.24 && pwd):$PATH"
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
- Delta reader 1, reader 2 with flat `name` mapping, and reader 3 with writer 7. Reader 3 requires both feature arrays. The supported reader features are `columnMapping`, `timestampNtz`, `deletionVectors` and `v2Checkpoint`. Both arrays may be empty. Each reader feature must also appear in the writer list.
- Flat `long`, `integer`, `string`, `boolean`, `date`, and `decimal(p,s)` columns. Decimal data requires matching Parquet precision and scale, up to 38 digits. Iceblood returns `DOUBLE` for `AVG` and division.
- Nonpartition `timestamp` (UTC instant) and `timestamp_ntz` (wall time) require Parquet INT64 with a logical TIMESTAMP MICROS annotation and the corresponding UTC adjustment flag. Only `timestamp_ntz` requires the `timestampNtz` feature. INT96 and legacy-only annotations are unsupported.
- Nonpartition `binary`, `float` and `double` require unannotated BYTE_ARRAY, FLOAT and DOUBLE respectively. The reader ignores Delta log bounds for these types and both timestamp types.
- Experimental S3, R2 and Microsoft Fabric OneLake reads require `immutable => true` and credentials scoped to the table root. Keep referenced objects under immutable keys and use a new root when rebuilding a table. The bundled tests exercise all three on loopback.
- Experimental unmapped structs, arrays and maps with scalar leaves. Nested partition columns, name mapping on nested tables and nested type widening are refused. Containers are limited to 32 levels and 65,536 parts per column. As on flat tables, a name in a data file may differ from the schema's in case, and the exact name wins.
- Experimental portable deletion vectors, inline (`i`) or stored under the table root by UUID (`u`). Absolute paths and legacy bitmap formats are unsupported. The adapter validates vector counts and positions and disables trusted statistics for snapshots with active vectors. Standalone callers must apply each `File.vector` to that file's physical rows before filtering or counting.

ID mapping, timestamp travel and multipart V1 checkpoints remain unsupported.

Counts and pruning bounds from the Delta log are off by default. Set `trust_log_stats => true` only when you trust the publisher’s counts and bounds. Inaccurate statistics can change query results.

## Checkpoint replay

The Iceblood adapter reads each checkpoint Parquet file in physical row order through one scan worker, even when the query uses a larger pool. It validates each batch against a single replay state, including tombstones and duplicate file identities. The footer supplies a bounded reservation hint. The adapter checks the delivered row positions and count before applying later JSON commits. A failed scan publishes no snapshot.

Memory still grows with the live files and the distinct checkpoint paths. The adapter releases each projected batch after replay and releases duplicate tracking before building the snapshot. The standalone API also accepts a complete projection through `start_replay`. Incremental callers use `begin_checkpoint`, feed batches in order, and call `CheckpointReplay.finish` with the matching log segment.

V2 accepts UUID JSON and Parquet manifests and classic-name Parquet checkpoints with V2 metadata. JSON manifests are limited to 64 MiB. Supply either inline file actions or references to Parquet files under `_delta_log/_sidecars/` by basename or a URI matching that exact table directory. The adapter checks declared sizes and pins remote sidecars by strong ETag. It scans one sidecar at a time and checks duplicate identities across the entire checkpoint. Remote manifests and sidecars share a 512 MiB limit. Standalone callers can pass the trusted root to `json_checkpoint_at` or `begin_checkpoint_at` for URI references. For basenames use `json_checkpoint` or incremental projection, then supply all declared sidecars in order to `CheckpointReplay.include` before finishing.

A checkpoint that the reader refuses as unsupported is passed over where the log is complete without it: the adapter replays an older checkpoint or the JSON commits instead. Where the commits it covers are gone, the first refusal is the error. A corrupt checkpoint always fails. Standalone callers get the same listing from `pass_over` and plan again.

The additional local regression fixtures need Python and PyArrow, pinned in `fixtures/requirements.txt`. Pass the integrated CLI path as the argument to each script.

```sh
for test in vectors v2 nested modern; do
  python3 "fixtures/check_$test.py" ../iceblood-scratch/iceblood
done
```

## OneLake (experimental)

Use the canonical OneLake host and a table-scoped [Iceblood Azure secret](https://github.com/nicosuave/iceblood/blob/4b1544880848bb68b7911297c96ac2af1582b87e/docs/storage.md). For example, with a Microsoft Entra token for Azure Storage in `ONELAKE_TOKEN`:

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
