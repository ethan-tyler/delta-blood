# Delta Blood

Delta Blood is a read-only Delta Lake reader written in Blood. It resolves a committed version into a schema, live files, and partition values. The [Iceblood](https://github.com/nicosuave/iceblood) adapter uses that snapshot to run SQL.

## Quickstart

Use Apple Silicon macOS or x86-64 Linux with Git, Python 3, and the [Iceblood build prerequisites](https://github.com/nicosuave/iceblood/blob/f957a57f699d321d243e10ee6c9c202257911a1b/docs/getting-started.md). From the repository root, run the commands below. If Blood 0.0.19 is already on `PATH`, start at `materialize`.

```sh
integrations/iceblood/blood.sh ../blood-0.0.19 && export PATH="$(cd ../blood-0.0.19 && pwd):$PATH"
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

- Local tables with immutable files, JSON commits, and classic single-file Parquet checkpoints.
- Delta reader protocol 1 and a subset of protocol 2 with flat `name` column mapping.
- Flat `long`, `integer`, `string`, `boolean`, `date`, and `decimal(p,s)` columns. Decimal data requires matching Parquet precision and scale, up to 38 digits. Iceblood returns `DOUBLE` for `AVG` and division.
- Experimental S3 and R2 reads require `immutable => true` and credentials scoped to the table root. Keep referenced objects under immutable keys and use a new root when rebuilding a table. The bundled tests exercise both providers on loopback.

Deletion vectors, `id` mapping, nested schemas, timestamp travel, and V2 or multipart checkpoints are outside the supported scope.

Counts and pruning bounds from the Delta log are off by default. Set `trust_log_stats => true` only when you trust the publisher’s counts and bounds. Inaccurate statistics can change query results.

## Benchmarks

The [December 2026 SF1 report](benchmarks/2026-12-29-sf1) compares a pre-release Iceblood + Delta Blood build with DuckDB + Delta and delta-rs + DataFusion on local Delta tables. It includes timings for all 22 queries and a closer look at how each engine handled the joins in Q8.

## Development

The standalone snapshot reader is in [`pkg/delta`](pkg/delta). It depends only on Blood’s standard library. Run `blood test` from the repository root for the core tests. The Iceblood `test` command above builds the CLI and runs the integration checks against [synthetic fixtures](fixtures/README.md).

## License

[MIT](LICENSE), copyright Ethan Urbanski. Iceblood-derived code retains [Nico Ritschel’s MIT notice](integrations/iceblood/LICENSE).
