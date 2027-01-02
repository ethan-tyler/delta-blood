# Delta Acceptance Testing

[Delta Acceptance Testing](https://github.com/delta-incubator/dat) (DAT) has tables written by Spark, with the rows and schemas that Spark read from them. `run_dat.py` reads some of them with Iceblood and compares. The cases are separate from this repository's own regressions in `pkg/delta`, `integrations/iceblood` and `fixtures`.

## Run it

You need Python 3.13 and Blood 0.0.25 on `PATH`.

```sh
python3.13 -m venv ../dat-venv
../dat-venv/bin/pip install --only-binary :all: --require-hashes -r acceptance/requirements.txt
PYTHON=$PWD/../dat-venv/bin/python acceptance/release_gate.sh ../iceblood-dat
```

[release_gate.sh](release_gate.sh) tests the runner, builds Iceblood with this checkout's reader in the new directory `../iceblood-dat`, downloads DAT (9 MB) and runs the cases. [CI](../.github/workflows/acceptance.yml) does the same for each pull request and each push to `main`. With a build that is there already, as `iceblood.sh test` leaves it, the parts are:

```sh
../dat-venv/bin/python -m unittest discover -s acceptance                      # the runner itself, without Blood or network
../dat-venv/bin/python acceptance/run_dat.py ../iceblood-scratch/iceblood      # some seconds
```

`--archive FILE` takes an archive that is there already, and checks it just the same. `--details` tells failures with the statement, the expected and the received values.

## What is pinned

[dat.json](dat.json) names the archive of release `v0.0.8-preview` (commit `481097d7`), with its size and SHA-256, and every case. The release isn't an immutable one, so the digest decides: another archive fails before it is opened.

DAT's repository and archive state no license. So no table, file, row or value of DAT is in these sources or in what they build:

- The archive goes from DAT's release to a temporary directory, along with the files of the designated workloads only, and is deleted after the run. CI neither caches nor uploads it.
- `dat.json` has names of cases, digests, and what this reader says to the tables that it refuses, which may name a column. What else a check needs, such as the name of a missing file or a false count in a log, the runner takes from the archive at run time.
- Failures are told without values, filters or diagnostics, as CI's logs are public. Only `--details` has them, so don't use it in CI.
- The values in `test_run_dat.py` are invented.

## What a case proves

Each case is one spec of DAT, named `workload/spec`. It runs with Iceblood's defaults, with `trust_log_stats => true`, and with that same opt-in plus `--without counts,skip`.

- **A read** has to give DAT's columns, in name, type and order, and exactly its rows, each as often as DAT has it, in any order. Decimals are compared by their digits, floats and doubles by their exact value and the sign of zero, and timestamps to the microsecond. Every row has to have exactly those columns, in that order, and `count(*)` has to be exactly that integer except in the documented trusted-mode case below. PyArrow reads the expected rows. For reads in the nested types area it also reads the CLI’s Parquet export so that containers are compared as typed values, including nulls and map entries. Filters and projections are those of the spec.
- **A snapshot** has to give the column names, types and order of DAT's schema at that version. SQL doesn't show the protocol, nullability, partition columns or table properties, so they aren't compared.
- **A refusal** has to end the statement with exit code 1, no output and exactly the diagnostic in `dat.json`, in which `{table}` stands for the table's path and `{data file}` for one of its live data files, which the runner takes from the commits. For 15 broken tables DAT expects an error, too. 12 others are valid, but need what this reader doesn't have.

For the two cases with a missing data file and a missing log, `dat.json` has `absent`. The runner then checks first that exactly that is missing, and takes the path for the diagnostic from there.

Each spec of the archive has to be accounted for. Those that aren't cases or differences are in `dat.json` under `undesignated`, by their number and the SHA-256 of their sorted names, each with a line feed at its end. So the run fails if the archive lacks a case or has one that the manifest doesn't know, and if a case is dropped from the manifest or is in it twice. It also fails for a key or area in the manifest that the runner doesn't know, and for a key that an object has twice. An archive with a path that is absolute or has empty, `.` or `..` parts or backslashes fails before anything is unpacked, wherever in the archive it is.

| Area in `dat.json` | Cases |
|---|---:|
| log replay | 33 |
| unknown fields, actions and writer features | 14 |
| checkpoints | 66 |
| versions and schemas | 52 |
| values and partitions | 64 |
| filters and statistics | 39 |
| column mapping by name | 52 |
| decimals | 23 |
| deletion vectors | 16 |
| nested types | 12 |
| broken tables, refused | 15 |
| features beyond this reader, refused | 12 |
| **Total**, of 171 workloads | **398** |

The valid tables that are refused need type widening (two cases), column mapping by id (two), timestamps stored as INT96 (five), variants, a decimal partition column, or a column name with a dot in it.

Every read in the deletion vectors area has a live file with an active deletion vector at the requested version. These cases cover projection, pruning, updates and time travel. All the vectors are stored by UUID, even in `deletion_vectors_inline_vs_ondisk`. Inline and absolute-path vectors remain untested here.

The V2 cases include both manifest formats, inline actions and multiple sidecars. `checkpoints_v2_with_dvs` has active vectors. `checkpoints_v2_with_dvs_json` exercises a JSON checkpoint after whole-file removals. Likewise, `deletion_vectors_all_rows_deleted` checks log replay after all files are removed. The earlier read in `deletion_vectors_time_travel_pre_dv` checks the version before the deletion.

Nested reads cover schema evolution and distinguish a null parent from a parent with null children. The reads in `reads_timestamp_boundaries`, `write_boundary_extreme_values_with_checkpoint` and `data_skipping_timestamp_microsecond` pin INT96 refusals for boundary values, checkpoint replay and a microsecond predicate. A successful snapshot checks the declared types only. Separate `timestamp_ntz` reads check values around the epoch and in the distant past, with column mapping, statistics and time travel.

## Where this reader differs from Spark

`corruption_bad_stats_read_all` has a log that declares a false number of rows. The metadata-only `count(*)` returns that number with `trust_log_stats => true`, which is what the option means. The runner reads it from the log, and expects it in the trusted mode only. The default and the trusted run with `--without counts,skip` must both give the right count. All three modes must return the schema and the rows of DAT. Other filtered results still have to match DAT in all three modes.

DAT expects an error for the two cases below. This reader returns rows. They are listed under `differences` and aren't counted as passes. The run fails if their results change or the reader starts to refuse them, so that this list stays true.

DAT has no result for them. The runner takes the expected rows from the data files in the verified archive, which PyArrow reads: in both tables each data file is live, by the checkpoint or the commits. In all modes the schema, the rows, each as often as it is there, and the count are then compared as for any read.

What the review found is pinned in `dat.json` as `result_sha256`, which the runner checks first. It is the SHA-256 of these lines in UTF-8, each with a line feed at its end:

1. The columns, as a JSON array of `[name, type]`, with Iceblood's names of the types.
2. Each row, as a JSON array of its values in the order of the columns. The lines are sorted by their bytes, and equal rows stay as often as they are there.

The JSON has `, ` between elements and characters beyond ASCII as they are. Integers are numbers without a fraction, booleans `true` and `false`, dates strings such as `"2000-12-31"`, and nulls `null`.

- `checkpoints_checkpoint_only_table`: DAT deleted every JSON commit and left the checkpoint. Delta Spark [fails if it lists no commit at all](https://github.com/delta-io/delta/blob/7d2762ec74bf7571e43123316722b343a70cb2fd/spark/src/main/scala/org/apache/spark/sql/delta/SnapshotManagement.scala#L569-L585), which isn't to say that it always needs the one of the checkpoint's version. The [metadata cleanup that the protocol describes](https://github.com/delta-io/delta/blob/1980598066ccac603eeba25ad79cc038685eed2e/PROTOCOL.md#L2358-L2371) keeps that commit and all later ones, so this is a truncated copy and not a cleaned-up table. This reader returns the rows that can be recovered from the checkpoint. Nothing shows whether there were later commits, so they are the table at the checkpoint's version, with no guarantee of its history or that this is its latest version.
- `protocol_versions_unknown_writer_feature_ok`: the metadata enables deletion vectors, but the protocol, with reader version 1, doesn't list them. Spark refuses protocol and metadata that are inconsistent. The unknown writer feature, after which DAT named the case, isn't the reason. This reader doesn't check that property against the protocol, and accepts this table, as no file in it has a deletion vector.

## What isn't run

- 3,129 of the 3,529 specs remain undesignated. The pull request job samples distinct read paths to keep runtime bounded.
- Three undesignated snapshots have the same kinds of differences as the cases above. Spark expects an error and this reader returns a schema. `checkpoints_checkpoint_only_table_snapshot` and `deletion_vectors_checkpoint_only_read_snapshot` have no JSON commits. In `protocol_versions_empty_reader_features_snapshot` the metadata enables deletion vectors, but the protocol declares neither reader nor writer features. No file has a deletion vector. These observations are outside the two differences checked on every run.
- Nested snapshots and nested reads with decimal or timestamp children. The runner lacks a nested Delta schema comparison for snapshots and its nested row comparison cannot encode decimals or timestamps.
- Specs of other kinds: change data feed, writes, and the presence of checkpoint and checksum files.
- Time travel by timestamp, which this reader doesn't have.
- Filters that Iceblood's SQL doesn't read as Spark's does: `<=>` on scalars, `date_sub`, `datediff`, `trunc` on dates, `LIKE` on numbers, `size` on arrays and `timestamp_ntz` literals.
- DAT's counts of files read and skipped. Iceblood's SQL doesn't tell which files it read.

DAT covers neither remote tables nor concurrent writers, and the tables are small.
