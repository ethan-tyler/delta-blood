# Delta Lake reader fixtures

These tables are synthetic: scripts made them, with invented rows. `orders` and `orders_checkpoint` have the same data files and Delta table ID. The log history available for replay differs. Use a separate copy for each test that modifies files.

| Requested snapshot | Live files | Rows | Sum of amount | Indiana sum |
|---|---:|---:|---:|---:|
| v0 of `orders` | 2 | 2 | 300 | 100 |
| v1 of either table | 3 | 3 | 350 | 150 |
| v2 or latest of either table | 3 | 3 | 330 | 150 |
| All physical data files, ignoring the log | 4 | 4 | 530 | 150 |

The tables use Delta reader version 1, writer version 2 and Snappy Parquet. The partition column `state` is absent from the Parquet payload. At version 1 the writer adds a nullable `coupon` and changes field order. Older files supply nulls. At version 2 an Ohio order changes from 200 to 180 through a file replacement. The old file remains on disk.

* `orders/` has JSON commits 0 through 2 and no checkpoint.
* `orders_checkpoint/` has a complete V1 checkpoint at 1, JSON commits 1 and 2, and no commit 0. To return v2, load the checkpoint once and apply only commit 2. The checkpoint's `sidecar` field contains only nulls. A request for v0 must fail.
* `expected.json` lists the exact active file paths, schema order, projection order, rows sorted by order ID, and aggregates for all seven positive cases.

## One file, two spellings

`city/` and `city_checkpoint/` have a file `city=Zürich/a.parquet` with the ids 1 and 2, whose path the log has in raw Unicode. At version 1, delta-rs deleted id 1: it removes `city=Z%C3%BCrich/a.parquet` and adds a file with id 2. Both paths name one file, so version 1 has only id 2. In `city_checkpoint/` the add is in a checkpoint at version 0, and there is no commit 0.

delta-rs 1.7.0 itself compares the paths undecoded and returns 1, 2, 2. `fixtures.py` therefore checks version 1 with a reconciliation of its own and prints what delta-rs returns beside it.

## Run the CLI checks

From the repository root, `integrations/iceblood/iceblood.sh test DIR` runs all three CLI checks below against the development build in the materialized checkout `DIR`. The checks use Python 3 and the bundled fixtures.

```sh
python3 fixtures/check_iceblood.py /path/to/iceblood
python3 fixtures/check_decimals.py /path/to/iceblood
python3 fixtures/check_remote.py /path/to/iceblood
```

## Verify without Iceblood

The reference script uses delta-rs through Python and checks each snapshot against hand-written rows. PyArrow also reads the active Parquet files directly. These tests verify the fixtures and reference results.

Run the reference checks and generators from this directory. The reference dependencies below support Python 3.12. A virtual environment is recommended.

```sh
python3 -m pip install deltalake==1.7.0 pyarrow==25.0.1
python3 fixtures.py
```

To create fresh files and a matching expected result in a new directory, run the following commands. UUIDs, timestamps and file names will change.

```sh
python3 fixtures.py --generate ./fresh
python3 fixtures.py --check ./fresh
```

## Decimals

Spark 4.1.1 with Delta 4.1.0 wrote `decimals/` and `decimals_mapped/`. `decimals.json` has the columns and rows of each version, written by hand.

| Table | Version | Rows | What it has |
|---|---|---:|---|
| `decimals` | v0 | 6 | Four columns of TPC-H's `decimal(15,2)` and a `decimal(9,2)`, with negative values, nulls and the largest and smallest value |
| | v1 | 9 | An appended file and a new `decimal(38,10)`, which is null in the older file |
| | v2 | 3 | An overwrite that makes `extendedprice` a `decimal(20,4)` |
| `decimals_mapped` | v0 | 3 | `decimal(15,2)` and `decimal(38,10)`, mapped by name |
| | v1 | 3 | `price` renamed to `cost` |

`decimal_encodings/` has five small files that Spark didn't write, each with the same column of `decimal(9,2)` in another type of Parquet. PyArrow wrote `fixed4.parquet` as it is. It has no way to write the others, so `decimals.py` had it write plain integers or bytes and then added the decimal's annotation to the footer. They show what the reader does with such files, not that a writer makes them.

| File | Type | Reader |
|---|---|---|
| `int32`, `int64`, `fixed4` | `INT32`, `INT64`, `FIXED_LEN_BYTE_ARRAY(4)` | reads them |
| `bytes` | `BYTE_ARRAY`, which Parquet allows | refuses it |
| `fixed3` | `FIXED_LEN_BYTE_ARRAY(3)`, which has no room for nine digits | refuses it |

`python3 decimals.py` checks all of these files with PyArrow alone: the live rows of the tables with their digits, and the types in which they are stored. To write the tables anew, use Java 17 and install PySpark alongside PyArrow. Spark downloads Delta from Maven Central.

```sh
python3 -m pip install pyspark==4.1.1 pyarrow==25.0.1
python3 decimals.py --generate ./fresh-decimals
```

`python3 check_decimals.py /path/to/iceblood` needs nothing but Python. It asks for every version, with predicates, aggregates, a join and the expressions of TPC-H Q1 and Q6, whose products take more than 64 bits here, and compares each answer with that of Python's exact decimals: the keys, and the digits of each number. A decimal in quotes is wrong. Then it changes types in copies of the log and expects refusals. All of it runs with the default settings and with `--without counts,skip`.

## Remote tables on loopback

`python3 check_remote.py /path/to/iceblood` puts the same tables in `loopback_store.py`, a store in memory on 127.0.0.1, once for `s3://` and once for `r2://`. It compares the rows and the requests, and has the store misbehave: listings that break, never end or are damaged in some way, ETags that are weak, missing or another one, cut answers, and objects that are too large, appended or rewritten between two requests. Add names of checks to run only those. All requests stay on loopback. The store checks the synthetic key ID in the authorization header.

The `onelake` check uses a scoped synthetic Azure bearer token and a loopback Blob endpoint. It covers named and GUID roots, paginated listings, HEAD probes, bounded commit GETs, checkpoint and data reads, and refusals for malformed pages and changed commit tags. Run it alone with `python3 fixtures/check_remote.py /path/to/iceblood onelake` from the repository root.

## Iceblood queries

Use explicit projection for row comparisons. Check `SELECT *` separately against `schema_order`. Repeat with the default settings and with counts and skipping disabled.

```sql
SELECT order_id, state, amount FROM delta_scan('orders', version => 0) ORDER BY order_id;
SELECT order_id, state, amount, coupon FROM delta_scan('orders', version => 1) ORDER BY order_id;
SELECT order_id, state, amount, coupon FROM delta_scan('orders_checkpoint') ORDER BY order_id;
SELECT count(*), sum(amount) FROM delta_scan('orders');
SELECT sum(amount) FROM delta_scan('orders_checkpoint') WHERE state = 'IN';
```

## Additional cases on disposable copies

1. Delete commit 1 from a copy of `orders`, leaving 0 and 2. Opening latest must fail on the gap. Explicit v0 must still work.
2. Remove only `_last_checkpoint` from a copy of `orders_checkpoint`. Listing the log must still find the checkpoint and yield 330 at latest.
3. On a fresh copy of `orders`, add a commit 3 named `00000000000000000003.json` with the single line below. The reader must refuse latest and still read v2. This synthetic feature exercises negotiation.

```json
{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["futureReaderFeature"],"writerFeatures":["futureReaderFeature"]}}
```

### Streaming checkpoints

With PyArrow installed, run the additional multi-group regression locally or against the loopback S3 fixture.

```sh
python3 fixtures/check_streaming.py /path/to/iceblood
python3 fixtures/check_streaming.py /path/to/iceblood --remote
```

The test writes 50,000 unrelated tombstones into a copy of the orders checkpoint. It checks the checkpoint version, the JSON tail, and which failure wins when a duplicate path and a second protocol appear in different row groups.

### Spark interoperability

With Spark 4.1.1, Java 17 and Delta Spark 4.2.0, run the following from the repository root. The test creates temporary local tables and checks four versions against Spark, with and without Iceblood count and pruning shortcuts. It verifies that Spark actually wrote deletion vectors and V2 sidecars.

```sh
spark-submit --packages io.delta:delta-spark_4.1_2.13:4.2.0 fixtures/check_spark.py ../iceblood-scratch/iceblood
```
