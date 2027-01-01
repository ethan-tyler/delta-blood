"""Write fresh Delta tables and compare each snapshot with the integrated CLI."""

import json
import logging
import subprocess
import sys
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession


def actions(log, version, key):
    lines = (log / f"{version:020}.json").read_text().splitlines()
    return [row[key] for row in map(json.loads, lines) if key in row]


def feature(log, name):
    (protocol,) = actions(log, 0, "protocol")
    assert (protocol["minReaderVersion"], protocol["minWriterVersion"]) == (3, 7)
    assert name in protocol["readerFeatures"] and name in protocol["writerFeatures"]


def changes(spark, name, log, policy):
    v2 = policy != "classic"
    spark.conf.set("spark.databricks.delta.checkpointV2.topLevelFileFormat", policy if v2 else "json")
    spark.conf.set("spark.databricks.delta.checkpoint.partSize", "1" if v2 else "10000")
    spark.sql(f"""CREATE TABLE {name} USING DELTA TBLPROPERTIES (
        'delta.enableDeletionVectors'='true',
        'delta.checkpointPolicy'='{"v2" if v2 else "classic"}',
        'delta.checkpointInterval'='2') AS SELECT id, id AS val FROM range(0, 100, 1, 1)""")
    spark.sql(f"DELETE FROM {name} WHERE id = 1")
    spark.sql(f"UPDATE {name} SET val = -2 WHERE id = 2")
    spark.sql(f"""MERGE INTO {name} t USING (SELECT 3L AS id, -3L AS val UNION ALL SELECT 100L, 100L) s
                 ON t.id = s.id WHEN MATCHED THEN UPDATE SET *
                 WHEN NOT MATCHED THEN INSERT *""")
    feature(log, "deletionVectors")
    (original,) = actions(log, 0, "add")
    for version, op in enumerate(["DELETE", "UPDATE", "MERGE"], 1):
        (info,) = actions(log, version, "commitInfo")
        assert info["operation"] == op
        (add,) = [a for a in actions(log, version, "add") if a["path"] == original["path"]]
        assert add["deletionVector"]["cardinality"] == version, add

    if v2:
        feature(log, "v2Checkpoint")
        (manifest,) = log.glob(f"{2:020}.checkpoint.*.{policy}")
        rows = (
            map(json.loads, manifest.read_text().splitlines())
            if policy == "json"
            else pq.read_table(manifest).to_pylist()
        )
        parts = [r["sidecar"]["path"] for r in rows if r.get("sidecar")]
        assert parts and all((log / "_sidecars" / p).is_file() for p in parts), parts
    else:
        assert (log / f"{2:020}.checkpoint.parquet").is_file()
    return 3


def mapping(spark, name, log):
    spark.sql(f"""CREATE TABLE {name} USING DELTA TBLPROPERTIES (
        'delta.columnMapping.mode'='name', 'delta.enableDeletionVectors'='true')
        AS SELECT 1 AS id, 'old' AS label, 42 AS obsolete""")
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN label TO title")
    spark.sql(f"ALTER TABLE {name} DROP COLUMN obsolete")
    spark.sql(f"INSERT INTO {name} VALUES (2, 'new')")
    feature(log, "columnMapping")
    physical = []
    schemas = [["id", "label", "obsolete"], ["id", "title", "obsolete"], ["id", "title"]]
    for version, names in enumerate(schemas):
        (meta,) = actions(log, version, "metaData")
        assert meta["configuration"]["delta.columnMapping.mode"] == "name"
        fields = json.loads(meta["schemaString"])["fields"]
        assert [f["name"] for f in fields] == names
        physical.append(fields[1]["metadata"]["delta.columnMapping.physicalName"])
    assert len(set(physical)) == 1
    return 3


def partitions(spark, name, log):
    spark.sql(f"""CREATE TABLE {name} USING DELTA PARTITIONED BY (city)
        AS SELECT * FROM VALUES (1, NULL), (2, 'a/b%= ?#'), (3, 'Zürich') AS t(id, city)""")
    spark.sql(f"ALTER TABLE {name} ADD COLUMNS (note STRING)")
    spark.sql(f"INSERT INTO {name} (id, city, note) VALUES (4, 'a/b%= ?#', 'added')")
    adds = actions(log, 0, "add")
    assert {a["partitionValues"]["city"] for a in adds} == {None, "a/b%= ?#", "Zürich"}
    assert any("%" in a["path"] for a in adds)
    for version, names in enumerate([["id", "city"], ["id", "city", "note"]]):
        (meta,) = actions(log, version, "metaData")
        assert [f["name"] for f in json.loads(meta["schemaString"])["fields"]] == names
    return 2


def scalars(spark, name, log):
    spark.sql(f"""CREATE TABLE {name} USING DELTA AS SELECT
        9223372036854775806L AS big, -123 AS i, 'λ' AS txt, true AS flag, DATE '1969-12-31' AS d,
        CAST(-12.30 AS DECIMAL(8,2)) AS small_dec,
        CAST(1234567890123.456 AS DECIMAL(18,3)) AS mid_dec,
        CAST(123456789012345678901234567890.12345678 AS DECIMAL(38,8)) AS wide_dec,
        TIMESTAMP '1969-12-31 23:59:59.999999' AS instant,
        TIMESTAMP_NTZ '2024-02-29 12:34:56.123456' AS wall, X'00FF80' AS bytes_col,
        CAST(x AS FLOAT) AS f, CAST(x AS DOUBLE) AS dbl
        FROM VALUES ('NaN'), ('-0.0'), ('Infinity'), ('-Infinity'), ('1.1'), ('1.1') AS t(x)""")
    spark.sql(f"INSERT INTO {name} VALUES ({','.join(['NULL'] * 13)})")
    feature(log, "timestampNtz")
    (meta,) = actions(log, 0, "metaData")
    assert [f["type"] for f in json.loads(meta["schemaString"])["fields"]] == [
        "long",
        "integer",
        "string",
        "boolean",
        "date",
        "decimal(8,2)",
        "decimal(18,3)",
        "decimal(38,8)",
        "timestamp",
        "timestamp_ntz",
        "binary",
        "float",
        "double",
    ]
    for col in ("f", "dbl"):
        assert {"nan", "-0x0.0p+0", "inf", "-inf"} <= {
            r[0].hex() for r in spark.sql(f"SELECT {col} FROM {name} VERSION AS OF 0").collect()
        }
    return 1


def multiset(table):
    columns = []
    for col in table.columns:
        # Compare IEEE bits, including NaN payloads and signed zero. Avoid Python float equality.
        if pa.types.is_floating(col.type):
            col = col.combine_chunks().view(pa.binary(col.type.byte_width))
        columns.append(col.to_pylist())
    return Counter(zip(*columns))


def compare(expected, actual):
    assert expected.schema == actual.schema, f"Spark:\n{expected.schema}\nIceblood:\n{actual.schema}"
    assert len(expected) == len(actual), (len(expected), len(actual))
    left, right = multiset(expected), multiset(actual)
    assert left == right, f"missing {left - right}, extra {right - left}"


def negative_check():
    try:
        compare(pa.table({"v": [-0.0, -0.0]}), pa.table({"v": [-0.0, 0.0]}))
    except AssertionError:
        print("PASS changed row rejected", flush=True)
        return
    raise AssertionError("changed row accepted")


def check(binary, table, version, trust, expected):
    options = "" if version == "latest" else f", version => {version}"
    if trust:
        options += ", trust_log_stats => true"
    path = str(table).replace("'", "''")
    scan = f"delta_scan('{path}'{options})"
    cli = [binary, "--no-init", "--mode", "json"]
    count = subprocess.check_output(cli + [f"SELECT count(*) AS n FROM {scan}"], timeout=60)
    assert json.loads(count) == [{"n": len(expected)}], count
    # Parquet preserves typed output, unlike the CLI's JSON rendering of scalars.
    with TemporaryDirectory() as tmp:
        dest = Path(tmp) / "result.parquet"
        subprocess.run(
            cli + [f"COPY (SELECT * FROM {scan}) TO '{dest}'"],
            check=True,
            stdout=subprocess.DEVNULL,
            timeout=60,
        )
        compare(expected, pq.read_table(dest))


def run(binary):
    if not __debug__:
        raise RuntimeError("Assertions must be enabled")
    negative_check()
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("Delta Blood differential")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    failures = []
    logger = logging.getLogger(__name__)
    try:
        with TemporaryDirectory() as tmp:
            for case in ("classic", "json", "parquet", "mapping", "partitions", "scalars"):
                table = Path(tmp).resolve() / case
                name = f"delta.`{table}`"
                log = table / "_delta_log"
                try:
                    writer = {"mapping": mapping, "partitions": partitions, "scalars": scalars}.get(case)
                    last = writer(spark, name, log) if writer else changes(spark, name, log, case)
                    assert max(int(p.stem) for p in log.glob("*.json") if p.stem.isdigit()) == last
                    for version in [*range(last), "latest"]:
                        snapshot = name if version == "latest" else f"{name} VERSION AS OF {version}"
                        expected = spark.sql(f"SELECT * FROM {snapshot}").toArrow()
                        assert spark.sql(f"SELECT count(*) FROM {snapshot}").collect()[0][0] == len(expected)
                        for trust in (False, True):
                            label = f"{case} version={version} trust_log_stats={trust}"
                            try:
                                check(binary, table, version, trust, expected)
                                print("PASS", label, flush=True)
                            except Exception:
                                logger.exception("FAIL %s", label)
                                failures.append(label)
                except Exception:
                    logger.exception("FAIL %s", case)
                    failures.append(case)
    finally:
        spark.stop()
    if failures:
        raise SystemExit(f"Failed: {failures}")


if __name__ == "__main__":
    run(sys.argv[1])
