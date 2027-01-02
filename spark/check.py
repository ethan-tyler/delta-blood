"""Write fresh Delta tables and compare each snapshot with the integrated CLI."""

import itertools
import json
import logging
import re
import shutil
import subprocess
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "fixtures"))
from check_iceblood import query
from check_nested import required_children
from loopback_store import Store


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
        'delta.checkpointInterval'='2') AS SELECT id, id AS val FROM range(0, 100, 1, 16)""")
    spark.sql(f"DELETE FROM {name} WHERE id = 1")
    spark.sql(f"UPDATE {name} SET val = -2 WHERE id = 2")
    spark.sql(f"""MERGE INTO {name} t USING (SELECT 3L AS id, -3L AS val UNION ALL SELECT 100L, 100L) s
                 ON t.id = s.id WHEN MATCHED THEN UPDATE SET *
                 WHEN NOT MATCHED THEN INSERT *""")
    feature(log, "deletionVectors")
    originals = {a["path"] for a in actions(log, 0, "add")}
    assert len(originals) == 16
    (original,) = [a["path"] for a in actions(log, 1, "add") if a["path"] in originals]
    for version, op in enumerate(["DELETE", "UPDATE", "MERGE"], 1):
        (info,) = actions(log, version, "commitInfo")
        assert info["operation"] == op
        (add,) = [a for a in actions(log, version, "add") if a["path"] == original]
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
        live = [
            p
            for p in set(parts)
            if any(
                row["add"] is not None
                for row in pq.read_table(log / "_sidecars" / p, columns=["add"]).to_pylist()
            )
        ]
        assert len(live) >= 2, live
        print(policy, "sidecars with adds:", len(live), flush=True)
    else:
        assert (log / f"{2:020}.checkpoint.parquet").is_file()
    return 3


def projections(spark, binary, table, kind, manifest):
    spark.conf.set("spark.databricks.delta.checkpointV2.topLevelFileFormat", manifest)
    spark.conf.set("spark.databricks.delta.checkpoint.partSize", "1" if manifest == "parquet" else "10000")
    name = f"delta.`{str(table).replace('`', '``')}`"
    vectors = kind in ("dv", "both")
    v2 = kind in ("v2", "both")
    nested = kind == "nested"
    cols = ("id, named_struct('x', id + 3) as info, array(id, cast(null as bigint)) as items, "
            "map('k',id) as labels") if nested else "id"
    spark.sql(f"""CREATE TABLE {name} USING DELTA TBLPROPERTIES (
        'delta.enableDeletionVectors'='{str(vectors).lower()}',
        'delta.checkpointPolicy'='{"v2" if v2 else "classic"}',
        'delta.checkpointInterval'='2') AS SELECT {cols} FROM range(100)""")
    if vectors:
        spark.sql(f"DELETE FROM {name} WHERE id % 7 = 0")
    else:
        spark.sql(f"INSERT INTO {name} SELECT {cols} FROM range(100, 110)")
    for lo, hi in [(110, 120), (120, 125)]:
        spark.sql(f"INSERT INTO {name} SELECT {cols} FROM range({lo}, {hi})")

    log = table / "_delta_log"
    if vectors:
        feature(log, "deletionVectors")
        assert any(a.get("deletionVector") for a in actions(log, 1, "add"))
    if nested:
        (meta,) = actions(log, 0, "metaData")
        fields = json.loads(meta["schemaString"])["fields"]
        assert [f["type"]["type"] for f in fields[1:]] == ["struct", "array", "map"]
    if v2:
        feature(log, "v2Checkpoint")
        assert list(log.glob(f"{2:020}.checkpoint.*.{manifest}"))
        assert list((log / "_sidecars").glob("*.parquet"))
    else:
        assert (log / f"{2:020}.checkpoint.parquet").is_file()

    for version in range(4):
        columns = "id, info.x as x, items[0] as a, labels['k'] as b" if nested else "id"
        sql = f"SELECT {columns} FROM {name} VERSION AS OF {version} ORDER BY id"
        expected = [row.asDict() for row in spark.sql(sql).collect()]
        columns = columns.replace("items[0]", "items[1]")
        for trust, without in [(False, False), (False, True), (True, False)]:
            source = scan(table, version, trust)
            query(binary, f"SELECT {columns} FROM {source} ORDER BY id", expected, without=without)
            query(binary, f"SELECT count(*) AS n, sum(id) AS s FROM {source}",
                  [dict(n=len(expected), s=sum(row["id"] for row in expected))], without=without)
            query(binary, f"SELECT {columns} FROM {source} WHERE id >= 40 ORDER BY id LIMIT 15",
                  [row for row in expected if row["id"] >= 40][:15], without=without)
    print("PASS", kind, manifest if v2 else "classic", "36 comparisons", flush=True)


def required_nested(spark, binary, table):
    name = f"delta.`{table}`"
    log = table / "_delta_log"
    required_children(table)
    (meta,) = actions(log, 0, "metaData")
    child = json.loads(meta["schemaString"])["fields"][1]["type"]["fields"][0]
    assert child["name"] == "x" and not child["nullable"]
    assert "x" not in pq.read_schema(log.parent / "1.parquet").field("info").type.names
    cols = "id, info IS NULL AS absent, info.x AS x, info.y AS y"
    rows = spark.sql(f"SELECT {cols} FROM {name} VERSION AS OF 0 ORDER BY id").collect()
    assert [tuple(r) for r in rows] == [(1, False, 7, 8), (2, True, None, None), (3, False, None, None)]
    try:
        spark.sql(f"SELECT info.x FROM {name}").collect()
    except Exception as exc:
        assert "Required column is missing in data file" in str(exc), exc
    else:
        raise AssertionError("Spark accepted a missing required child")
    for trust in (False, True):
        query(binary, f"SELECT {cols} FROM {scan(table, 0, trust)} ORDER BY id", [r.asDict() for r in rows])
        query(binary, f"SELECT info.x FROM {scan(table, 'latest', trust)}", error="missing required nested field x")
    print("PASS required nested children, 2 answers and 2 refusals", flush=True)


def nested(spark, name, log):
    policy = log.parent.name.split("-")[1]
    v2 = policy != "classic"
    spark.conf.set("spark.databricks.delta.checkpointV2.topLevelFileFormat", policy if v2 else "json")
    spark.conf.set("spark.databricks.delta.checkpoint.partSize", "1" if v2 else "10000")
    cols = """id, IF(id = 1, NULL, named_struct('x', IF(id = 2, NULL, id + 3))) AS info,
        CASE id WHEN 1 THEN NULL WHEN 2 THEN array() ELSE array(id, CAST(NULL AS BIGINT)) END AS items,
        map('k',id, 'missing', CAST(NULL AS BIGINT)) AS labels,
        array(named_struct('x',id), NULL) AS records,
        map(id, named_struct('y', array(id)), -1L, NULL) AS lookup"""
    spark.sql(f"""CREATE TABLE {name} USING DELTA TBLPROPERTIES (
        'delta.enableDeletionVectors'='true',
        'delta.checkpointPolicy'='{"v2" if v2 else "classic"}',
        'delta.checkpointInterval'='2') AS SELECT {cols} FROM range(100)""")
    spark.sql(f"DELETE FROM {name} WHERE id % 7 = 0")
    spark.sql(f"ALTER TABLE {name} ADD COLUMNS (info.later STRING)")
    evolved = cols.replace("id + 3)", "id + 3), 'later', 'added'")
    spark.sql(f"INSERT INTO {name} SELECT {evolved} FROM range(110, 125)")
    feature(log, "deletionVectors")
    assert sum(a["deletionVector"]["cardinality"] for a in actions(log, 1, "add")) == 15
    for version, names in [(0, ["x"]), (2, ["x", "later"])]:
        (meta,) = actions(log, version, "metaData")
        fields = json.loads(meta["schemaString"])["fields"]
        assert [f["name"] for f in fields[1]["type"]["fields"]] == names
        assert [f["type"]["type"] for f in fields[1:]] == ["struct", "array", "map", "array", "map"]
    if v2:
        feature(log, "v2Checkpoint")
        assert list(log.glob(f"{2:020}.checkpoint.*.{policy}"))
        assert list((log / "_sidecars").glob("*.parquet"))
    else:
        assert (log / f"{2:020}.checkpoint.parquet").is_file()
    return 3


def mapping(spark, name, log):
    spark.sql(f"""CREATE TABLE {name} USING DELTA TBLPROPERTIES (
        'delta.columnMapping.mode'='name', 'delta.enableDeletionVectors'='true')
        AS SELECT 1 AS id, 'old' AS label, 42 AS obsolete""")
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN label TO title")
    spark.sql(f"ALTER TABLE {name} DROP COLUMN obsolete")
    spark.sql(f"ALTER TABLE {name} ADD COLUMNS (obsolete INT)")
    spark.sql(f"INSERT INTO {name} VALUES (2, 'new', 99)")
    feature(log, "columnMapping")
    physical = []
    obsolete = []
    schemas = [
        ["id", "label", "obsolete"],
        ["id", "title", "obsolete"],
        ["id", "title"],
        ["id", "title", "obsolete"],
    ]
    for version, names in enumerate(schemas):
        (meta,) = actions(log, version, "metaData")
        assert meta["configuration"]["delta.columnMapping.mode"] == "name"
        fields = json.loads(meta["schemaString"])["fields"]
        assert [f["name"] for f in fields] == names
        physical.append(fields[1]["metadata"]["delta.columnMapping.physicalName"])
        if version in (0, 3):
            obsolete.append(fields[2]["metadata"]["delta.columnMapping.physicalName"])
    assert len(set(physical)) == 1 and obsolete[0] != obsolete[1]
    return 4


def partitions(spark, name, log):
    keys = ["city", "big", "i", "flag", "d"]
    spark.sql(f"""CREATE TABLE {name} USING DELTA PARTITIONED BY (city, big, i, flag, d)
        AS SELECT * FROM VALUES (1, NULL, NULL, NULL, NULL, NULL),
        (2, 'a/b%= ?#', 4294967296L, -1, true, DATE '1969-12-31'),
        (3, 'Zürich', -1L, 0, false, DATE '2024-02-29') AS t(id, city, big, i, flag, d)""")
    spark.sql(f"ALTER TABLE {name} ADD COLUMNS (note STRING)")
    spark.sql(f"""INSERT INTO {name} (id, city, big, i, flag, d, note)
        VALUES (4, 'a/b%= ?#', 4294967296L, -1, true, DATE '1969-12-31', 'added')""")
    adds = actions(log, 0, "add")
    assert {tuple(a["partitionValues"][k] for k in keys) for a in adds} == {
        (None,) * 5,
        ("a/b%= ?#", "4294967296", "-1", "true", "1969-12-31"),
        ("Zürich", "-1", "0", "false", "2024-02-29"),
    }
    assert any("%" in a["path"] for a in adds)
    for version, names in enumerate([["id", *keys], ["id", *keys, "note"]]):
        (meta,) = actions(log, version, "metaData")
        assert meta["partitionColumns"] == keys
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
    spark.sql(f"""INSERT INTO {name} VALUES
        (-9223372036854775808L, -2147483648, '', false, DATE '0001-01-01',
         -999999.99, -999999999999999.999, -999999999999999999999999999999.99999999,
         TIMESTAMP '0001-01-01 00:00:00', TIMESTAMP_NTZ '0001-01-01 00:00:00',
         X'', -3.4028235E38, -1.7976931348623157E308),
        (9223372036854775807L, 2147483647, 'max', true, DATE '9999-12-31',
         999999.99, 999999999999999.999, 999999999999999999999999999999.99999999,
         TIMESTAMP '9999-12-31 23:59:59.999999', TIMESTAMP_NTZ '9999-12-31 23:59:59.999999',
         X'FF', 3.4028235E38, 1.7976931348623157E308)""")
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
    extremes = spark.sql(f"SELECT big, i, f, dbl FROM {name} WHERE i <> -123 ORDER BY i").collect()
    assert [(r.big, r.i) for r in extremes] == [(-(2**63), -(2**31)), (2**63 - 1, 2**31 - 1)]
    max_float = float.fromhex("0x1.fffffep127")
    assert [r.f for r in extremes] == [-max_float, max_float]
    assert [r.dbl for r in extremes] == [-sys.float_info.max, sys.float_info.max]
    for col in ("f", "dbl"):
        assert {"nan", "-0x0.0p+0", "inf", "-inf"} <= {
            r[0].hex() for r in spark.sql(f"SELECT {col} FROM {name} VERSION AS OF 0").collect()
        }
    return 2


def required(spark, name, log):
    spark.sql(f"CREATE TABLE {name} (id BIGINT NOT NULL, label STRING) USING DELTA")
    spark.sql(f"INSERT INTO {name} VALUES (1, NULL), (2, 'two')")
    (meta,) = actions(log, 0, "metaData")
    fields = json.loads(meta["schemaString"])["fields"]
    assert [(f["name"], f["type"], f["nullable"]) for f in fields] == [
        ("id", "long", False),
        ("label", "string", True),
    ]
    return 1


def vacuum(spark, name, log):
    spark.conf.set("spark.databricks.delta.checkpoint.partSize", "10000")
    spark.sql(f"""CREATE TABLE {name} USING DELTA TBLPROPERTIES (
        'delta.feature.vacuumProtocolCheck'='supported', 'delta.checkpointInterval'='2')
        AS SELECT id, CAST(id AS STRING) AS label FROM range(0, 20, 1, 2)""")
    spark.sql(f"INSERT INTO {name} VALUES (20, NULL), (21, 'added')")
    spark.sql(f"DELETE FROM {name} WHERE id % 5 = 0")
    spark.sql(f"INSERT INTO {name} VALUES (22, 'last')")
    feature(log, "vacuumProtocolCheck")
    rows = pq.read_table(log / f"{2:020}.checkpoint.parquet", columns=["protocol"]).to_pylist()
    (protocol,) = [r["protocol"] for r in rows if r["protocol"]]
    assert "vacuumProtocolCheck" in protocol["readerFeatures"]
    assert "vacuumProtocolCheck" in protocol["writerFeatures"]
    return 3


def dense(spark, name, log):
    spark.sql(f"""CREATE TABLE {name} USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='true')
                  AS SELECT id FROM range(0, 16384, 1, 1)""")
    spark.sql(f"DELETE FROM {name} WHERE id % 4 <> 0")
    feature(log, "deletionVectors")
    (original,) = actions(log, 0, "add")
    (add,) = actions(log, 1, "add")
    assert add["path"] == original["path"] and add["deletionVector"]["cardinality"] == 12288
    footer = pq.read_metadata(log.parent / add["path"])
    assert footer.num_row_groups >= 3 and footer.num_rows == 16384, footer
    print("Dense DV row groups:", footer.num_row_groups, flush=True)
    return 1


FILTERS = ("big <= 2", "i >= 3", "d = DATE '1970-01-06'", "big IS NULL", "i IS NULL", "d IS NULL")


def pruning(spark, name, log):
    spark.sql(f"""CREATE TABLE {name} USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='false')
        AS SELECT k AS big, CAST(k AS INT) AS i, date_add(DATE '1970-01-01', CAST(k AS INT)) AS d
        FROM (SELECT IF(id < 6, id, NULL) AS k FROM range(0, 9, 1, 3))""")
    adds = actions(log, 0, "add")
    assert len(adds) == 3 and all(not a.get("deletionVector") for a in adds)
    stats = [json.loads(a["stats"]) for a in adds]
    assert all(s["numRecords"] == 3 for s in stats)
    for key, bounds in [
        ("big", [(0, 2), (3, 5)]),
        ("i", [(0, 2), (3, 5)]),
        ("d", [("1970-01-01", "1970-01-03"), ("1970-01-04", "1970-01-06")]),
    ]:
        assert sorted(s["nullCount"][key] for s in stats) == [0, 0, 3]
        assert (
            sorted((s["minValues"][key], s["maxValues"][key]) for s in stats if not s["nullCount"][key])
            == bounds
        )
    return 0


def plain(col):
    """Dates as days since 1970, as Python has none before year 1."""
    return col.cast(pa.int32()) if col.type == pa.date32() else col


def multiset(table):
    columns = []
    for col in table.columns:
        # Compare the exported bits, including signed zero, infinities and NaN-ness.
        # COPY can canonicalize double NaN 7ff8000000000abc to 7ff8000000000000,
        # so the original stored payload cannot be established through this interface.
        if pa.types.is_floating(col.type):
            col = col.combine_chunks().view(pa.binary(col.type.byte_width))
        values = plain(col).to_pylist()
        if pa.types.is_nested(col.type):
            values = [json.dumps(v) for v in values]
        columns.append(values)
    return Counter(zip(*columns))


def compare(expected, actual):
    assert expected.schema == actual.schema, f"Spark:\n{expected.schema}\nIceblood:\n{actual.schema}"
    assert len(expected) == len(actual), (len(expected), len(actual))
    left, right = multiset(expected), multiset(actual)
    assert left == right, f"missing {left - right}, extra {right - left}"


def scan(table, version, trust):
    options = "" if version == "latest" else f", version => {version}"
    if trust:
        options += ", trust_log_stats => true"
    path = str(table).replace("'", "''")
    return f"delta_scan('{path}'{options})"


def check(binary, table, version, trust, where, expected):
    source = scan(table, version, trust) + where
    cli = [binary, "--no-init", "--mode", "json"]
    count = subprocess.check_output(cli + [f"SELECT count(*) AS n FROM {source}"], timeout=60)
    assert json.loads(count) == [{"n": len(expected)}], count
    with TemporaryDirectory() as tmp:
        dest = Path(tmp) / "result.parquet"
        subprocess.run(
            cli + [f"COPY (SELECT * FROM {source}) TO '{dest}'"],
            check=True,
            stdout=subprocess.DEVNULL,
            timeout=60,
        )
        actual = pq.read_table(dest)
        if table.name == "required":
            # COPY, DESCRIBE and information_schema all expose this NOT NULL id as nullable.
            # Check the declaration in the Delta metadata and Spark schema, and the values here.
            field = expected.schema.field(0)
            assert field == pa.field("id", pa.int64(), nullable=False)
            assert actual["id"].null_count == 0
            if actual.schema.field(0).nullable:
                expected = expected.set_column(0, field.with_nullable(True), expected.column(0))
        compare(expected, actual)


def verify(binary, table, version, where, expected, failures):
    for trust in (False, True):
        label = f"{table.name} version={version} trust_log_stats={trust}{where}"
        try:
            check(binary, table, version, trust, where, expected)
            print("PASS", label, flush=True)
        except Exception:
            logging.getLogger(__name__).exception("FAIL %s", label)
            failures.append(label)


def finish(failures):
    if failures:
        raise SystemExit(f"Failed: {failures}")


def changed_row(binary, table, expected):
    # Run the same CLI checks and failure reporting in a child so we can assert its exit status.
    values = expected["dbl"].to_pylist()
    (index,) = [i for i, v in enumerate(values) if v.hex() == "-0x0.0p+0"]
    values[index] = 0.0
    altered = expected.set_column(
        expected.schema.get_field_index("dbl"), expected.schema.field("dbl"), [pa.array(values)]
    )
    pq.write_table(altered, table.parent / "altered.parquet")
    result = subprocess.run(
        [sys.executable, __file__, binary, "--changed-row", table],
        check=False,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 1 and result.stderr.count("AssertionError: missing ") == 2, result.stderr
    assert (
        "Failed: ['scalars version=0 trust_log_stats=False', 'scalars version=0 trust_log_stats=True']"
        in result.stderr
    ), result.stderr
    print("PASS changed signed zero rejected in both modes, exit 1", flush=True)


def require_checkpoint(binary, table):
    log = table / "_delta_log"
    for v in (0, 1):
        (log / f"{v:020}.json").unlink()
    assert (log / f"{2:020}.json").is_file()
    (checkpoint,) = log.glob(f"{2:020}.checkpoint.*")
    hidden = checkpoint.rename(table.parent / "hidden")
    try:
        sql = f"SELECT count(*) FROM {scan(table, 'latest', False)}"
        result = subprocess.run(
            [binary, "--no-init", "--mode", "json", sql],
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 1 and not result.stdout, result
        assert "missing commit 0 for version 3" in result.stderr, result.stderr
        print("PASS hidden checkpoint rejected:", table.name, flush=True)
    finally:
        hidden.rename(checkpoint)


def check_v2_counts(binary, table, expected):
    # Spark 4.2 writes no count tags. Exercise newer tags on the same DV sidecars
    # after comparing the untouched checkpoint, with the early commits still absent.
    log = table / "_delta_log"
    (manifest,) = log.glob(f"{2:020}.checkpoint.*.json")
    original = manifest.read_text()
    rows = [json.loads(line) for line in original.splitlines()]
    (metadata,) = [r["checkpointMetadata"] for r in rows if r.get("checkpointMetadata")]
    assert not metadata.get("tags")
    parts = [r["sidecar"] for r in rows if r.get("sidecar")]
    files = [row for part in parts for row in pq.read_table(log / "_sidecars" / part["path"]).to_pylist()]
    counts = {
        "sidecarNumActions": len(files),
        "sidecarSizeInBytes": sum(part["sizeInBytes"] for part in parts),
        "numOfAddFiles": sum(row.get("add") is not None for row in files),
    }
    assert counts["sidecarNumActions"] > counts["numOfAddFiles"] > 0

    def write(values):
        metadata["tags"] = {k: str(v) for k, v in values.items()}
        manifest.write_text("".join(json.dumps(row) + "\n" for row in rows))

    try:
        write(counts)
        check(binary, table, 2, False, "", expected)
        for key, actual in counts.items():
            write({**counts, key: actual + 1})
            query(binary, f"SELECT count(*) FROM {scan(table, 2, False)}",
                  error=f"{key} recorded {actual + 1}, actual {actual}")
        print("PASS V2 counts on Spark sidecars", flush=True)
    finally:
        manifest.write_text(original)


def exercise(spark, binary, table, writer, failures):
    name = f"delta.`{table}`"
    log = table / "_delta_log"
    last = writer(spark, name, log) if writer else changes(spark, name, log, table.name)
    assert max(int(p.stem) for p in log.glob("*.json") if p.stem.isdigit()) == last
    # Materialize all Spark answers before making the checkpoint indispensable.
    answers = []
    predicates = ("", *FILTERS) if writer is pruning else ("",)
    for version in [*range(last), "latest"]:
        snapshot = name if version == "latest" else f"{name} VERSION AS OF {version}"
        for predicate in predicates:
            where = f" WHERE {predicate}" if predicate else ""
            expected = spark.sql(f"SELECT * FROM {snapshot}{where}").toArrow()
            assert spark.sql(f"SELECT count(*) FROM {snapshot}{where}").collect()[0][0] == len(expected)
            if predicate:
                assert len(expected) == (1 if predicate.startswith("d =") else 3)
            answers.append((version, where, expected))
    for version, where, expected in answers:
        if writer in (None, nested) and version == 2:
            require_checkpoint(binary, table)
        verify(binary, table, version, where, expected, failures)
        if writer is None and table.name == "json" and version == 2:
            check_v2_counts(binary, table, expected)
        if writer is vacuum and version == 1:
            # From here on, no JSON history can stand in for the checkpoint with the feature.
            require_checkpoint(binary, table)
        if writer is scalars and version == 0:
            changed_row(binary, table, expected)


def refuse_coordinator(binary, table, version):
    for trust in (False, True):
        sql = f"SELECT count(*) FROM {scan(table, version, trust)}"
        result = subprocess.run(
            [binary, "--no-init", "--mode", "json", sql],
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 1 and not result.stdout, result
        assert "a Delta table with a commit coordinator" in result.stderr, result.stderr
        print(f"PASS {table.name} version={version} trust_log_stats={trust} refused", flush=True)


def in_memory_coordinator(spark, tmp):
    """Register the coordinator that Delta Spark ships for tests. It publishes every tenth commit."""
    jvm = spark._jvm
    package = jvm.org.apache.spark.sql.delta.coordinatedcommits
    builder = package.InMemoryCommitCoordinatorBuilder(10)
    # The registry also constructs Delta's DynamoDB coordinator, whose signatures name one class of an AWS SDK that
    # Delta leaves to its users. An empty stand-in lets that class load. Nothing here calls it.
    source = tmp / "AmazonDynamoDB.java"
    source.write_text("package com.amazonaws.services.dynamodbv2; public interface AmazonDynamoDB {}")
    classes = tmp / "classes"
    javac = Path(jvm.java.lang.System.getProperty("java.home")) / "bin" / "javac"
    subprocess.run([javac, "-d", classes, source], check=True, timeout=60)
    builder.getClass().getClassLoader().addURL(jvm.java.io.File(str(classes)).toURI().toURL())
    package.CommitCoordinatorProvider.registerBuilder(builder)


def coordinated(spark, binary, table, failures):
    """A table before, under and after a commit coordinator."""
    name = f"delta.`{table}`"
    log = table / "_delta_log"
    feature_name = "coordinatedCommits-preview"
    prefix = "delta.coordinatedCommits."
    in_memory_coordinator(spark, table.parent)

    def published():
        return sorted(int(p.stem) for p in log.glob("*.json") if p.stem.isdigit())

    def verify_version(version):
        snapshot = name if version == "latest" else f"{name} VERSION AS OF {version}"
        verify(binary, table, version, "", spark.sql(f"SELECT * FROM {snapshot}").toArrow(), failures)

    spark.sql(f"CREATE TABLE {name} USING DELTA AS SELECT 1L AS id, 'before' AS label")
    spark.sql(f"""ALTER TABLE {name} SET TBLPROPERTIES (
        '{prefix}commitCoordinator-preview'='in-memory', '{prefix}commitCoordinatorConf-preview'='{{}}')""")
    spark.sql(f"INSERT INTO {name} VALUES (2, 'under')")
    (protocol,) = actions(log, 1, "protocol")
    (meta,) = actions(log, 1, "metaData")
    assert feature_name in protocol["writerFeatures"] and feature_name not in protocol["readerFeatures"]
    assert "vacuumProtocolCheck" in protocol["readerFeatures"]
    assert meta["configuration"][f"{prefix}commitCoordinator-preview"] == "in-memory"
    # Spark sees the commit that only the coordinator knows. The log alone would give a stale answer.
    assert published() == [0, 1] and list(log.glob(f"_staged_commits/{2:020}.*.json"))
    assert spark.sql(f"SELECT count(*) FROM {name}").collect()[0][0] == 2
    for version in (1, "latest"):
        refuse_coordinator(binary, table, version)
    verify_version(0)

    spark.sql(f"ALTER TABLE {name} DROP FEATURE '{feature_name}'")
    spark.sql(f"INSERT INTO {name} VALUES (3, 'after')")
    # The first commit removes the properties and the second one the feature.
    assert published() == [0, 1, 2, 3, 4, 5]
    (meta,) = actions(log, 3, "metaData")
    assert not [key for key in meta["configuration"] if key.startswith(prefix)]
    assert not actions(log, 3, "protocol")
    (protocol,) = actions(log, 4, "protocol")
    assert feature_name not in protocol["writerFeatures"]
    for version in (1, 2, 3):
        refuse_coordinator(binary, table, version)
    for version in (0, 4, "latest"):
        verify_version(version)


OLD_CALENDAR = "Spark's old calendar"
DATETIME_MODE = "spark.sql.parquet.datetimeRebaseModeInWrite"
VERSION_KEY = b"org.apache.spark.version"
LEGACY_KEY = b"org.apache.spark.legacyDateTime"


def data_files(table):
    return sorted(table.glob("part-*.parquet"))


def write_moments(spark, table, mode, rows, zone="UTC", properties=""):
    """One file per write, so that what a query reads of it is up to its columns alone."""
    spark.conf.set(DATETIME_MODE, mode)
    spark.conf.set("spark.sql.session.timeZone", zone)
    try:
        spark.sql(f"CREATE TABLE delta.`{table}` USING DELTA {properties} AS SELECT /*+ COALESCE(1) */ {rows}")
    finally:
        spark.conf.set(DATETIME_MODE, "CORRECTED")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
    for path in data_files(table):
        keys = pq.read_metadata(path).metadata
        assert keys[VERSION_KEY] == b"4.1.1" and (LEGACY_KEY in keys) == (mode == "LEGACY"), keys


def edit_footers(table, old, new):
    """Change a footer in place, as no Spark before 3.0 is at hand. The lengths in it stay right."""
    assert len(old) == len(new)
    for path in data_files(table):
        data = path.read_bytes()
        assert data.count(old) == 1, (path, old)
        path.write_bytes(data.replace(old, new))
        path.with_name(f".{path.name}.crc").unlink(missing_ok=True)


def rewrite_footers(spark, table, change):
    """Have `change` make another footer of each, maybe of another length. It is the last part of a file, so nothing else moves."""
    (path,) = data_files(table)
    data = path.read_bytes()
    start = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    footer = change(data[start:-8])
    assert footer != data[start:-8]
    path.write_bytes(data[:start] + footer + len(footer).to_bytes(4, "little") + b"PAR1")
    path.with_name(f".{path.name}.crc").unlink(missing_ok=True)
    rewrite_adds(spark, table, lambda add: [{**add, "size": path.stat().st_size}])


def varint(n):
    out = b""
    while n > 127:
        out, n = out + bytes([n & 127 | 128]), n >> 7
    return out + bytes([n])


def pair(key, value, form="usual"):
    """A Thrift KeyValue. Field headers have the step from the field before, or 0 and then the field's id as a zigzag number."""
    k, v = varint(len(key)) + key, varint(len(value)) + value
    return {"usual": b"\x18" + k + b"\x18" + v, "value first": b"\x28" + v + b"\x08\x02" + k, "ids": b"\x08\x02" + k + b"\x08\x04" + v}[form] + b"\x00"


def again(entry, field, text):
    """A KeyValue with one more key (field 1) or value (field 2)."""
    return entry[:-1] + b"\x08" + varint(2 * field) + varint(len(text)) + text + b"\x00"


def replaced(footer, old, new):
    assert footer.count(old) == 1, old
    return footer.replace(old, new)


def made_by_spark_2(table, legacy=False):
    # A compact Thrift string: field 2, five bytes.
    edit_footers(table, VERSION_KEY + b"\x18\x054.1.1", VERSION_KEY + b"\x18\x052.4.8")
    if legacy:
        edit_footers(table, LEGACY_KEY, LEGACY_KEY[:-1] + b"_")


def rewrite_adds(spark, table, changed):
    """Replace the files of a table of one commit by those that `changed` makes of the action of the first."""
    (commit,) = (table / "_delta_log").glob("*0.json")
    rows = [json.loads(line) for line in commit.read_text().splitlines()]
    add = next(row["add"] for row in rows if "add" in row)
    rows = [row for row in rows if "add" not in row] + [{"add": new} for new in changed(add)]
    commit.write_text("".join(json.dumps(row) + "\n" for row in rows))
    for path in [commit.with_name(f".{commit.name}.crc"), *commit.parent.glob("*.crc")]:
        path.unlink(missing_ok=True)
    # Spark has the table as it was written.
    spark._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()


def rows_of(binary, sql, setup=""):
    with TemporaryDirectory() as tmp:
        dest = Path(tmp) / "result.parquet"
        command = [binary, "--no-init", "--mode", "json", f"{setup}COPY ({sql}) TO '{dest}'"]
        subprocess.run(command, check=True, capture_output=True, text=True, timeout=60)
        return pq.read_table(dest)


class Moments:
    """Queries of one table that have to be as in Spark, or refused. Each gives its own failure."""

    failed = []

    def __init__(self, spark, binary, table, version="latest"):
        self.spark, self.binary, self.table, self.version = spark, binary, table, version

    def sources(self, sql, trusts=(False, True)):
        # Spark's own subscripts count from 0 and fail on an empty list.
        sql = re.sub(r"get\((.+?), 0\)", r"\1[1]", sql)
        # Iceblood takes a literal without a zone for a wall time.
        sql = sql.replace("TIMESTAMP_NTZ'", "TIMESTAMP'")
        return [sql.replace("FROM t", f"FROM {scan(self.table, self.version, trust)} t") for trust in trusts]

    def each(self, queries, run, trusts=(False, True)):
        past = "" if self.version == "latest" else f" VERSION AS OF {self.version}"
        answers = [self.spark.sql(q.replace("FROM t", f"FROM delta.`{self.table}`{past} t")).toArrow() for q in queries]
        jobs = [(mine, answer) for q, answer in zip(queries, answers) for mine in self.sources(q, trusts)]

        def attempt(job):
            try:
                run(*job)
            except Exception as exc:
                self.failed.append(f"{self.table.name}: {job[0]}\n{exc}")

        with ThreadPoolExecutor(4) as pool:
            list(pool.map(attempt, jobs))

    @classmethod
    def attempt(cls, table, run, *args, **options):
        """A check of its own, which Spark has no answer for."""
        try:
            run(*args, **options)
        except Exception as exc:
            cls.failed.append(f"{table.name}: {exc}")

    def same(self, *queries, trusts=(False, True)):
        def run(sql, expected):
            found = rows_of(self.binary, sql)
            left, right = multiset(expected), multiset(found)
            assert left == right, f"missing {left - right}, extra {right - left}"
            if "ORDER BY" in sql:
                assert all(plain(a).equals(plain(b)) for a, b in zip(expected.columns, found.columns)), "another order"

        self.each(queries, run, trusts)

    def refused(self, *queries, column="", trusts=(False, True)):
        def run(sql, _):
            for without in (False, True):
                query(self.binary, sql, error=f"column {column}: may hold " if column else OLD_CALENDAR, without=without)

        self.each(queries, run, trusts)

    def unread(self, why, *queries, trusts=(False, True)):
        """Refused for one value, and by the name of its column."""

        def run(sql, _):
            for without in (False, True):
                query(self.binary, sql, error=why, without=without)

        self.each(queries, run, trusts)


OTHERS = ("SELECT count(*) AS n FROM t", "SELECT id FROM t", "SELECT id, n FROM t", "SELECT sum(id) AS s FROM t WHERE id >= 1")
OF_DATE = (
    "SELECT d FROM t", "SELECT id FROM t WHERE d = DATE'1500-01-01'",
    "SELECT count(*) AS n FROM t WHERE d = DATE'1500-01-01'",
    "SELECT min(d) AS v FROM t", "SELECT max(d) AS v FROM t", "SELECT d, count(*) AS n FROM t GROUP BY d",
    # No value is in this range.
    "SELECT count(*) AS n FROM t WHERE d > DATE'2200-01-01'",
    "SELECT d FROM t ORDER BY d NULLS LAST LIMIT 1", "SELECT t.id FROM t JOIN (SELECT DATE'1500-01-01' AS k) x ON t.d = x.k",
)
OF_TIME = (
    "SELECT * FROM t", "SELECT t.t AS v FROM t", "SELECT id FROM t WHERE t.t = TIMESTAMP'1500-01-01 00:00:00+00:00'",
    "SELECT min(t.t) AS v FROM t", "SELECT max(t.t) AS v FROM t",
)
NESTED_OTHERS = ("SELECT count(*) AS n FROM t", "SELECT id FROM t", "SELECT s.x AS v FROM t", "SELECT s.n AS v FROM t")
NESTED_OF = {
    "s.d": ("SELECT s.d AS v FROM t", "SELECT id FROM t WHERE s.d = DATE'1500-01-01'"),
    "s.t": ("SELECT s.t AS v FROM t", "SELECT max(s.t) AS v FROM t"),
    "l.element": ("SELECT get(l, 0) AS v FROM t",),
    "m.key": ("SELECT get(map_keys(m), 0) AS v FROM t",),
    "a.at": ("SELECT get(a, 0).at AS v FROM t",),
}
MODERN = ("DATE'1582-10-15'", "TIMESTAMP'1900-01-01 00:00:00+00:00'")
OLD = ("DATE'1500-01-01'", "TIMESTAMP'1500-01-01 00:00:00+00:00'")


def flat_moments(d, t):
    return f"""id, IF(id = 2, NULL, {d}) AS d, IF(id = 2, NULL, {t}) AS t, TIMESTAMP_NTZ'1500-01-01 00:00:00' AS n
        FROM range(0, 4, 1, 1)"""


def nested_moments(d, t):
    return f"""id, IF(id = 1, NULL, named_struct('x', id, 'd', {d}, 't', {t}, 'n', TIMESTAMP_NTZ'1500-01-01 00:00:00')) AS s,
        IF(id = 2, array(), array({d}, NULL)) AS l, map({d}, id) AS m, array(named_struct('at', {t})) AS a
        FROM range(0, 4, 1, 1)"""


MAPPED = "TBLPROPERTIES ('delta.columnMapping.mode'='name')"


def legacy_writes(spark, binary, tmp):
    """Both write modes, with old values and with the first ones that are safe."""
    for layout in ("flat", "mapped", "nested"):
        for mode in ("LEGACY", "CORRECTED"):
            for age, values in (("old", OLD), ("modern", MODERN)):
                table = tmp / f"{layout}-{mode}-{age}"
                rows = nested_moments(*values) if layout == "nested" else flat_moments(*values)
                write_moments(spark, table, mode, rows, properties=MAPPED if layout == "mapped" else "")
                t = Moments(spark, binary, table)
                if layout == "nested":
                    t.same(*NESTED_OTHERS)
                    for column, queries in NESTED_OF.items():
                        t.unread(OLD_INSTANT, *queries) if (mode, age) == ("LEGACY", "old") and column in ("s.t", "a.at") else t.same(*queries)
                else:
                    # No old time is this late.
                    t.same(*OTHERS, "SELECT count(*) AS n FROM t WHERE t.t > TIMESTAMP'2200-01-01 00:00:00+00:00'")
                    for column, queries in (("d", OF_DATE), ("t", OF_TIME)):
                        t.unread(f"column t{OLD_INSTANT}", *queries) if (mode, age, column) == ("LEGACY", "old", "t") else t.same(*queries)
    # One day and one microsecond earlier. The day before in the old calendar is 1582-10-04.
    for name, values in (("day", ("DATE'1582-10-04'", MODERN[1])), ("micro", (MODERN[0], "TIMESTAMP'1899-12-31 23:59:59.999999+00:00'"))):
        table = tmp / f"edge-{name}"
        write_moments(spark, table, "LEGACY", flat_moments(*values))
        t = Moments(spark, binary, table)
        t.same("SELECT d FROM t")
        t.same("SELECT t.t AS v FROM t") if name == "day" else t.unread(f"column t{OLD_INSTANT}", "SELECT t.t AS v FROM t")
    # The zone of the writer shifts times after 1582, too.
    table = tmp / "los-angeles"
    write_moments(spark, table, "LEGACY", "1L AS id, TIMESTAMP'1850-01-01 00:00:00' AS t", zone="America/Los_Angeles")
    t = Moments(spark, binary, table)
    t.same("SELECT id FROM t")
    t.unread(f"column t{OLD_INSTANT}", "SELECT t.t AS v FROM t")
    # Partition values come from the log.
    table = tmp / "partitioned"
    spark.conf.set(DATETIME_MODE, "LEGACY")
    spark.sql(f"CREATE TABLE delta.`{table}` USING DELTA PARTITIONED BY (d) AS SELECT id, {OLD[0]} AS d FROM range(3)")
    spark.conf.set(DATETIME_MODE, "CORRECTED")
    Moments(spark, binary, table).same("SELECT * FROM t", "SELECT id FROM t WHERE d = DATE'1500-01-01'")


def spark_2_footers(spark, binary, tmp):
    """Footers of Spark 2.4, which have a version and no other key."""
    for layout, moments in (("flat", flat_moments), ("nested", nested_moments)):
        d, t = ("d", "t.t") if layout == "flat" else ("s.d", "s.t")
        for name, mode, values in (("placeholder", "LEGACY", ("DATE'0001-01-01'", "TIMESTAMP'0001-01-01 00:00:00+00:00'")), ("modern", "LEGACY", MODERN)):
            table = tmp / f"spark2-{layout}-{name}"
            write_moments(spark, table, mode, moments(*values))
            made_by_spark_2(table, legacy=True)
            q = Moments(spark, binary, table)
            q.same("SELECT count(*) AS n FROM t", "SELECT id FROM t")
            q.same(f"SELECT {d} AS v FROM t", f"SELECT id FROM t WHERE {d} = DATE'0001-01-01'")
            (q.same if name == "modern" else q.refused)(f"SELECT {t} AS v FROM t")


def group_statistics(spark, binary, tmp):
    """Every row group counts, whether or not a filter leaves it, and only those without values need no minimum."""
    size = 16384
    for name, old, mode in (("nulls", "NULL", "LEGACY"), ("pruned", OLD[0], "LEGACY"), ("corrected", OLD[0], "CORRECTED")):
        table = tmp / f"groups-{name}"
        write_moments(spark, table, mode, f"id, IF(id < 9000, {old}, date_add(DATE'2020-01-01', CAST(id % 900 AS INT))) AS d FROM range(0, {size}, 1, 1)")
        (path,) = data_files(table)
        footer = pq.read_metadata(path)
        chunks = [footer.row_group(g).column(1) for g in range(footer.num_row_groups)]
        assert len(chunks) >= 3, footer
        if name == "nulls":
            assert any(c.statistics.null_count == c.num_values for c in chunks)
        t = Moments(spark, binary, table)
        last = f"id >= {size - 100}"
        t.same("SELECT id FROM t", f"SELECT id FROM t WHERE {last}")
        t.same("SELECT d FROM t", f"SELECT d FROM t WHERE {last}", f"SELECT id FROM t WHERE {last} AND d > DATE'2020-01-01'", "SELECT id FROM t WHERE d = DATE'2020-02-01'")
    # Statistics that are missing or say that they aren't exact. Spark needs none.
    for kind, mode in ((k, m) for k in ("missing", "inexact") for m in ("LEGACY", "CORRECTED")):
        table = tmp / f"statistics-{kind}-{mode}"
        write_moments(spark, table, mode, flat_moments(*MODERN))
        (path,) = data_files(table)
        keys = {k: v for k, v in pq.read_metadata(path).metadata.items() if k.startswith(b"org.apache.spark.")}
        data = pq.read_table(path).replace_schema_metadata(keys)
        pq.write_table(data, path, write_statistics=kind == "inexact", coerce_timestamps="us")
        if kind == "inexact":
            # The last fields of statistics, is_max_value_exact and is_min_value_exact, become false in the footer and in page headers.
            content = path.read_bytes()
            assert content.count(b"\x11\x11\x00") == 2 * len(data.schema)
            path.write_bytes(content.replace(b"\x11\x11\x00", b"\x12\x12\x00"))
        path.with_name(f".{path.name}.crc").unlink()
        rewrite_adds(spark, table, lambda add: [{**add, "size": path.stat().st_size}])
        footer = pq.read_metadata(path)
        found = footer.row_group(0).column(1).statistics
        assert (found is None) == (kind == "missing") and (LEGACY_KEY in footer.metadata) == (mode == "LEGACY")
        t = Moments(spark, binary, table)
        t.same("SELECT id FROM t", "SELECT count(*) AS n FROM t")
        t.same("SELECT d FROM t", "SELECT id FROM t WHERE d = DATE'1582-10-15'")
        t.same("SELECT t.t AS v FROM t")


def crafted_footers(spark, binary, tmp):
    """Valid footers that no Spark writes, and contradictory ones."""
    version, old_version, legacy = pair(VERSION_KEY, b"4.1.1"), pair(VERSION_KEY, b"2.4.8"), pair(LEGACY_KEY, b"")
    row_metadata = b"org.apache.spark.sql.parquet.row.metadata"

    def doubled(footer):
        # Another version in place of a pair that Spark can do without.
        at = footer.index(pair(row_metadata, b"")[:-2])
        schema = footer[footer.index(b"{", at):footer.index(b"}]}", at) + 3]
        return replaced(footer, pair(row_metadata, schema), old_version)

    cases = {
        **{f"version-{form}": ("CORRECTED", lambda f, form=form: replaced(f, version, pair(VERSION_KEY, b"2.4.8", form))) for form in ("value first", "ids")},
        **{f"legacy-{form}": ("LEGACY", lambda f, form=form: replaced(f, legacy, pair(LEGACY_KEY, b"", form))) for form in ("value first", "ids")},
        "not-text": ("CORRECTED", lambda f: replaced(f, version, pair(VERSION_KEY, b"3.5\xff\xfe"))),
        "two-versions": ("CORRECTED", doubled),
        # Spark has these as old and as new.
        "version-10.0.0": ("CORRECTED", lambda f: replaced(f, version, pair(VERSION_KEY, b"10.0.0"))),
        "version-3.x": ("CORRECTED", lambda f: replaced(f, version, pair(VERSION_KEY, b"3.x"))),
        "long-version": ("CORRECTED", lambda f: replaced(f, version, pair(VERSION_KEY, b"2.4.8" + b"x" * 100_000))),
    }
    # A key or a value twice in one pair. Readers differ in which they take.
    for name, entry in {
        "key-first": again(old_version, 1, b"other"),
        "key-last": again(pair(b"other", b"4.1.1"), 1, VERSION_KEY),
        "old-value-first": again(old_version, 2, b"4.1.1"),
        "old-value-last": again(version, 2, b"2.4.8"),
    }.items():
        cases[f"version-{name}"] = ("CORRECTED", lambda f, entry=entry: replaced(f, version, entry))
    for name, entry in {
        "key-first": again(legacy, 1, b"other"),
        "key-last": again(pair(b"other", b""), 1, LEGACY_KEY),
        "empty-value-first": again(legacy, 2, b"false"),
        "empty-value-last": again(pair(LEGACY_KEY, b"false"), 2, b""),
    }.items():
        cases[f"legacy-{name}"] = ("LEGACY", lambda f, entry=entry: replaced(f, legacy, entry))
    for name, (mode, change) in cases.items():
        table = tmp / f"crafted-{name.replace(' ', '-')}"
        write_moments(spark, table, mode, flat_moments(*OLD))
        rewrite_footers(spark, table, change)
        t = Moments(spark, binary, table)
        t.same("SELECT id, n FROM t")
        # Dates are converted where it is clear what the footer says.
        of_date = ("SELECT d FROM t", "SELECT count(*) AS n FROM t WHERE d = DATE'1500-01-01'")
        t.same(*of_date) if name.endswith((" first", "-ids")) or name == "long-version" else t.refused(*of_date, column="d")
        t.unread(f"column t{OLD_INSTANT}", "SELECT t.t AS v FROM t", "SELECT count(*) AS n FROM t WHERE t.t = TIMESTAMP'1500-01-01 00:00:00+00:00'")

    # All four dates are said to be null, beside bounds that are exact, inexact, of a wrong length, or only the deprecated ones.
    day = ((date(1500, 1, 10) - date(1970, 1, 1)).days).to_bytes(4, "little", signed=True)
    bound = b"\x04" + day
    found = b"\x18" + bound + b"\x18" + bound + b"\x16\x00\x28" + bound + b"\x18" + bound + b"\x11\x11\x00"
    # Null count, maximum, minimum and whether those are exact are fields 3 and 5 to 8.
    nulls, start = b"\x36\x08", b"\x28" + bound + b"\x18" + bound
    for name, statistics in {
        "exact": nulls + start + b"\x11\x11\x00",
        "inexact": nulls + start + b"\x12\x12\x00",
        "short": nulls + b"\x28\x02" + day[:2] + b"\x18\x02" + day[:2] + b"\x11\x11\x00",
        "one": nulls + b"\x28" + bound + b"\x22\x00",
        "deprecated": b"\x18" + bound + b"\x18" + bound + b"\x16\x08\x00",
    }.items():
        contradict(spark, binary, tmp, name, found, statistics)


def contradict(spark, binary, tmp, name, found, statistics):
    table = tmp / f"all-null-{name}"
    write_moments(spark, table, "LEGACY", "id, DATE'1500-01-01' AS d FROM range(0, 4, 1, 1)")
    (path,) = data_files(table)
    keys = {k: v for k, v in pq.read_metadata(path).metadata.items() if k.startswith(b"org.apache.spark.")}
    pq.write_table(pa.table({"id": pa.array(range(4), pa.int64()), "d": pa.array([date(1500, 1, 10)] * 4)}).replace_schema_metadata(keys), path)
    rewrite_footers(spark, table, lambda footer: replaced(footer, found, statistics))
    # Spark can't read all of these, and its answer to a false count isn't the point.
    t = Moments(spark, binary, table)
    for mine in t.sources("SELECT id FROM t"):
        assert rows_of(binary, mine).column(0).to_pylist() == [0, 1, 2, 3]
    for sql in ("SELECT d FROM t", "SELECT count(d) AS n FROM t"):
        for mine in t.sources(sql):
            for without in (False, True):
                query(binary, mine, error="column d: may hold ", without=without)


def many_dates(spark, binary, tmp):
    """Groups of more dates than are kept back before complete ones are given on, in files whose stored numbers don't overlap though their dates do."""
    for name, first in (("old", date(1500, 1, 1)), ("modern", date(1900, 1, 1))):
        table = tmp / f"many-dates-{name}"
        day = (first - date(1970, 1, 1)).days
        # Spark's own dates, of which the last is in both files.
        start = f"date_add(DATE'{first}', CAST(id - 6000 AS INT))"
        write_moments(spark, table, "CORRECTED", f"id, {start} AS d, id AS k FROM range(0, 6001, 1, 1)")
        spark.conf.set(DATETIME_MODE, "LEGACY")
        spark.sql(f"INSERT INTO delta.`{table}` SELECT /*+ COALESCE(1) */ id, {start} AS d, id AS k FROM range(6000, 12001, 1, 1)")
        spark.conf.set(DATETIME_MODE, "CORRECTED")
        spans = []
        for path in data_files(table):
            footer = pq.read_metadata(path)
            found = [footer.row_group(g).column(1).statistics for g in range(footer.num_row_groups)]
            spans.append((min(x.min_raw for x in found), max(x.max_raw for x in found)))
        (_, end), (begin, _) = sorted(spans)
        assert end == day and begin == day + (9 if name == "old" else 0), spans
        t = Moments(spark, binary, table)
        grouped = ("SELECT d, count(*) AS n FROM t GROUP BY d", "SELECT d, sum(id) AS s FROM t GROUP BY d HAVING count(*) > 1")
        t.same("SELECT k, count(*) AS n FROM t GROUP BY k")
        t.same(*grouped)


def many_files(spark, binary, tmp):
    """More files than are measured before a scan, which say that they are sorted. No bounds of theirs may decide what is read."""
    table = tmp / "sorted"
    write_moments(spark, table, "CORRECTED", "1L AS id, DATE'2020-01-01' AS d")
    day = (date(1500, 1, 1) - date(1970, 1, 1)).days

    def files(add):
        for i in range(80):
            # The last one alone is old. It has the first day, which it stores nine days later, past the bounds of the first file.
            keys = {VERSION_KEY: b"4.1.1", **({LEGACY_KEY: b""} if i == 79 else {})}
            value = day + 9 if i == 79 else day + 4 + 20 * i
            data = pa.table({"id": pa.array([i], pa.int64()), "d": pa.array([value], pa.int32()).cast(pa.date32())})
            path = table / f"part-{i:05}-sorted.parquet"
            pq.write_table(data.replace_schema_metadata(keys), path, sorting_columns=[pq.SortingColumn(1)])
            yield {**add, "path": path.name, "size": path.stat().st_size, "stats": None}

    rewrite_adds(spark, table, files)
    t = Moments(spark, binary, table)
    assert str(spark.sql(f"SELECT min(d) FROM delta.`{table}`").collect()[0][0]) == "1500-01-01"
    t.same("SELECT count(*) AS n FROM t", "SELECT id FROM t", "SELECT d FROM t ORDER BY d LIMIT 1", "SELECT d FROM t ORDER BY d",
           "SELECT d, count(*) AS n FROM t GROUP BY d", "SELECT id FROM t WHERE d < DATE'1500-01-04'", "SELECT min(d) AS v FROM t")


# The days from which on Spark 4.1.1 adds another number. The day before all but the first and the last is a 29 February that only the old calendar has.
SWITCHES = (-719164, -682945, -646420, -609895, -536845, -500320, -463795, -390745, -354220, -317695, -244645, -208120, -171595, -141427)
# As files store them: both sides of each switch, 1500-01-01, days of today, and a null.
# So are, before year 1, the day before it, the last of February of year 0 and of 101 BC, which only the old calendar has as a 29th, and the first day.
STORED = [-(2**31), -755996, -719471, SWITCHES[0] - 1, SWITCHES[0], SWITCHES[0] + 1, *(s + i for s in SWITCHES[1:] for i in (-2, -1, 0, 1)), -171655, 0, 18262, None]
OF_STORED = (
    "SELECT id, d FROM t", "SELECT id, x FROM t WHERE d = DATE'1500-03-01'", "SELECT id FROM t WHERE d = DATE'1500-01-01'",
    "SELECT id FROM t WHERE d = DATE'0001-01-01'", "SELECT count(*) AS n FROM t WHERE d = DATE'1582-10-04'",
    "SELECT id, d FROM t WHERE d IN (DATE'1100-03-01', DATE'1582-10-15', DATE'2020-01-01')", "SELECT id, x FROM t WHERE d BETWEEN DATE'1400-02-28' AND DATE'1500-02-28'",
    "SELECT id FROM t WHERE d < DATE'0100-03-01'", "SELECT id FROM t WHERE d >= DATE'1582-10-04'", "SELECT id FROM t WHERE d <> DATE'1500-03-01'",
    "SELECT id FROM t WHERE d = DATE'1500-03-01' OR x = 7", "SELECT id FROM t WHERE d IS NULL", "SELECT count(*) AS n FROM t WHERE d IS NOT NULL",
    # These are in the file's numbers, and aren't dates of the table: 1500-01-10 and 1582-10-14.
    "SELECT count(*) AS n FROM t WHERE d = DATE'1500-01-10'", "SELECT count(*) AS n FROM t WHERE d = DATE'1582-10-14'",
    "SELECT min(d) AS a, max(d) AS b, count(d) AS n, count(DISTINCT d) AS k FROM t", "SELECT min(d) AS a FROM t WHERE x = 3",
    "SELECT DISTINCT d FROM t", "SELECT d, count(*) AS n, sum(id) AS s FROM t GROUP BY d", "SELECT d, x, count(*) AS n FROM t GROUP BY d, x",
    "SELECT d, id FROM t ORDER BY d NULLS FIRST, id LIMIT 300", "SELECT d, id FROM t ORDER BY d DESC NULLS LAST, id LIMIT 300",
    "SELECT d FROM t ORDER BY d NULLS LAST LIMIT 3", "SELECT d, id FROM t ORDER BY d NULLS LAST, id",
    "SELECT t.id, o.x FROM t JOIN (SELECT d, x FROM t WHERE id < 60) o ON t.d = o.d WHERE t.id >= 5900",
    "SELECT t.id FROM t WHERE t.d IN (SELECT d FROM t WHERE id = 50)",
)


def put_file(spark, table, data, keys, **options):
    """Replace the only file of a table. Spark reads what it can't write, such as 1500-02-29."""
    (path,) = data_files(table)
    pq.write_table(data.replace_schema_metadata(keys), path, **options)
    path.with_name(f".{path.name}.crc").unlink(missing_ok=True)
    rewrite_adds(spark, table, lambda add: [{**add, "size": path.stat().st_size, "stats": None}])
    footer = pq.read_metadata(path)
    # PyArrow leaves them out if it isn't to store its own schema.
    assert keys.items() <= (footer.metadata or {}).items(), footer.metadata
    return footer


def days(values, typ=pa.date32()):
    return pa.array(values, pa.int32()).cast(typ)


def stored_dates(spark, binary, tmp):
    """Each day around a switch, in each encoding, over several row groups and pages."""
    size = 6000
    values = [STORED[i % len(STORED)] for i in range(size)]
    data = pa.table({"id": pa.array(range(size), pa.int64()), "d": days(values), "x": pa.array([i % 11 for i in range(size)], pa.int64())})
    layout = {"row_group_size": 1500, "data_page_size": 1024, "write_batch_size": 100, "write_page_index": True}
    for name, keys, options in (
        ("dictionary", {VERSION_KEY: b"4.1.1", LEGACY_KEY: b""}, {}),
        ("plain", {VERSION_KEY: b"2.4.8"}, {"use_dictionary": False, "compression": "none"}),
        ("delta", {VERSION_KEY: b"2.4.8"}, {"use_dictionary": False, "column_encoding": {"d": "DELTA_BINARY_PACKED"}, "data_page_version": "2.0"}),
        ("sorted", {VERSION_KEY: b"2.4.8"}, {"sorting_columns": [pq.SortingColumn(1)]}),
    ):
        table = tmp / f"stored-{name}"
        write_moments(spark, table, "LEGACY", "id, DATE'2020-01-01' AS d, id AS x FROM range(1)")
        rows = data.sort_by("d") if name == "sorted" else data
        if name == "delta":
            # With differences beyond 32 bits Spark's vectorized reader takes old days for new ones, and its other reader doesn't.
            rows = data.set_column(1, "d", days([-(10**9) if v == STORED[0] else v for v in values]))
        footer = put_file(spark, table, rows, keys, **layout, **options)
        assert footer.num_row_groups == 4 and any("DICTIONARY" in e for e in footer.row_group(0).column(1).encodings) == (name in ("dictionary", "sorted"))
        Moments(spark, binary, table).same(*OF_STORED)


def stored_nested_dates(spark, binary, tmp):
    """The same in structs, lists and maps, also as keys."""
    size = len(STORED) * 30
    at = [STORED[i % len(STORED)] for i in range(size)]
    whole = [v for v in STORED if v is not None]
    keys = [whole[i % len(whole)] for i in range(size)]
    offsets = pa.array(range(size + 1), pa.int32())
    data = pa.table({
        "id": pa.array(range(size), pa.int64()),
        "s": pa.StructArray.from_arrays([days(at)], fields=[pa.field("d", pa.date32())]),
        "l": pa.ListArray.from_arrays(offsets, days(at)),
        "m": pa.MapArray.from_arrays(offsets, days(keys), days(at)),
    })
    for name, version, options in (("dictionary", b"2.4.8", {}), ("plain", b"1.6.3", {"use_dictionary": False})):
        table = tmp / f"stored-nested-{name}"
        write_moments(spark, table, "LEGACY", "id, named_struct('d', DATE'2020-01-01') AS s, array(DATE'2020-01-01') AS l, map(DATE'2020-01-01', DATE'2020-01-01') AS m FROM range(1)")
        put_file(spark, table, data, {VERSION_KEY: version}, row_group_size=500, **options)
        Moments(spark, binary, table).same(
            "SELECT id, s.d AS v FROM t", "SELECT id, get(l, 0) AS v FROM t", "SELECT id, get(map_keys(m), 0) AS k, get(map_values(m), 0) AS v FROM t",
            "SELECT id FROM t WHERE s.d = DATE'1500-03-01'", "SELECT id FROM t WHERE s.d < DATE'0100-03-01' OR s.d IS NULL", "SELECT id FROM t WHERE get(l, 0) = DATE'1500-01-01'",
            "SELECT id FROM t WHERE s.d = DATE'1500-01-10'", "SELECT id FROM t WHERE get(map_keys(m), 0) = DATE'1582-10-04'",
            "SELECT s.d AS v, count(*) AS n FROM t GROUP BY s.d", "SELECT min(s.d) AS a, max(s.d) AS b, count(s.d) AS n FROM t", "SELECT s.d AS v, id FROM t ORDER BY s.d NULLS LAST, id LIMIT 100",
        )


def unused_dates(spark, binary, tmp):
    """Dates before year 1 that no row needs: of deleted rows, of rows that a filter leaves out, and in a dictionary alone."""
    # Spark looks for the stored day of 1500-03-01 alone when it compares a filter with the footer's bounds, and so misses 1500-02-29, which it
    # reads as 1500-03-01, too. Without that it finds both.
    spark.conf.set("spark.sql.parquet.filterPushdown", "false")
    try:
        table = tmp / "deleted-date"
        write_moments(spark, table, "LEGACY", "id, DATE'2020-01-01' AS d, named_struct('d', DATE'2020-01-01') AS s FROM range(1)", properties="TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
        early = [-719165, -171655, -171596]
        data = pa.table({"id": pa.array(range(3), pa.int64()), "d": days(early), "s": pa.StructArray.from_arrays([days(early)], fields=[pa.field("d", pa.date32())])})
        put_file(spark, table, data, {VERSION_KEY: b"2.4.8"})
        queries = ("SELECT id, d FROM t", "SELECT id, s.d AS v FROM t", "SELECT id, d FROM t WHERE id > 0", "SELECT id, s.d AS v FROM t WHERE id > 0",
                   "SELECT id FROM t WHERE d = DATE'1500-03-01'", "SELECT id FROM t WHERE s.d = DATE'1500-03-01'", "SELECT min(d) AS a, min(s.d) AS b FROM t")
        Moments(spark, binary, table).same(*queries)
        spark.sql(f"DELETE FROM delta.`{table}` WHERE id = 0")
        assert any('"deletionVector":{' in line for path in (table / "_delta_log").glob("*.json") for line in path.read_text().splitlines())
        Moments(spark, binary, table).same(*queries)
        table = tmp / "dictionary-date"
        write_moments(spark, table, "LEGACY", "DATE'2020-01-01' AS d FROM range(1)")
        data = pa.table([days([-719164, -719164, -719165])], schema=pa.schema([pa.field("d", pa.date32(), nullable=False)]))
        put_file(spark, table, data, {VERSION_KEY: b"2.4.8"}, compression="none", write_statistics=False)
        (path,) = data_files(table)
        # One run of 8 codes of 1 bit, of which the third is the second value. No row has it any more.
        content = path.read_bytes()
        assert content.count(b"\x01\x03\x04") == 1
        path.write_bytes(content.replace(b"\x01\x03\x04", b"\x01\x03\x00"))
        Moments(spark, binary, table).same("SELECT d FROM t", "SELECT count(*) AS n FROM t WHERE d = DATE'0001-01-01'", "SELECT d, count(*) AS n FROM t GROUP BY d")
    finally:
        spark.conf.unset("spark.sql.parquet.filterPushdown")


def bloom_filters(spark, binary, tmp):
    """A Bloom filter has the numbers of the file. It is only looked at for a chunk of some size."""
    table = tmp / "bloom"
    write_moments(spark, table, "LEGACY", "id, DATE'2020-01-01' AS d FROM range(1)")
    size = 100000
    data = pa.table({"id": pa.array(range(size), pa.int64()), "d": days([STORED[i % len(STORED)] for i in range(size)])})
    footer = put_file(spark, table, data, {VERSION_KEY: b"2.4.8"}, use_dictionary=False, compression="none", bloom_filter_options={"d": {"ndv": 100}})
    assert footer.num_row_groups == 1 and footer.row_group(0).column(1).bloom_filter_offset and not footer.row_group(0).column(0).bloom_filter_offset
    Moments(spark, binary, table).same("SELECT id FROM t WHERE d = DATE'1500-03-01'", "SELECT count(*) AS n FROM t WHERE d IN (DATE'1500-01-01', DATE'1582-10-04')",
                                       "SELECT count(*) AS n FROM t WHERE d = DATE'1500-01-10'")


def proven_dates(spark, binary, tmp):
    """Where the footer shows that no date is old, they aren't converted and its bounds rule out row groups. Otherwise all are read, here a damaged one."""
    for name, other in (("proven", 18262), ("unproven", -171655)):
        table = tmp / f"bounds-{name}"
        write_moments(spark, table, "LEGACY", "id, DATE'2020-01-01' AS d FROM range(1)")
        data = pa.table({"id": pa.array(range(2000), pa.int64()), "d": days([7305] * 1000 + [18263] * 999 + [other])})
        footer = put_file(spark, table, data, {VERSION_KEY: b"2.4.8"}, row_group_size=1000, use_dictionary=False, compression="none")
        (path,) = data_files(table)
        chunk = footer.row_group(0).column(1)
        content = bytearray(path.read_bytes())
        content[chunk.data_page_offset:chunk.data_page_offset + chunk.total_compressed_size] = b"\xff" * chunk.total_compressed_size
        path.write_bytes(content)
        for trust in (False, True):
            query(binary, f"SELECT count(*) AS n FROM {scan(table, 'latest', trust)} WHERE d = DATE'2020-01-02'", [{"n": 999}] if name == "proven" else None)


def mixed_files(spark, binary, tmp):
    """Files of both calendars and one without old dates in one table, with deletion vectors and an earlier version."""
    for layout in ("flat", "mapped"):
        table = tmp / f"mixed-{layout}"
        # The first and the last day, a null, and 400 more days that end after the calendars agree.
        rows = """id, CASE id % 500 WHEN 0 THEN DATE'0001-01-01' WHEN 1 THEN DATE'9999-12-31' WHEN 2 THEN NULL
            ELSE date_add(DATE'1582-06-01', CAST(id % 400 AS INT)) END AS d, id % 7 AS x"""
        extra = ", 'delta.columnMapping.mode'='name'" if layout == "mapped" else ""
        write_moments(spark, table, "CORRECTED", f"{rows} FROM range(0, 2000, 1, 1)", properties=f"TBLPROPERTIES ('delta.enableDeletionVectors'='true'{extra})")
        spark.conf.set(DATETIME_MODE, "LEGACY")
        spark.sql(f"INSERT INTO delta.`{table}` SELECT /*+ COALESCE(1) */ {rows} FROM range(2000, 4000, 1, 1)")
        spark.sql(f"INSERT INTO delta.`{table}` SELECT /*+ COALESCE(1) */ id, date_add(DATE'1990-01-01', CAST(id % 50 AS INT)) AS d, id % 7 AS x FROM range(4000, 5000, 1, 1)")
        spark.conf.set(DATETIME_MODE, "CORRECTED")
        queries = (
            "SELECT id, d FROM t", "SELECT d, count(*) AS n, min(id) AS a FROM t GROUP BY d", "SELECT DISTINCT d FROM t", "SELECT min(d) AS a, max(d) AS b, count(d) AS n FROM t",
            "SELECT d, id FROM t ORDER BY d NULLS LAST, id", "SELECT d, id FROM t ORDER BY d DESC NULLS LAST, id LIMIT 20", "SELECT id, x FROM t WHERE d = DATE'1582-06-20'",
            "SELECT id FROM t WHERE d IN (DATE'0001-01-01', DATE'1582-10-04', DATE'1990-01-02')", "SELECT id FROM t WHERE d < DATE'1582-06-10'", "SELECT id FROM t WHERE d IS NULL",
            # From the file of one calendar to that of the other, both ways.
            "SELECT t.id, o.id AS i FROM t JOIN (SELECT id, d FROM t WHERE id >= 2000 AND id < 2100) o ON t.d = o.d WHERE t.id < 2000",
            "SELECT t.id, o.id AS i FROM t JOIN (SELECT id, d FROM t WHERE id < 100) o ON t.d = o.d WHERE t.id >= 2000",
        )
        Moments(spark, binary, table).same(*queries)
        spark.sql(f"DELETE FROM delta.`{table}` WHERE id % 3 = 0 OR d = DATE'1582-06-20'")
        (commit,) = (table / "_delta_log").glob("*3.json")
        assert sum('"deletionVector"' in line and '"add"' in line for line in commit.read_text().splitlines()) == 3
        Moments(spark, binary, table).same(*queries)
        Moments(spark, binary, table, 2).same("SELECT id, d FROM t WHERE d <= DATE'1582-06-20'", "SELECT d, count(*) AS n FROM t GROUP BY d")
        Moments(spark, binary, table, 0).same("SELECT id, d FROM t")


def log_bounds(spark, binary, tmp):
    """The log has bounds of today's calendar, which rule out a file where they are trusted. Its own bounds never do."""
    table = tmp / "log-bounds"
    write_moments(spark, table, "LEGACY", "id, DATE'1500-01-01' AS d FROM range(0, 4, 1, 1)")
    Moments(spark, binary, table).same("SELECT id FROM t WHERE d = DATE'1500-01-01'", "SELECT count(*) AS n FROM t WHERE d = DATE'1500-01-10'", "SELECT min(d) AS v FROM t")
    (path,) = data_files(table)
    path.unlink()
    for day, trust in (("1500-01-10", True), ("1500-01-10", False), ("1500-01-01", True)):
        sql = f"SELECT id FROM {scan(table, 'latest', trust)} WHERE d = DATE'{day}'"
        if (day, trust) == ("1500-01-10", True):
            assert rows_of(binary, sql).num_rows == 0
        else:
            query(binary, sql, error=path.name)


def remote_dates(spark, binary, tmp):
    """The same over S3, where a filter's columns are read first."""
    size = 20000
    table = tmp / "remote"
    write_moments(spark, table, "LEGACY", "id, DATE'2020-01-01' AS d, 'x' AS x FROM range(1)")
    data = pa.table({"id": pa.array(range(size), pa.int64()), "d": days([STORED[i % len(STORED)] for i in range(size)]), "x": [f"text {i * 7919 % size}" for i in range(size)]})
    store = Store("KEYS3")
    try:
        for dictionary in (False, True):
            put_file(spark, table, data, {VERSION_KEY: b"2.4.8"}, row_group_size=5000, use_dictionary=dictionary)
            store.reset()
            store.put_tree("lake/t", table)
            setup = f"CREATE SECRET a (TYPE s3, KEY_ID 'KEYS3', SECRET 's', REGION 'us-east-1', ENDPOINT '{store.address}', URL_STYLE 'path'); "
            for sql in ("SELECT id, d, x FROM t WHERE d = DATE'1500-03-01' ORDER BY id", "SELECT d, count(*) AS n FROM t GROUP BY d ORDER BY d NULLS LAST",
                        "SELECT min(d) AS a, max(d) AS b, count(d) AS n FROM t", "SELECT count(*) AS n FROM t WHERE d = DATE'1500-01-10'"):
                expected = spark.sql(sql.replace("FROM t", f"FROM delta.`{table}`")).toArrow()
                for trust in ("false", "true"):
                    mine = sql.replace("FROM t", f"FROM read_delta('s3://lake/t', immutable => true, trust_log_stats => {trust})")
                    assert multiset(expected) == multiset(rows_of(binary, mine, setup)), mine
            assert any(a.key.endswith(".parquet") for a in store.asked) and not store.wrong, store.wrong
    finally:
        store.close()


INT96_KEY = b"org.apache.spark.legacyINT96"
INT96_MODE = "spark.sql.parquet.int96RebaseModeInWrite"
TIMESTAMP_TYPE = "spark.sql.parquet.outputTimestampType"
DAY_NANOS = 86400 * 10**9
EPOCH_DAY = 2440588
OLD_INSTANT = " is from before 1900 in Spark's old calendar"
FAR_INSTANT = " is a timestamp whose microseconds don't fit in 64 bits"
RESERVED_INSTANT = " is one of the two timestamps whose numbers stand for infinity here"


def utc(text):
    return f"TIMESTAMP'{text}+00:00'"


def write_instants(spark, table, kind, mode, rows, zone="UTC", dictionary=True, properties=""):
    """Spark's own file with timestamps of one of its three types."""
    conf = {TIMESTAMP_TYPE: kind, INT96_MODE: mode, DATETIME_MODE: mode, "spark.sql.session.timeZone": zone, "parquet.enable.dictionary": str(dictionary).lower()}
    before = {key: spark.conf.get(key, None) for key in conf}
    for key, value in conf.items():
        spark.conf.set(key, value)
    try:
        spark.sql(f"CREATE TABLE delta.`{table}` USING DELTA {properties} AS SELECT /*+ COALESCE(1) */ {rows}")
    finally:
        for key, value in before.items():
            spark.conf.unset(key) if value is None else spark.conf.set(key, value)
    for path in data_files(table):
        footer = pq.read_metadata(path)
        kinds = {footer.schema.column(i).physical_type for i in range(len(footer.schema)) if "INT96" in str(footer.schema.column(i)) or "Timestamp" in str(footer.schema.column(i).logical_type)}
        # `timestamp_ntz` is always INT64 here.
        assert ("INT96" in kinds) == (kind == "INT96"), kinds
        assert ((INT96_KEY if kind == "INT96" else LEGACY_KEY) in footer.metadata) == (mode == "LEGACY"), footer.metadata


def put_int96(spark, table, columns, keys, **options):
    """Replace the only file of a table by one with these columns, where a list of pairs is one of INT96: each pair has the Julian day and the nanoseconds."""
    marks, data = {}, {}

    def placeholders(pairs):
        # Twelve bytes that occur nowhere else, in place of which the real ones are written.
        out = []
        for pair in pairs:
            if pair is not None:
                marks.setdefault(pair, 0x1A2B3C4D0000 + len(marks))
            out.append(None if pair is None else marks[pair])
        return pa.array(out, pa.int64()).cast(pa.timestamp("ns"))

    def built(value):
        return value(placeholders) if callable(value) else value if isinstance(value, pa.Array) else placeholders(value)

    for name, value in columns.items():
        data[name] = built(value)
    put_file(spark, table, pa.table(data), keys, use_deprecated_int96_timestamps=True, compression="none", **options)
    (path,) = data_files(table)
    content = path.read_bytes()
    for (day, nanos), mark in marks.items():
        place = mark.to_bytes(8, "little") + EPOCH_DAY.to_bytes(4, "little")
        assert content.count(place), (day, nanos)
        content = content.replace(place, nanos.to_bytes(8, "little", signed=True) + day.to_bytes(4, "little", signed=True))
    path.write_bytes(content)


def at(text, nanos=0):
    """The Julian day and nanoseconds of a time in UTC."""
    moment = datetime.fromisoformat(text)
    return (moment.toordinal() + 1721425, ((moment.hour * 60 + moment.minute) * 60 + moment.second) * 10**9 + moment.microsecond * 1000 + nanos)


OF_INSTANT = (
    "SELECT id, t.t AS v FROM t", f"SELECT id, x FROM t WHERE t.t = {utc('2020-01-01 00:00:00')}", f"SELECT count(*) AS n FROM t WHERE t.t >= {utc('1969-12-31 23:59:59.999999')}",
    f"SELECT id FROM t WHERE t.t IN ({utc('1900-01-01 00:00:00')}, {utc('2020-01-01 00:00:00.000001')})", f"SELECT id FROM t WHERE t.t <> {utc('2020-01-01 00:00:00')} AND x = 3",
    f"SELECT id FROM t WHERE t.t < {utc('1969-12-31 23:59:59.999999')} OR x = 7", "SELECT id FROM t WHERE t.t IS NULL", "SELECT count(*) AS n FROM t WHERE t.t IS NOT NULL",
    "SELECT min(t.t) AS a, max(t.t) AS b, count(t.t) AS n, count(DISTINCT t.t) AS k FROM t", "SELECT min(t.t) AS a FROM t WHERE x = 3", "SELECT max(t.t) AS a FROM t",
    "SELECT DISTINCT t.t AS v FROM t", "SELECT t.t AS v, count(*) AS n, sum(id) AS s FROM t GROUP BY t.t", "SELECT t.t AS v, x, count(*) AS n FROM t GROUP BY t.t, x",
    "SELECT t.t AS v, id FROM t ORDER BY t.t NULLS FIRST, id LIMIT 300", "SELECT t.t AS v, id FROM t ORDER BY t.t DESC NULLS LAST, id LIMIT 30", "SELECT t.t AS v FROM t ORDER BY t.t NULLS LAST LIMIT 3",
    "SELECT t.id, o.x FROM t JOIN (SELECT t.t AS k, x FROM t WHERE id < 40) o ON t.t = o.k WHERE t.id >= 1900",
)


def as_ntz(sql):
    return sql.replace("t.t", "t.n").replace("+00:00'", "'").replace("TIMESTAMP'", "TIMESTAMP_NTZ'")


def as_field(sql):
    return sql.replace("t.t", "t.s.t")


def written_instants(spark, binary, tmp):
    """All three types and both modes of Spark, with writers in two zones. Only old values that were written in the old calendar are refused."""
    ages = {"old": ("0001-01-01 00:00:00", "1899-12-31 23:59:59.999999", "9999-12-31 23:59:59.999999"), "modern": ("1900-01-01 00:00:00", "1969-12-31 23:59:59.999999", "9999-12-31 23:59:59.999999")}
    for kind in ("INT96", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS"):
        for mode, zone, dictionary in (("LEGACY", "UTC", True), ("LEGACY", "America/Los_Angeles", False), ("CORRECTED", "UTC", False), ("CORRECTED", "America/Los_Angeles", True)):
            for age, values in ages.items():
                table = tmp / f"written-{kind}-{mode}-{zone[:3]}-{age}"
                t = f"CASE id % 5 WHEN 0 THEN {utc(values[0])} WHEN 1 THEN {utc(values[1])} WHEN 2 THEN {utc(values[2])} WHEN 3 THEN {utc('2020-01-01 00:00:00.123456')} END"
                write_instants(spark, table, kind, mode, f"""id, {t} AS t, named_struct('t', {t}) AS s, array({t}) AS l, map(coalesce({t}, {utc('2001-01-01 00:00:00')}), id) AS m,
                    CAST('{values[0]}' AS TIMESTAMP_NTZ) AS n FROM range(0, 40, 1, 1)""", zone, dictionary)
                q = Moments(spark, binary, table)
                q.same("SELECT count(*) AS n FROM t", "SELECT id, t.n AS v FROM t", "SELECT min(t.n) AS v FROM t")
                first = f"SELECT id FROM t WHERE t.t = {utc(values[0])}"
                whole = ("SELECT id, t.t AS v FROM t", "SELECT min(t.t) AS a, max(t.t) AS b, count(t.t) AS n FROM t", first, f"SELECT id FROM t WHERE t.t <= {utc(values[1])}",
                         "SELECT t.s.t AS v FROM t", "SELECT get(l, 0) AS v FROM t", "SELECT get(map_keys(m), 0) AS v FROM t")
                if (mode, age) != ("LEGACY", "old"):
                    q.same(*whole)
                else:
                    q.unread(OLD_INSTANT, *whole)
                    # No old value can be as late as this, and some rows have none.
                    q.same(f"SELECT id, t.t AS v FROM t WHERE t.t > {utc('1950-01-01 00:00:00')}", "SELECT id, t.t AS v FROM t WHERE id % 5 = 2 AND id = 2", "SELECT count(t.t) AS n FROM t")


READABLE = [at("1900-01-01"), at("1900-01-01", 999), at("1969-12-31T23:59:59.999999", 1), at("1969-12-31T23:59:59.999998", 999), at("1970-01-01"), at("1970-01-01", 1999),
            at("2020-01-01"), at("2020-01-01T00:00:00.000001", 1), at("2262-04-12"), at("9999-12-31T23:59:59.999999", 999), (EPOCH_DAY, -1), (EPOCH_DAY, -1999),
            (EPOCH_DAY, DAY_NANOS), (EPOCH_DAY + 10, 5 * DAY_NANOS + 1999), None]
EARLY = [at("0001-01-01"), at("1500-02-28"), at("1582-10-04T12:00:00"), at("1582-10-15"), at("1899-12-31T23:59:59.999999", 999)]


def stored_instants(spark, binary, tmp):
    """INT96 as its bytes are: below a microsecond, before 1970, and with nanoseconds outside of a day, over several row groups and pages."""
    size = 2000
    layout = {"row_group_size": 600, "data_page_size": 1024, "write_batch_size": 100, "write_page_index": True}
    for name, keys, values, options in (
        ("new", {VERSION_KEY: b"3.1.0"}, READABLE + EARLY, {}), ("unversioned", {INT96_KEY: b""}, READABLE + EARLY, {"use_dictionary": False, "data_page_version": "2.0"}),
        # Without an old value these are read, too.
        ("spark2", {VERSION_KEY: b"2.4.8"}, READABLE, {"use_dictionary": False}), ("spark30", {VERSION_KEY: b"3.0.3"}, READABLE, {}), ("legacy", {VERSION_KEY: b"4.1.1", INT96_KEY: b""}, READABLE, {"dictionary_pagesize_limit": 100}),
    ):
        table = tmp / f"stored-{name}"
        write_instants(spark, table, "INT96", "CORRECTED", "id, TIMESTAMP'2020-01-01' AS t, TIMESTAMP_NTZ'2020-01-01' AS n, id AS x, named_struct('t', TIMESTAMP'2020-01-01') AS s FROM range(1)")
        rows = [values[i * 7 % len(values)] for i in range(size)]
        put_int96(spark, table, {
            "id": pa.array(range(size), pa.int64()), "t": rows, "n": [(READABLE + EARLY)[i % 20] for i in range(size)], "x": pa.array([i % 11 for i in range(size)], pa.int64()),
            "s": lambda of: pa.StructArray.from_arrays([of(rows)], names=["t"]),
        }, keys, **layout, **options)
        q = Moments(spark, binary, table)
        q.same(*OF_INSTANT)
        q.same(*map(as_field, OF_INSTANT[:9]), "SELECT id, t.n AS v FROM t", *map(as_ntz, OF_INSTANT[1:9]))


def check_unread(spark, binary, table, why):
    """Rows 1234 and 2345, which alone have 100 as x, have timestamps that can't be read."""
    q = Moments(spark, binary, table)
    needed = (
        "SELECT t.t AS v FROM t", "SELECT min(t.t) AS v FROM t", "SELECT max(t.t) AS v FROM t", "SELECT DISTINCT t.t AS v FROM t", "SELECT t.t AS v, count(*) AS n FROM t GROUP BY t.t", "SELECT count(DISTINCT t.t) AS n FROM t",
        "SELECT t.t AS v, id FROM t ORDER BY t.t, id LIMIT 5", "SELECT t.t AS v, id FROM t ORDER BY t.t DESC, id LIMIT 5", f"SELECT count(*) AS n FROM t WHERE t.t < {utc('1900-01-01 00:00:00')}", f"SELECT id FROM t WHERE t.t <= {utc('1900-01-02 00:00:00')} AND x < 200",
        "SELECT t.t AS v FROM t WHERE x = 100", f"SELECT id FROM t WHERE t.t <> {utc('2020-01-01 00:00:00')}", "SELECT t.id FROM t JOIN (SELECT TIMESTAMP'1900-01-01 00:00:00+00:00' AS k) o ON t.t = o.k",
        "SELECT t.s.t AS v FROM t", "SELECT min(t.s.t) AS v FROM t", "SELECT get(l, 0) AS v FROM t", "SELECT get(map_keys(m), 0) AS v FROM t", "SELECT get(l, 0) AS v FROM t WHERE x >= 9",
        # A map is read as a whole.
        "SELECT get(map_values(m), 0) AS v FROM t",
    )
    unneeded = (
        "SELECT id, x FROM t", "SELECT count(t.t) AS n FROM t", "SELECT t.t AS v FROM t WHERE x < 50", "SELECT min(t.t) AS a, max(t.t) AS b FROM t WHERE x = 3", "SELECT t.t AS v, count(*) AS n FROM t WHERE x <> 100 GROUP BY t.t",
        "SELECT t.t AS v, id FROM t WHERE x < 50 ORDER BY t.t, id LIMIT 5", "SELECT t.t AS v, id FROM t WHERE id < 1000", "SELECT t.s.t AS v FROM t WHERE x < 50", "SELECT get(l, 0) AS v FROM t WHERE x < 50", "SELECT get(map_keys(m), 0) AS v FROM t WHERE x < 50",
        f"SELECT id FROM t WHERE t.t = {utc('1900-01-01 00:00:00')} AND x < 50", "SELECT t.id FROM t JOIN (SELECT CAST(5 AS BIGINT) AS k) o ON t.x = o.k WHERE t.t IS NOT NULL",
    )
    q.unread(why, *needed)
    q.same(*unneeded)
    later = (f"SELECT id, t.t AS v FROM t WHERE t.t >= {utc('1950-01-01 00:00:00')}", f"SELECT count(*) AS n FROM t WHERE t.t = {utc('2020-01-01 00:00:00')}", f"SELECT max(t.t) AS v FROM t WHERE t.t > {utc('1950-01-01 00:00:00')}")
    if why == OLD_INSTANT:
        # Whatever Spark makes of an old value, it isn't that late. `timestamp_ntz` has none.
        q.same(*later, "SELECT id, t.n AS v FROM t", "SELECT min(t.n) AS v FROM t")
    else:
        q.unread(why, *later, "SELECT t.n AS v FROM t", "SELECT min(t.n) AS v FROM t")
    spark.sql(f"DELETE FROM delta.`{table}` WHERE x = 100")
    assert any('"deletionVector":{' in line for path in (table / "_delta_log").glob("*.json") for line in path.read_text().splitlines())
    q.same(*needed, *unneeded, *later, "SELECT t.n AS v FROM t")
    Moments(spark, binary, table, 0).unread(why, *needed[:2])


def unread_instants(spark, binary, tmp):
    """Old values and ones out of range fail where a query needs them, and nowhere else: not in deleted rows, in rows that a filter leaves out, or in a dictionary alone."""
    far = (EPOCH_DAY + 106751991, 14454775808000)
    for name, bad, keys, why in (
        ("old", at("1850-01-01"), {VERSION_KEY: b"2.4.8"}, OLD_INSTANT), ("old30", at("1899-12-31T23:59:59.999999", 999), {VERSION_KEY: b"3.0.1"}, OLD_INSTANT), ("oldest", at("0001-01-01"), {VERSION_KEY: b"4.1.1", INT96_KEY: b""}, OLD_INSTANT),
        ("far", far, {VERSION_KEY: b"4.1.1"}, FAR_INSTANT), ("below", (-(2**31), 0), {VERSION_KEY: b"2.4.8"}, FAR_INSTANT), ("infinite", (far[0], far[1] - 1000), {}, RESERVED_INSTANT),
    ):
        for dictionary in {"old": (True, False), "far": (True, False), "old30": (False,), "oldest": (True,), "below": (False,), "infinite": (True,)}[name]:
            table = tmp / f"unread-{name}-{dictionary}"
            write_instants(spark, table, "INT96", "CORRECTED", """id, TIMESTAMP'2020-01-01' AS t, TIMESTAMP_NTZ'2020-01-01' AS n, id AS x, named_struct('t', TIMESTAMP'2020-01-01') AS s, array(TIMESTAMP'2020-01-01') AS l,
                map(TIMESTAMP'2020-01-01', TIMESTAMP'2020-01-01') AS m FROM range(1)""", properties="TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
            size = 3000
            fine = [v for v in READABLE if v is not None]
            rows = [bad if i in (1234, 2345) else fine[i % len(fine)] for i in range(size)]
            offsets = pa.array(range(size + 1), pa.int32())
            put_int96(spark, table, {
                "id": pa.array(range(size), pa.int64()), "t": rows, "n": rows, "x": pa.array([i % 11 if i not in (1234, 2345) else 100 for i in range(size)], pa.int64()),
                "s": lambda of: pa.StructArray.from_arrays([of(rows)], names=["t"]), "l": lambda of: pa.ListArray.from_arrays(offsets, of(rows)), "m": lambda of: pa.MapArray.from_arrays(offsets, of(rows), of(fine[:1] * size)),
            }, keys, row_group_size=2500, use_dictionary=dictionary)
            check_unread(spark, binary, table, why)
    table = tmp / "unread-dictionary"
    write_instants(spark, table, "INT96", "CORRECTED", "TIMESTAMP'2020-01-01' AS t FROM range(1)")
    # A column without nulls, whose page has one run of 8 codes of 1 bit. The third is the second value, and then no row has it any more.
    fine, bad = at("2020-01-01"), at("0001-01-01")
    put_int96(spark, table, {"t": [fine, fine, bad]}, {VERSION_KEY: b"2.4.8"})
    (path,) = data_files(table)
    content = path.read_bytes()
    assert content.count(b"\x01\x03\x04") == 1
    Moments(spark, binary, table).unread(OLD_INSTANT, "SELECT t.t AS v FROM t")
    path.write_bytes(content.replace(b"\x01\x03\x04", b"\x01\x03\x00"))
    Moments(spark, binary, table).same("SELECT t.t AS v FROM t", "SELECT min(t.t) AS v FROM t", "SELECT count(*) AS n FROM t WHERE t.t < TIMESTAMP'1900-01-01 00:00:00+00:00'", "SELECT t.t AS v, count(*) AS n FROM t GROUP BY t.t", "SELECT DISTINCT t.t AS v FROM t")


def annotated(footer, unit, zone, form, count):
    """The footer with both annotations of its `count` timestamps, or the newer or the older one alone."""
    code = bytes([0x25, 18 if unit == "ms" else 20])
    logical = bytes([0x8C, 0x11 if zone else 0x12, 0x1C, 0x1C if unit == "ms" else 0x2C, 0, 0, 0, 0])
    # Of a local time PyArrow only writes the newer one.
    both, new = code + b"\x4c" + logical, b"\x6c" + logical
    found = both if both in footer else new
    assert footer.count(found) == count, footer.count(found)
    return footer.replace(found, {"both": both, "new": new, "older": code}[form])


def put_longs(spark, table, stored, unit, zone, form, keys, **options):
    """INT64 timestamps in columns of both types and in nested ones, with both annotations or one of them. Rows have `id` and `x`."""
    size = len(stored)
    kind = pa.timestamp(unit, zone)
    moments = pa.array(stored, pa.int64()).cast(kind)
    offsets = pa.array(range(size + 1), pa.int32())
    data = pa.table({
        "id": pa.array(range(size), pa.int64()), "t": moments, "n": moments, "x": pa.array([100 if i in (1234, 2345) else i % 11 for i in range(size)], pa.int64()),
        "s": pa.StructArray.from_arrays([moments], names=["t"]), "l": pa.ListArray.from_arrays(offsets, moments), "m": pa.MapArray.from_arrays(offsets, moments, pa.array([0] * size, pa.int64()).cast(kind)),
    })
    put_file(spark, table, data, keys, **options)

    def change(footer):
        return annotated(footer, unit, zone, form, 6)

    (path,) = data_files(table)
    data = path.read_bytes()
    footer = data[len(data) - 8 - int.from_bytes(data[-8:-4], "little") : -8]
    if change(footer) != footer:
        rewrite_footers(spark, table, change)


def unread_longs(spark, binary, tmp):
    """The same for INT64: the two values that Iceblood has for infinity, in any file, and old values in files of the old calendar."""
    most, old = 2**63 - 1, -3786912000000000
    for name, unit, zone, form, bad, keys, options, whole in (
        ("most-utc-both", "us", "UTC", "both", (most, -most), {VERSION_KEY: b"4.1.1"}, {}, True), ("most-local-new", "us", None, "new", (-most, most), {}, {"use_dictionary": False}, True),
        ("most-utc-new", "us", "UTC", "new", (most, most), {}, {"use_dictionary": False}, False), ("most-utc-older", "us", "UTC", "older", (-most, most), {}, {"write_statistics": False}, False),
        ("most-local-both", "us", None, "both", (-most, -most), {VERSION_KEY: b"2.4.8"}, {}, False), ("most-delta", "us", None, "new", (most, -most), {}, {"use_dictionary": False, "column_encoding": "DELTA_BINARY_PACKED"}, False),
        ("old-us", "us", "UTC", "both", (old, old + 1), {VERSION_KEY: b"2.4.8"}, {}, True), ("old-us-plain", "us", "UTC", "older", (-2208988800000001, old), {VERSION_KEY: b"4.1.1", LEGACY_KEY: b""}, {"use_dictionary": False}, True),
        ("old-ms", "ms", "UTC", "both", (old // 1000, -62135596800000), {VERSION_KEY: b"4.1.1", LEGACY_KEY: b""}, {}, True), ("old-ms-plain", "ms", None, "new", (-2208988800001, old // 1000), {VERSION_KEY: b"2.4.8"}, {"use_dictionary": False, "write_statistics": False}, True),
    ):
        table = tmp / f"longs-{name}"
        write_instants(spark, table, "TIMESTAMP_MICROS", "CORRECTED", """id, TIMESTAMP'2020-01-01' AS t, TIMESTAMP_NTZ'2020-01-01' AS n, id AS x, named_struct('t', TIMESTAMP'2020-01-01') AS s, array(TIMESTAMP'2020-01-01') AS l,
            map(TIMESTAMP'2020-01-01', TIMESTAMP'2020-01-01') AS m FROM range(1)""", properties="TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
        fine = [v // (1000 if unit == "ms" else 1) for v in (-2208988800000000, -1000, 0, 1577836800000000, 1577836800001000, 253402300799999000)]
        stored = [bad[0] if i == 1234 else bad[1] if i == 2345 else fine[i % len(fine)] for i in range(3000)]
        put_longs(spark, table, stored, unit, zone, form, keys, row_group_size=2500, **options)
        why = RESERVED_INSTANT if name.startswith("most") else OLD_INSTANT
        if whole:
            check_unread(spark, binary, table, why)
            continue
        q = Moments(spark, binary, table)
        needed = ("SELECT t.t AS v FROM t", "SELECT max(t.t) AS v FROM t", "SELECT min(t.t) AS v FROM t WHERE x > 5", f"SELECT id FROM t WHERE t.t <> {utc('2020-01-01 00:00:00')}", "SELECT t.t AS v FROM t ORDER BY t.t LIMIT 3", "SELECT get(l, 0) AS v FROM t")
        q.unread(why, *needed, *map(as_ntz, needed[:5]))
        q.same("SELECT id FROM t", "SELECT count(t.t) AS n FROM t", "SELECT t.t AS v, t.n AS w FROM t WHERE x < 50", "SELECT min(t.n) AS a, max(t.n) AS b FROM t WHERE x < 50")
        spark.sql(f"DELETE FROM delta.`{table}` WHERE x = 100")
        q.same(*needed, *map(as_ntz, needed[:5]))


def false_instant_bounds(spark, binary, tmp):
    """Bounds of INT96 in a footer and in the log that are false. Parquet doesn't define them, so nothing may go by them."""
    table = tmp / "false-instant-bounds"
    write_instants(spark, table, "INT96", "CORRECTED", "id, TIMESTAMP'2020-01-01' AS t FROM range(1)")
    old, epoch = [nanos.to_bytes(8, "little") + day.to_bytes(4, "little") for day, nanos in (at("1500-01-01"), at("1970-01-01"))]
    # PyArrow writes bounds of fixed bytes, and only the types in the footer tell those from INT96.
    data = pa.table({"id": pa.array([1, 2], pa.int64()), "t": pa.array([old, epoch], pa.binary(12))})
    put_file(spark, table, data, {VERSION_KEY: b"4.1.1"}, compression="none", use_dictionary=False)

    def change(footer):
        footer = replaced(footer, b"\x15\x0e\x15\x18\x15\x02\x18\x01t", b"\x15\x06\x15\x18\x15\x02\x18\x01t")
        # The column's own type, before its encodings and its path.
        kind = re.compile(rb"\x15\x0e(\x19.{2,5}\x19\x18\x01t)", re.DOTALL)
        assert len(kind.findall(footer)) == 1
        footer = kind.sub(lambda found: b"\x15\x06" + found[1], footer)
        assert old in footer
        return footer.replace(old, epoch)

    rewrite_footers(spark, table, change)
    (path,) = data_files(table)
    content = path.read_bytes()
    start = len(content) - 8 - int.from_bytes(content[-8:-4], "little")
    assert pq.read_metadata(path).schema.column(1).physical_type == "INT96" and old in content[:start] and old not in content[start:] and content[start:].count(b"\x0c" + epoch) >= 2
    earlier, later = f"SELECT id FROM t WHERE t.t < {utc('1900-01-01 00:00:00')}", f"SELECT id FROM t WHERE t.t >= {utc('1900-01-01 00:00:00')}"
    ends = "SELECT min(t.t) AS a, max(t.t) AS b FROM t"
    expected = [({"id": 1}, earlier), ({"id": 2}, later)]
    for row, sql in expected:
        assert [r.asDict() for r in spark.sql(sql.replace("FROM t", f"FROM delta.`{table}` t")).collect()] == [row]
    Moments(spark, binary, table).same(earlier, later, ends)
    # Spark would go by what the log says, so its answers are those from before.
    moment = "1970-01-01T00:00:00.000Z"
    stats = {"numRecords": 2, "minValues": {"id": 1, "t": moment}, "maxValues": {"id": 2, "t": moment}, "nullCount": {"id": 0, "t": 0}}
    rewrite_adds(spark, table, lambda add: [{**add, "stats": json.dumps(stats)}])
    for trust in (False, True):
        for row, sql in expected:
            query(binary, sql.replace("FROM t", f"FROM {scan(table, 'latest', trust)} t"), [row])
        query(binary, f"SELECT epoch_us(min(t)) AS a, epoch_us(max(t)) AS b FROM {scan(table, 'latest', trust)}", [{"a": (at("1500-01-01")[0] - EPOCH_DAY) * 86400 * 10**6, "b": 0}])


def false_long_bounds(spark, binary, tmp):
    """Exact bounds of INT64 timestamps in a footer that are false. They don't hide a value that can't be read, unless the file is new and annotated as the Delta type is."""
    most, early = 2**63 - 1, -5364662400000
    both, new, old = ("t", "n"), {VERSION_KEY: b"4.1.1"}, {VERSION_KEY: b"2.4.8"}
    for name, unit, zone, form, keys, values, columns in (
        ("local", "us", None, "new", new, (most, -most, 0), ("t",)), ("utc", "us", "UTC", "both", new, (most, -most, 0), ("n",)), ("utc-new", "us", "UTC", "new", {}, (most, -most, 0), ("n",)),
        ("older", "us", "UTC", "older", new, (most, -most, 0), both), ("old-utc", "us", "UTC", "both", old, (most, -most, 0), both), ("old-local", "us", None, "new", old, (most, -most, 0), both),
        ("old-ms", "ms", "UTC", "both", old, (early, 0, 1000), ("t",)), ("old-ms-local", "ms", None, "new", old, (early, 0, 1000), ("t",)), ("old-ms-older", "ms", "UTC", "older", {**new, LEGACY_KEY: b""}, (early, 0, 1000), ("t",)),
        ("old-us", "us", "UTC", "both", old, (early * 1000, 0, 1000), ("t",)), ("old-us-local", "us", None, "new", old, (early * 1000, 0, 1000), ("t",)), ("old-us-older", "us", "UTC", "older", old, (early * 1000, 0, 1000), ("t",)),
    ):
        table = tmp / f"false-long-bounds-{name}"
        write_instants(spark, table, "TIMESTAMP_MICROS", "CORRECTED", """id, TIMESTAMP'2020-01-01' AS t, TIMESTAMP_NTZ'2020-01-01' AS n, id AS x, named_struct('t', TIMESTAMP'2020-01-01') AS s, array(TIMESTAMP'2020-01-01') AS l,
            map(TIMESTAMP'2020-01-01', TIMESTAMP'2020-01-01') AS m FROM range(1)""")
        put_longs(spark, table, values, unit, zone, form, keys)
        least, last = min(values), max(values)

        def change(footer):
            for real, claimed in ((least, -2000), (last, 2000)):
                found = b"\x08" + real.to_bytes(8, "little", signed=True)
                assert footer.count(found) == 10, footer.count(found)
                footer = footer.replace(found, b"\x08" + claimed.to_bytes(8, "little", signed=True))
            assert footer.count(b"\x11\x11\x00") >= 6
            return footer

        rewrite_footers(spark, table, change)
        bad = [i for i, v in enumerate(values) if abs(v) == most or v < -3000]
        fine = [i for i in range(3) if i not in bad]
        why = OLD_INSTANT if early in values or early * 1000 in values else RESERVED_INSTANT
        # Without bounds in the log, and with false ones.
        stats = {"numRecords": 3, "minValues": {"t": "1970-01-01T00:00:00.000Z"}, "maxValues": {"t": "1970-01-01T00:00:00.002Z"}, "nullCount": {"t": 0, "n": 0}}
        for log in (None, json.dumps(stats)):
            rewrite_adds(spark, table, lambda add: [{**add, "stats": log}])
            for trust in (False, True):
                source = f"FROM {scan(table, 'latest', trust)} t"
                for c in columns:
                    nested = ["t.l[1]", "t.s.t"] if c == "t" else []
                    for value in [f"t.{c}", f"epoch_us(t.{c})", f"min(t.{c})", f"max(t.{c})", *nested]:
                        Moments.attempt(table, query, binary, f"SELECT {value} AS v {source}", error=why)
                    Moments.attempt(table, query, binary, f"SELECT t.{c} AS v {source} WHERE id = {bad[0]}", error=why)
                    rows = [{"id": i, "v": values[i] * (1000 if unit == "ms" else 1)} for i in fine]
                    Moments.attempt(table, query, binary, f"SELECT id, epoch_us(t.{c}) AS v {source} WHERE id IN ({', '.join(map(str, fine))})", rows)


def put_sorted(spark, table, files, unit, zone, form, keys, descending, claims):
    """Files of row groups with one timestamp each, which say that they are sorted by it. `claims` has other bounds for some, as exact as the rest."""
    for path in data_files(table):
        path.unlink()
    names = []
    for i, groups in enumerate(files):
        name = f"part-{i:05}.parquet"
        size = len(groups[0])
        values = [v for group in groups for v in group]
        data = pa.table({"id": pa.array([i * 100_000 + k for k in range(len(values))], pa.int64()), "t": pa.array(values, pa.int64()).cast(pa.timestamp(unit, zone))})
        pq.write_table(data.replace_schema_metadata(keys), table / name, row_group_size=size, sorting_columns=[pq.SortingColumn(1, descending=descending)], use_dictionary=False, compression="none", write_page_index=True, data_page_size=1024, write_batch_size=100)
        content = (table / name).read_bytes()
        for real, claimed in claims.items():
            # In the footer, in page headers and in the page index. Values of a page have no length before them.
            content = content.replace(b"\x08" + real.to_bytes(8, "little", signed=True), b"\x08" + claimed.to_bytes(8, "little", signed=True))
        start = len(content) - 8 - int.from_bytes(content[-8:-4], "little")
        footer = annotated(content[start:-8], unit, zone, form, 1)
        (table / name).write_bytes(content[:start] + footer + len(footer).to_bytes(4, "little") + b"PAR1")
        found = pq.ParquetFile(table / name)
        assert found.read(["t"])["t"].cast(pa.int64()).to_pylist() == values
        for g, group in enumerate(groups):
            group_of = found.metadata.row_group(g)
            claimed = claims.get(group[0], group[0])
            assert group_of.sorting_columns and group_of.num_rows == size and footer.count(b"\x08" + claimed.to_bytes(8, "little", signed=True)) >= 2
        names.append(name)
    rewrite_adds(spark, table, lambda add: [{**add, "path": name, "size": (table / name).stat().st_size, "stats": None} for name in names])


def sorted_files(spark, binary, tmp):
    """Sorted files and row groups can be read one after the other until there are enough rows. That goes by their bounds, and so doesn't suit a file whose timestamps have to be looked at."""
    most, early = 2**63 - 1, -5364662400000
    new, old = {VERSION_KEY: b"4.1.1"}, {VERSION_KEY: b"2.4.8"}
    templates = {}
    for typ, literal in (("timestamp", "TIMESTAMP"), ("timestamp_ntz", "TIMESTAMP_NTZ")):
        templates[typ] = tmp / f"sorted-{typ}"
        write_instants(spark, templates[typ], "TIMESTAMP_MICROS", "CORRECTED", f"id, {literal}'2020-01-01' AS t FROM range(1)")

    def put(name, typ, *rest):
        table = tmp / f"sorted-{name}"
        shutil.copytree(templates[typ], table)
        put_sorted(spark, table, *rest)
        return table

    layouts = {"files": lambda a, b, c: [[a], [b], [c]], "groups": lambda a, b, c: [[a, b, c]], "both": lambda a, b, c: [[a, b], [c]]}
    forms = (
        ("ntz-utc", "timestamp_ntz", "us", "UTC", "both", new), ("ntz-utc-new", "timestamp_ntz", "us", "UTC", "new", {}), ("ntz-older", "timestamp_ntz", "us", "UTC", "older", new),
        ("ntz-mixed", "timestamp_ntz", "us", "UTC", "both", new), ("ntz-old", "timestamp_ntz", "us", None, "new", old), ("ntz-old-utc", "timestamp_ntz", "us", "UTC", "both", old),
        ("local", "timestamp", "us", None, "new", new), ("older", "timestamp", "us", "UTC", "older", {}), ("old", "timestamp", "us", "UTC", "both", old), ("old-ms", "timestamp", "ms", "UTC", "both", old),
    )
    for (name, typ, unit, zone, form, keys), descending, (layout, files), size in itertools.product(forms, (False, True), layouts.items(), (1, 3000)):
        if size == 1 and layout != "files" or name == "ntz-mixed" and layout != "files":
            continue
        sign = -1 if descending else 1
        # As the last of all by its bounds, it would be left out. It comes first. A late value isn't of the old calendar.
        if name in ("old", "old-ms") and not descending:
            bad, why = early * (1 if unit == "ms" else 1000), OLD_INSTANT
        elif unit == "ms":
            continue
        else:
            bad, why = -most * sign, RESERVED_INSTANT
        table = put(f"{name}-{'desc' if descending else 'asc'}-{layout}-{size}", typ, files([0] * size, [1000 * sign] * size, [bad] * size), unit, zone, form, keys, descending, {bad: 2000 * sign})
        if name == "ntz-mixed":
            # Only the last file has to be looked at.
            checked = (table / "part-00002.parquet").read_bytes()
            put_sorted(spark, table, files([0] * size, [1000 * sign] * size, [bad] * size), unit, None, "new", new, descending, {bad: 2000 * sign})
            (table / "part-00002.parquet").write_bytes(checked)
            rewrite_adds(spark, table, lambda add: [{**add, "path": path.name, "size": path.stat().st_size} for path in data_files(table)])
        way = "DESC NULLS LAST" if descending else "ASC NULLS LAST"
        end = "max" if descending else "min"
        past = f"t.t {'>' if descending else '<'} {'TIMESTAMPTZ' if typ == 'timestamp' else 'TIMESTAMP'} '{'2100' if descending else '1900'}-01-01 00:00:00{'+00' if typ == 'timestamp' else ''}'"
        epoch = "TIMESTAMPTZ '1500-01-01 00:00:00+00'" if typ == "timestamp" else "TIMESTAMP '1500-01-01 00:00:00'"
        asked = []
        for trust in (False, True):
            source = f"FROM {scan(table, 'latest', trust)} t"
            asked += [
                f"SELECT t.t AS v {source} ORDER BY t.t {way} LIMIT 1", f"SELECT t.id, t.t AS v {source} ORDER BY t.t {way}, t.id LIMIT 2", f"SELECT t.t AS v {source} ORDER BY t.t {way} LIMIT 1 OFFSET 1", f"SELECT t.id {source} ORDER BY t.t {way} LIMIT 1",
                f"SELECT t.t AS v {source} ORDER BY t.t {way}", f"SELECT {end}(t.t) AS v {source}", f"SELECT t.t AS v, count(*) AS n {source} GROUP BY t.t", f"SELECT count(DISTINCT t.t) AS n {source}",
                f"SELECT count(*) AS n {source} WHERE {past}", f"SELECT t.id {source} WHERE {past} ORDER BY t.t {way} LIMIT 1", f"SELECT t.id {source} JOIN (SELECT {epoch} AS k) x ON t.t = x.k",
            ]
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda sql: Moments.attempt(table, query, binary, sql, error=why), asked))
    # True bounds, in ordinary files and in ones with the other annotation.
    for typ, zone, other in (("timestamp_ntz", None, "UTC"), ("timestamp", "UTC", None)):
        for descending, (layout, files) in itertools.product((False, True), layouts.items()):
            sign = -1 if descending else 1
            blocks = [[v * sign + 1577836800000000] * 3000 for v in (0, 1000, 2000)]
            direct = put(f"{typ}-{descending}-{layout}", typ, files(*blocks), "us", zone, "both" if zone else "new", new, descending, {})
            checked = put(f"{typ}-{descending}-{layout}-checked", typ, files(*blocks), "us", other, "both" if other else "new", new, descending, {})
            for table in (direct, checked):
                queries = [f"SELECT t.t AS v FROM t ORDER BY t.t {way} LIMIT {n}" for way in ("ASC NULLS LAST", "DESC NULLS LAST") for n in (1, 3001, 7000)]
                Moments(spark, binary, table).same(*queries, *(f"SELECT t.t AS v FROM t ORDER BY t.t {way}" for way in ("ASC NULLS LAST", "DESC NULLS LAST")), "SELECT t.t AS v, count(*) AS n FROM t GROUP BY t.t", "SELECT min(t.t) AS a, max(t.t) AS b FROM t")
                # Only files that need no look are read in their own order. `timestamp` never was.
                told = subprocess.run([binary, "--no-init", "--stats", f"SELECT t FROM {scan(table, 'latest', False)} ORDER BY t {'DESC NULLS LAST' if descending else 'ASC NULLS LAST'} LIMIT 1"], capture_output=True, text=True, check=True, timeout=60)
                if ("(sort-elim)" in told.stdout + told.stderr) != (table == direct and typ == "timestamp_ntz"):
                    Moments.failed.append(f"{table.name}: read in its own order, or not, against what is expected")


def annotated_instants(spark, binary, tmp):
    """INT64 as milliseconds or microseconds, of UTC or not, with both annotations or one of them, in columns of both types."""
    size = 1500
    for unit, code in (("ms", 9), ("us", 10)):
        for zone in ("UTC", None):
            for form in ("both", "new", "older") if zone else ("both", "new"):
                table = tmp / f"annotated-{unit}-{zone}-{form}"
                write_instants(spark, table, "TIMESTAMP_MICROS", "CORRECTED", "id, TIMESTAMP'2020-01-01' AS t, TIMESTAMP_NTZ'2020-01-01' AS n, id AS x FROM range(1)")
                by = 1 if unit == "ms" else 1000
                values = [[-62135596800000, -2208988800001, -1, 0, 1577836800000, 253402300799999, None][i % 7] for i in range(size)]
                stamps = pa.array([None if v is None else v * by for v in values], pa.int64()).cast(pa.timestamp(unit, zone))
                data = pa.table({"id": pa.array(range(size), pa.int64()), "t": stamps, "n": stamps, "x": pa.array([i % 11 for i in range(size)], pa.int64())})
                put_file(spark, table, data, {}, row_group_size=400, store_schema=False, use_dictionary=zone is None)

                def change(footer):
                    for name in (b"t", b"n"):
                        head = b"\x18\x01" + name
                        old = bytes([0x25, 2 * code])
                        logical = bytes([0x8C, 0x11 if zone else 0x12, 0x1C, 0x1C if unit == "ms" else 0x2C, 0, 0, 0, 0])
                        whole = head + old + b"\x4c" + logical
                        footer = replaced(footer, whole, {"new": head + b"\x6c" + logical, "older": head + old}[form])
                    return footer

                # PyArrow leaves the older annotation out where it would say too much.
                if zone is None:
                    (path,) = data_files(table)
                    if bytes([0x25, 2 * code]) + b"\x4c" not in path.read_bytes():
                        if form == "both":
                            continue
                        form = "both"
                if form != "both":
                    rewrite_footers(spark, table, change)
                q = Moments(spark, binary, table)
                q.same(*(OF_INSTANT if unit == "ms" else OF_INSTANT[:9]))
                q.same(*map(as_ntz, OF_INSTANT[:9] if zone else OF_INSTANT))
    table = tmp / "annotated-far"
    write_instants(spark, table, "TIMESTAMP_MICROS", "CORRECTED", "id, TIMESTAMP'2020-01-01' AS t, TIMESTAMP_NTZ'2020-01-01' AS n FROM range(1)")
    far = pa.array([0, 2**62], pa.int64()).cast(pa.timestamp("ms", "UTC"))
    put_file(spark, table, pa.table({"id": pa.array([0, 1], pa.int64()), "t": far, "n": far}), {}, store_schema=False)
    for column in ("t", "n"):
        for trust in (False, True):
            source = scan(table, "latest", trust)
            query(binary, f"SELECT {column} FROM {source}", error=f"column {column}{FAR_INSTANT}")
            query(binary, f"SELECT id, epoch_us({column}) AS v FROM {source} WHERE id = 0", [{"id": 0, "v": 0}])
    for name, stored in (("nanoseconds", pa.array([1500], pa.int64()).cast(pa.timestamp("ns", "UTC"))), ("unannotated", pa.array([1500], pa.int64()))):
        table = tmp / name
        write_instants(spark, table, "TIMESTAMP_MICROS", "CORRECTED", "TIMESTAMP'2020-01-01' AS t, TIMESTAMP_NTZ'2020-01-01' AS n FROM range(1)")
        put_file(spark, table, pa.table({"t": stored, "n": stored}), {}, store_schema=False)
        for column in ("t", "n"):
            try:
                spark.sql(f"SELECT {column} FROM delta.`{table}`").collect()
                raise AssertionError(f"Spark reads {name} as {column}")
            except AssertionError:
                raise
            except Exception:
                query(binary, f"SELECT {column} FROM {scan(table, 'latest', False)}", error="is of another type than")


def mixed_instants(spark, binary, tmp):
    """Files of all three types in one table, with deletion vectors, an earlier version and joins from one to another."""
    for layout in ("flat", "mapped"):
        table = tmp / f"mixed-instants-{layout}"
        rows = """id, CASE id % 500 WHEN 0 THEN TIMESTAMP'0001-01-01 00:00:00+00:00' WHEN 1 THEN TIMESTAMP'9999-12-31 23:59:59.999+00:00' WHEN 2 THEN NULL
            ELSE timestamp_millis(-2208988800000 + (id % 400) * 86399999) END AS t, TIMESTAMP_NTZ'1500-01-01 00:00:00' AS n, id % 7 AS x"""
        extra = ", 'delta.columnMapping.mode'='name'" if layout == "mapped" else ""
        write_instants(spark, table, "INT96", "CORRECTED", f"{rows} FROM range(0, 2000, 1, 1)", properties=f"TBLPROPERTIES ('delta.enableDeletionVectors'='true'{extra})")
        for kind, start in (("TIMESTAMP_MILLIS", 2000), ("TIMESTAMP_MICROS", 4000)):
            spark.conf.set(TIMESTAMP_TYPE, kind)
            spark.sql(f"INSERT INTO delta.`{table}` SELECT /*+ COALESCE(1) */ {rows} FROM range({start}, {start + 2000}, 1, 1)")
        spark.conf.set(TIMESTAMP_TYPE, "TIMESTAMP_MICROS")
        queries = (
            *OF_INSTANT[:-1], "SELECT t.t AS v, id FROM t ORDER BY t.t DESC NULLS LAST, id",
            "SELECT t.id, o.id AS i FROM t JOIN (SELECT id, t.t AS k FROM t WHERE id >= 2000 AND id < 2100) o ON t.t = o.k WHERE t.id < 2000",
            "SELECT t.id, o.id AS i FROM t JOIN (SELECT id, t.t AS k FROM t WHERE id < 100) o ON t.t = o.k WHERE t.id >= 2000",
        )
        Moments(spark, binary, table).same(*queries)
        spark.sql(f"DELETE FROM delta.`{table}` WHERE id % 3 = 0")
        (commit,) = (table / "_delta_log").glob("*3.json")
        assert sum('"deletionVector"' in line and '"add"' in line for line in commit.read_text().splitlines()) == 3
        Moments(spark, binary, table).same(*queries)
        Moments(spark, binary, table, 1).same("SELECT id, t.t AS v FROM t", "SELECT min(t.t) AS a, max(t.t) AS b FROM t")
        Moments(spark, binary, table, 0).same("SELECT id, t.t AS v FROM t", "SELECT t.t AS v, count(*) AS n FROM t GROUP BY t.t")


def remote_instants(spark, binary, tmp):
    """The same over S3, where a filter's columns are read first. A filter then has to keep what can't be read for the second look."""
    size = 20000
    table = tmp / "remote-instants"
    write_instants(spark, table, "INT96", "CORRECTED", "id, TIMESTAMP'2020-01-01' AS t, 1L AS x, 'x' AS y FROM range(1)")
    fine = [v for v in READABLE if v is not None]
    store = Store("KEYS3")
    setup = "CREATE SECRET a (TYPE s3, KEY_ID 'KEYS3', SECRET 's', REGION 'us-east-1', ENDPOINT '{}', URL_STYLE 'path'); ".format(store.address)
    try:
        for dictionary in (False, True):
            rows = [at("1700-01-01") if i == 12345 else fine[i % len(fine)] for i in range(size)]
            put_int96(spark, table, {"id": pa.array(range(size), pa.int64()), "t": rows, "x": pa.array([100 if i == 12345 else i % 11 for i in range(size)], pa.int64()), "y": pa.array([f"text {i * 7919 % size}" for i in range(size)])},
                      {VERSION_KEY: b"2.4.8"}, row_group_size=5000, use_dictionary=dictionary)
            store.reset()
            store.put_tree("lake/t", table)
            for sql, fails in (
                (f"SELECT id, y FROM t WHERE t = {utc('2020-01-01 00:00:00')}", False), (f"SELECT id, t, y FROM t WHERE t >= {utc('1950-01-01 00:00:00')} AND x = 3", False),
                (f"SELECT id, y FROM t WHERE t < {utc('1900-01-02 00:00:00')} AND x < 50", False), (f"SELECT id, y FROM t WHERE t < {utc('1900-01-02 00:00:00')}", True),
                (f"SELECT y FROM t WHERE t < {utc('1900-01-02 00:00:00')} AND x = 100", True), ("SELECT t, count(*) AS n FROM t WHERE x < 50 GROUP BY t", False), ("SELECT min(t) AS a, max(t) AS b FROM t", True),
                ("SELECT t, y FROM t WHERE x < 50 ORDER BY t, id LIMIT 10", False), ("SELECT t, y FROM t ORDER BY t DESC, id LIMIT 10", True), ("SELECT count(t) AS n FROM t", False),
            ):
                expected = spark.sql(sql.replace("FROM t", f"FROM delta.`{table}`")).toArrow()
                for trust in ("false", "true"):
                    mine = sql.replace("FROM t", f"FROM read_delta('s3://lake/t', immutable => true, trust_log_stats => {trust})")
                    if fails:
                        query(binary, setup + mine, error=f"column t{OLD_INSTANT}")
                    else:
                        assert multiset(expected) == multiset(rows_of(binary, mine, setup)), mine
            assert any(a.key.endswith(".parquet") for a in store.asked) and not store.wrong, store.wrong
    finally:
        store.close()


def old_calendar(spark, binary, tmp, failures, cases=(legacy_writes, spark_2_footers, group_statistics, crafted_footers, many_dates, many_files, stored_dates, stored_nested_dates,
                                                     unused_dates, bloom_filters, proven_dates, mixed_files, log_bounds, remote_dates, written_instants, stored_instants, unread_instants, unread_longs, false_instant_bounds, false_long_bounds, sorted_files,
                                                     annotated_instants, mixed_instants, remote_instants)):
    for case in cases:
        Moments.failed.clear()
        try:
            case(spark, binary, tmp)
            assert not Moments.failed, "\n\n".join(Moments.failed)
            print("PASS", case.__name__, flush=True)
        except Exception:
            logging.getLogger(__name__).exception("FAIL %s %s", case.__name__, "\n\n".join(Moments.failed))
            failures.append(case.__name__)


def run(binary):
    if not __debug__:
        raise RuntimeError("Assertions must be enabled")
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("Delta Blood differential")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.parquet.block.size", "16384")
        # Spark's default is INT96, which has its own cases.
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    failures = []
    logger = logging.getLogger(__name__)
    try:
        with TemporaryDirectory() as tmp:
            required_nested(spark, binary, Path(tmp).resolve() / "required_nested")
            for fmt, cases in [("json", ["dv", "nested", "v2", "both"]), ("parquet", ["v2", "both"])]:
                for case in cases:
                    table = Path(tmp).resolve() / f"projections-{case}-{fmt}"
                    try:
                        projections(spark, binary, table, case, fmt)
                    except Exception:
                        logger.exception("FAIL %s", table.name)
                        failures.append(table.name)
            spark.conf.set("spark.databricks.delta.checkpoint.partSize", "10000")
            spark.conf.set("spark.databricks.delta.checkpointV2.topLevelFileFormat", "json")
            writers = {f.__name__: f for f in (required, dense, pruning, scalars, mapping, partitions)}
            writers.update({f"nested-{policy}": nested for policy in ("classic", "json", "parquet")})
            for case in (*writers, "classic", "json", "parquet"):
                table = Path(tmp).resolve() / case
                try:
                    exercise(spark, binary, table, writers.get(case), failures)
                except Exception:
                    logger.exception("FAIL %s", case)
                    failures.append(case)
            old_calendar(spark, binary, Path(tmp).resolve(), failures)
            # The coordinator stays registered in this session, so its case is the last one.
            for case in ("vacuum", "coordinated"):
                table = Path(tmp).resolve() / case
                try:
                    if case == "vacuum":
                        exercise(spark, binary, table, vacuum, failures)
                    else:
                        coordinated(spark, binary, table, failures)
                except Exception:
                    logger.exception("FAIL %s", case)
                    failures.append(case)
    finally:
        spark.stop()
    finish(failures)


if __name__ == "__main__":
    if sys.argv[2:3] == ["--changed-row"]:
        table = Path(sys.argv[3])
        failures = []
        verify(sys.argv[1], table, 0, "", pq.read_table(table.parent / "altered.parquet"), failures)
        finish(failures)
    else:
        run(sys.argv[1])
