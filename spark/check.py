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


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "fixtures"))
from check_iceblood import query
from check_nested import required_children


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


def multiset(table):
    columns = []
    for col in table.columns:
        # Compare the exported bits, including signed zero, infinities and NaN-ness.
        # COPY can canonicalize double NaN 7ff8000000000abc to 7ff8000000000000,
        # so the original stored payload cannot be established through this interface.
        if pa.types.is_floating(col.type):
            col = col.combine_chunks().view(pa.binary(col.type.byte_width))
        values = col.to_pylist()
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
        # Delta Blood does not yet support Spark's default INT96 timestamps.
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
