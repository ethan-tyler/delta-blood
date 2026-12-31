"""Compare the integrated CLI with fresh Spark Delta tables (Spark 4.1.1, Delta 4.2.0).

Run with spark-submit and a matching Delta connector on its classpath.
"""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from check_iceblood import query, source


def exercise(spark, binary, table, kind, manifest):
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
        changes = (log / f"{1:020}.json").read_text().splitlines()
        assert any(json.loads(line).get("add", {}).get("deletionVector") for line in changes)
    if v2:
        assert list(log.glob(f"{2:020}.checkpoint.*.{manifest}"))
        assert list((log / "_sidecars").glob("*.parquet"))
    else:
        assert (log / f"{2:020}.checkpoint.parquet").is_file()

    for version in range(4):
        columns = "id, info.x as x, items[0] as a, labels['k'] as b" if nested else "id"
        sql = f"SELECT {columns} FROM {name} VERSION AS OF {version} ORDER BY id"
        expected = [row.asDict() for row in spark.sql(sql).collect()]
        columns = columns.replace("items[0]", "items[1]")
        scan = source(table, version)
        for without in [False, True]:
            query(binary, f"SELECT {columns} FROM {scan} ORDER BY id", expected, without=without)
            query(binary, f"SELECT count(*) AS n, sum(id) AS s FROM {scan}",
                  [dict(n=len(expected), s=sum(row["id"] for row in expected))], without=without)
            query(binary, f"SELECT {columns} FROM {scan} WHERE id >= 40 ORDER BY id LIMIT 15",
                  [row for row in expected if row["id"] >= 40][:15], without=without)
    print("PASS", kind, manifest if v2 else "classic", "24 comparisons", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    session = (SparkSession.builder.master("local[2]").appName("Delta Blood qualification")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.databricks.delta.snapshotPartitions", "2")
               .config("spark.ui.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("WARN")
    try:
        with TemporaryDirectory() as tmp:
            for fmt, cases in [("json", ["dv", "nested", "v2", "both"]), ("parquet", ["v2", "both"])]:
                session.conf.set("spark.databricks.delta.checkpointV2.topLevelFileFormat", fmt)
                if fmt == "parquet":
                    session.conf.set("spark.databricks.delta.checkpoint.partSize", "1")
                for case in cases:
                    exercise(session, str(args.binary.resolve()), Path(tmp).resolve() / f"{case}-{fmt}", case, fmt)
    finally:
        session.stop()
