"""Check the decimal tables that Spark wrote and the files in other encodings, or write them anew: see README.md.

decimals.json has their columns and rows for each version, written by hand. The check reads the live files of a version, as the
log's JSON commits name them, with PyArrow alone.
"""
import argparse
from decimal import Decimal
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parent
TABLES = json.loads((ROOT / "decimals.json").read_text(encoding="utf-8"))
DELTA = "io.delta:delta-spark_4.1_2.13:4.1.0"
SQL = {"long": "BIGINT", "string": "STRING"}

# How a file stores a decimal(9,2) with its bytes for each value, and whether the reader takes it.
ENCODINGS = {
    "int32": (("INT32", 0), True), "int64": (("INT64", 0), True), "fixed4": (("FIXED_LEN_BYTE_ARRAY", 4), True),
    "bytes": (("BYTE_ARRAY", 0), False), "fixed3": (("FIXED_LEN_BYTE_ARRAY", 3), False),
}


def encoded(name):
    """The rows of an encoding's file. Three bytes have no room for nine digits."""
    return ["-5.25", None, "0.01", "-83886.08" if name == "fixed3" else "-9999999.99", "83886.07" if name == "fixed3" else "9999999.99"]


def values(version):
    """The rows with Python's exact decimals."""
    decimals = [t.startswith("decimal") for t in version["schema"].values()]
    return [[Decimal(v) if d and v is not None else v for v, d in zip(row, decimals)] for row in version["rows"]]


def build(root):
    from pyspark.sql import SparkSession
    root.mkdir(parents=True, exist_ok=False)
    with TemporaryDirectory() as temp:
        spark = (SparkSession.builder.master("local[1]").appName("decimals")
                 .config("spark.jars.packages", DELTA).config("spark.jars.ivy", f"{temp}/ivy")
                 .config("spark.sql.warehouse.dir", f"{temp}/warehouse").config("spark.ui.enabled", "false")
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())

        def frame(version, after=0):
            schema = ", ".join(f"{n} {SQL.get(t, t)}" for n, t in version["schema"].items())
            return spark.createDataFrame(values(version)[after:], schema).coalesce(1).write.format("delta")

        plain, mapped = TABLES["decimals"], TABLES["decimals_mapped"]
        path = str(root / "decimals")
        frame(plain[0]).save(path)
        frame(plain[1], len(plain[0]["rows"])).mode("append").option("mergeSchema", "true").save(path)
        frame(plain[2]).mode("overwrite").option("overwriteSchema", "true").save(path)
        path = str(root / "decimals_mapped")
        frame(mapped[0]).option("delta.columnMapping.mode", "name").option("delta.minReaderVersion", "2").option("delta.minWriterVersion", "5").save(path)
        spark.sql(f"ALTER TABLE delta.`{path}` RENAME COLUMN price TO cost")
        spark.stop()
    # Checksums of Hadoop's local file system, which aren't part of a table.
    for f in root.rglob(".*.crc"):
        f.unlink()


def stored(precision):
    """How Spark's Parquet writer stores a decimal: by its precision."""
    if precision <= 9:
        return ("INT32", 0)
    if precision <= 18:
        return ("INT64", 0)
    width = next(n for n in range(9, 17) if 10**precision <= 2 ** (8 * n - 1))
    return ("FIXED_LEN_BYTE_ARRAY", width)


def check(root):
    import pyarrow.parquet as pq
    for name, versions in TABLES.items():
        table = root / name
        live, fields = {}, []
        assert len(list((table / "_delta_log").glob("*.json"))) == len(versions)
        for number, version in enumerate(versions):
            log = table / "_delta_log" / f"{number:020d}.json"
            for action in map(json.loads, log.read_text(encoding="utf-8").splitlines()):
                if "metaData" in action:
                    fields = json.loads(action["metaData"]["schemaString"])["fields"]
                if "remove" in action:
                    del live[unquote(action["remove"]["path"])]
                if "add" in action:
                    live[unquote(action["add"]["path"])] = action["add"]
            assert {f["name"]: f["type"] for f in fields} == version["schema"], (name, number, fields)
            physical = [f["metadata"].get("delta.columnMapping.physicalName", f["name"]) for f in fields]
            assert all((p != f["name"]) == (name == "decimals_mapped") for p, f in zip(physical, fields))
            rows = []
            for path in live:
                file = pq.ParquetFile(table / path)
                columns = {c.name: c for c in map(file.schema.column, range(len(file.schema)))}
                for p, f in zip(physical, fields):
                    if (m := re.fullmatch(r"decimal\((\d+),(\d+)\)", f["type"])) and p in columns:
                        c, digits, scale = columns[p], int(m[1]), int(m[2])
                        assert (c.logical_type.type, c.precision, c.scale) == ("DECIMAL", digits, scale)
                        assert (c.physical_type, c.length) == stored(digits), (path, p, c)
                rows += [[row.get(p) for p in physical] for row in file.read().to_pylist()]
            # As text, too: Python's 1.5 and 1.50 are equal.
            assert repr(sorted(rows)) == repr(values(version)), (name, number, rows)
            print(name, number, "=>", len(rows), "rows in", len(live), "files")


def annotated(file, digits, scale):
    """Says in the footer of `file` that its one column is a decimal. PyArrow writes no decimal in such a type itself."""
    whole = file.read_bytes()
    size = int.from_bytes(whole[-8:-4], "little")
    footer = whole[-8 - size:-8]
    # The end of a schema element in Thrift: field 4, the name, and nothing after it. Fields 6 to 8 are added: DECIMAL, scale, precision.
    name = bytes([0x18, 5]) + b"price"
    assert footer.count(name + b"\0") == 1
    footer = footer.replace(name + b"\0", name + bytes([0x25, 10, 0x15, 2 * scale, 0x15, 2 * digits, 0]))
    file.write_bytes(whole[:-8 - size] + footer + len(footer).to_bytes(4, "little") + b"PAR1")


def encode(root):
    """The same decimal(9,2) in each type that Parquet allows for it, and in one with too few bytes, which holds smaller values."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    root.mkdir(parents=True, exist_ok=False)
    for name, (kind, _) in ENCODINGS.items():
        rows = [None if v is None else Decimal(v) for v in encoded(name)]
        whole = [None if v is None else int(v.scaleb(2)) for v in rows]
        if name == "fixed4":
            values = pa.array(rows, pa.decimal128(9, 2))
        elif name.startswith("int"):
            values = pa.array(whole, pa.int32() if name == "int32" else pa.int64())
        else:
            width = 3 if name == "fixed3" else 4
            values = pa.array([None if v is None else v.to_bytes(width, "big", signed=True) for v in whole], pa.binary(width if name == "fixed3" else -1))
        file = root / f"{name}.parquet"
        pq.write_table(pa.table({"price": values}), file, store_schema=False)
        if name != "fixed4":
            annotated(file, 9, 2)


def check_encodings(root):
    import pyarrow.parquet as pq
    for name, (kind, _) in ENCODINGS.items():
        file = pq.ParquetFile(root / f"{name}.parquet")
        c = file.schema.column(0)
        assert (c.name, c.physical_type, c.length, c.logical_type.type, c.precision, c.scale) == ("price", *kind, "DECIMAL", 9, 2), (name, c)
        got = [None if v is None else format(v, "f") for v in file.read()["price"].to_pylist()]
        assert got == encoded(name), (name, got)
        print(name, "=>", len(got), "rows as", kind[0], kind[1] or "")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run without -O so validation is enabled")
    cli = argparse.ArgumentParser(description=__doc__)
    action = cli.add_mutually_exclusive_group()
    action.add_argument("--generate", type=Path, help="have Spark write the tables to a new directory")
    action.add_argument("--check", type=Path, help="check the tables in another directory")
    args = cli.parse_args()
    root = (args.generate or args.check or ROOT).resolve()
    if args.generate:
        build(root)
        encode(root / "decimal_encodings")
    check(root)
    check_encodings(root / "decimal_encodings")
    print("PASS")
