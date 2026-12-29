"""Check bundled Delta snapshots or regenerate them in a new directory."""
import argparse
import json
from pathlib import Path
from shutil import copytree
from urllib.parse import unquote

import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable, write_deltalake

# Rows in explicit projection order. The v0 schema has no coupon field.
ROWS = {
    0: [[1, "IN", 100], [2, "OH", 200]],
    1: [[1, "IN", 100, None], [2, "OH", 200, None], [3, "IN", 50, "SAVE"]],
    2: [[1, "IN", 100, None], [2, "OH", 180, "FIX"], [3, "IN", 50, "SAVE"]],
}
COLS = ["order_id", "state", "amount", "coupon"]
TYPES = {"order_id": "long", "state": "string", "amount": "long", "coupon": "string"}
CP = "00000000000000000001.checkpoint.parquet"


CITY = "city=Zürich/a.parquet"


def commit(log, version, actions):
    text = "".join(json.dumps(a, ensure_ascii=False) + "\n" for a in actions)
    (log / f"{version:020d}.json").write_text(text, encoding="utf-8")


def build_city(root):
    """An add in raw Unicode, as some writers have it, then a real delta-rs DELETE, which escapes the same path."""
    p, q = root / "city", root / "city_checkpoint"
    for d in [p / "city=Zürich", p / "_delta_log"]:
        d.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64())}), p / CITY)
    fields = [{"name": n, "type": t, "nullable": True, "metadata": {}}
              for n, t in [("id", "long"), ("city", "string")]]
    commit(p / "_delta_log", 0, [
        {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
        {"metaData": {"id": "11111111-1111-1111-1111-111111111111",
                      "format": {"provider": "parquet", "options": {}},
                      "schemaString": json.dumps({"type": "struct", "fields": fields}),
                      "partitionColumns": ["city"], "configuration": {}, "createdTime": 1}},
        {"add": {"path": CITY, "partitionValues": {"city": "Zürich"},
                 "size": (p / CITY).stat().st_size, "modificationTime": 1, "dataChange": True}}])
    # The checkpoint at 0 replaces commit 0 in the second table.
    copytree(p, q)
    DeltaTable(q).create_checkpoint()
    (q / "_delta_log" / f"{0:020d}.json").unlink()
    DeltaTable(p).delete("id = 1")
    log = f"_delta_log/{1:020d}.json"
    (q / log).write_bytes((p / log).read_bytes())
    for f in p.glob("city=*/part-*.parquet"):
        (q / f.relative_to(p)).parent.mkdir(exist_ok=True)
        (q / f.relative_to(p)).write_bytes(f.read_bytes())


def check_city(p):
    """Reconcile the log by paths decoded once. delta-rs 1.7.0 compares raw paths, so it is no reference at version 1."""
    adds, raw = {}, {}
    for f in (p / "_delta_log").glob("*.checkpoint.parquet"):
        raw[0] = pq.ParquetFile(f).read().to_pylist()
    for f in (p / "_delta_log").glob("*.json"):
        raw[int(f.stem)] = [json.loads(line) for line in f.read_text(encoding="utf-8").splitlines()]
    assert sorted(raw) == [0, 1]
    cases = []
    for version, ids in [(0, [1, 2]), (1, [2])]:
        for a in raw[version]:
            if a.get("remove"):
                assert a["remove"]["path"] != CITY, "The fixture needs two spellings"
                del adds[unquote(a["remove"]["path"], errors="strict")]
            if a.get("add"):
                adds[unquote(a["add"]["path"], errors="strict")] = a["add"]["partitionValues"]
        assert [dict(v) for v in adds.values()] == [{"city": "Zürich"}]
        files = sorted(adds)
        rows = sorted(i for f in files for i in pq.ParquetFile(p / f).read()["id"].to_pylist())
        assert rows == ids, (p, version, rows)
        seen = sorted(DeltaTable(p, version=version).to_pyarrow_table(engine="datafusion")["id"].to_pylist())
        assert version or seen == ids
        print(p.name, version, "=>", rows, "delta-rs", seen)
        cases.append({"table": p.name, "version": version, "ids": ids, "active_files": files})
    return cases


def build(root):
    root.mkdir(parents=True, exist_ok=False)
    p, q = root / "orders", root / "orders_checkpoint"
    write_deltalake(p, pa.table({"order_id": [1, 2], "state": ["IN", "OH"],
                                 "amount": [100, 200]}), partition_by="state")
    write_deltalake(p, pa.table({"order_id": [3], "state": ["IN"], "amount": [50],
                                 "coupon": ["SAVE"]}), mode="append", schema_mode="merge")
    DeltaTable(p).create_checkpoint()
    write_deltalake(p, pa.table({"order_id": [2], "state": ["OH"], "amount": [180],
                                 "coupon": ["FIX"]}), mode="overwrite", predicate="state = 'OH'")
    copytree(p, q)
    # Two copies of one history, each requiring a different replay path.
    (q / "_delta_log" / "00000000000000000000.json").unlink()
    (p / "_delta_log" / CP).unlink()
    (p / "_delta_log" / "_last_checkpoint").unlink()
    build_city(root)


def check_snapshot(p, request):
    version = request if request is not None else 2
    dt = DeltaTable(p, version=request)
    assert dt.version() == version
    assert dt.protocol().min_reader_version == 1
    assert dt.metadata().partition_columns == ["state"]
    cols = COLS if version else COLS[:-1]
    fields = json.loads(dt.schema().to_json())["fields"]
    assert {f["name"]: f["type"] for f in fields} == {c: TYPES[c] for c in cols}
    if version:
        assert next(f["nullable"] for f in fields if f["name"] == "coupon")
    data = dt.to_pyarrow_table(engine="datafusion").to_pylist()
    rows = sorted([[r[k] for k in cols] for r in data])
    assert rows == ROWS[version], (p, request, rows)
    files = sorted(Path(u).relative_to(p).as_posix() for u in dt.file_uris())
    assert len(files) == len(rows) == len(set(files))
    # Cross-check the file payloads using PyArrow without Hive partition inference.
    raw = []
    for f in files:
        table = pq.ParquetFile(p / f).read()
        assert "state" not in table.column_names
        raw.extend([[r.get(k) for k in cols if k != "state"] for r in table.to_pylist()])
    assert sorted(raw) == [[r[0], *r[2:]] for r in rows]
    result = {
        "table": p.name, "requested": request if request is not None else "latest",
        "version": version, "schema_order": [f["name"] for f in fields],
        "projection": cols, "rows": rows, "active_files": files,
        "count": len(rows), "sum_amount": sum(r[2] for r in rows),
        "sum_amount_IN": sum(r[2] for r in rows if r[1] == "IN"),
    }
    print(p.name, result["requested"], "=>", result["count"], "rows, sum", result["sum_amount"])
    return result


def check(root):
    p, q = root / "orders", root / "orders_checkpoint"
    assert not list((p / "_delta_log").glob("*.checkpoint*"))
    assert not (q / "_delta_log" / "00000000000000000000.json").exists()
    hint = json.loads((q / "_delta_log" / "_last_checkpoint").read_text())
    assert hint["version"] == 1
    cp = pq.ParquetFile(q / "_delta_log" / CP).read().to_pylist()
    assert sum(r["add"] is not None for r in cp) == 3
    assert all(r.get("sidecar") is None and r.get("checkpointMetadata") is None for r in cp)
    cases = [check_snapshot(p, v) for v in [0, 1, 2, None]]
    cases += [check_snapshot(q, v) for v in [1, 2, None]]
    for a, b in zip(cases[1:4], cases[4:]):
        assert a["active_files"] == b["active_files"]
    amounts = [a for f in p.glob("state=*/*.parquet")
               for a in pq.ParquetFile(f).read(columns=["amount"])["amount"].to_pylist()]
    assert sorted(amounts) == [50, 100, 180, 200]
    print("Ignoring the log gives", len(amounts), "physical rows, sum", sum(amounts))
    cities = check_city(root / "city") + check_city(root / "city_checkpoint")
    return {"cases": cases, "city_cases": cities, "raw_data_glob": {"count": len(amounts), "sum_amount": sum(amounts)}}


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run without -O so validation is enabled")
    cli = argparse.ArgumentParser(description=__doc__)
    action = cli.add_mutually_exclusive_group()
    action.add_argument("--generate", type=Path, help="create fixtures in a new directory")
    action.add_argument("--check", type=Path, help="check another fixture directory")
    args = cli.parse_args()
    root = (args.generate or args.check or Path(__file__).parent).resolve()
    if args.generate:
        build(root)
    observed = check(root)
    path = root / "expected.json"
    if args.generate:
        path.write_text(json.dumps(observed, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    else:
        assert observed == json.loads(path.read_text(encoding="utf-8")), "Results differ from expected.json"
    print("PASS")
