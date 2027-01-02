"""Read nullable struct, array and map columns across multiple row groups."""
import json
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from check_iceblood import query, source


def field(name, typ, nullable=True):
    return dict(name=name, type=typ, nullable=nullable, metadata={})


def check(binary, table):
    log = table / "_delta_log"
    log.mkdir()
    data = table / "data.parquet"
    schema = dict(type="struct", fields=[
        field("id", "long"),
        field("info", dict(type="struct", fields=[field("x","long"),field("later","string")])),
        field("items", dict(type="array",elementType="long",containsNull=True)),
        field("labels", dict(type="map",keyType="string",valueType="long",valueContainsNull=True))])
    meta = dict(id="nested", format=dict(provider="parquet", options={}), partitionColumns=[], configuration={}, schemaString=json.dumps(schema))
    def write(typ):
        pq.write_table(pa.table({
            "id": [1,2,3],
            "info": pa.array([{"x":4},None,{"x":None}],type=pa.struct([("x",typ)])),
            "items": pa.array([[3,None],[],None],type=pa.list_(pa.int64())),
            "labels":pa.array([[("x",7),("y",None)],[],None],type=pa.map_(pa.string(),pa.int64()))}),data,row_group_size=1)
        add = dict(path=data.name, size=data.stat().st_size, modificationTime=1, partitionValues={}, dataChange=True)
        actions = [dict(protocol=dict(minReaderVersion=1,minWriterVersion=2)),dict(metaData=meta),dict(add=add)]
        (log/"00000000000000000000.json").write_text("".join(json.dumps(a)+"\n" for a in actions))
    write(pa.int64())
    scan = source(table)
    query(binary, f"select info.x as x, info.later as later from {scan} order by id",
          [dict(x=x,later=None) for x in [4,None,None]])
    query(binary, f"select items, labels from {scan} order by id",
          [dict(items="[3, NULL]",labels="{x=7, y=NULL}"),dict(items="[]",labels="{}"),dict(items=None,labels=None)])
    # Parquet compact Thrift: change only the key repetition from REQUIRED (0) to OPTIONAL (1).
    raw = data.read_bytes()
    key = b"\x15\x0c\x25\x00\x18\x03key"
    assert raw.count(key) == 1
    data.write_bytes(raw.replace(key, key.replace(b"\x00", b"\x02")))
    query(binary, f"select labels from {scan}", error="nullable map key")
    write(pa.int32())
    query(binary, f"select info.x from {scan}", error="disallowed Parquet type INT32")
    # The retired type is unsupported when requested, but must not block version 1.
    write(pa.int64())
    first = log / "00000000000000000000.json"
    protocol, metadata, add = first.read_text().splitlines()
    old = dict(type="struct", fields=[field("old", dict(type="struct", fields=[field("x","byte")]))])
    first.write_text(protocol+"\n"+json.dumps(dict(metaData=dict(meta,schemaString=json.dumps(old))))+"\n")
    (log/"00000000000000000001.json").write_text(metadata+"\n"+add+"\n")
    query(binary, f"select * from {source(table,0)}")
    query(binary, f"select id from {source(table,1)} order by id", [dict(id=i) for i in [1,2,3]])
    print("PASS nested")


def check_case(binary, table):
    """Delta names differ from a file's only in case, at the root and inside a struct, as on a flat table."""
    log = table / "_delta_log"
    log.mkdir()
    data = table / "data.parquet"
    schema = dict(type="struct", fields=[field("Id", "long"), field("Info", dict(type="struct", fields=[field("X","long")]))])
    meta = dict(id="case", format=dict(provider="parquet", options={}), partitionColumns=[], configuration={}, schemaString=json.dumps(schema))
    def write(columns):
        pq.write_table(pa.table(columns), data)
        add = dict(path=data.name, size=data.stat().st_size, modificationTime=1, partitionValues={}, dataChange=True)
        actions = [dict(protocol=dict(minReaderVersion=1,minWriterVersion=2)),dict(metaData=meta),dict(add=add)]
        (log/"00000000000000000000.json").write_text("".join(json.dumps(a)+"\n" for a in actions))
    info = pa.array([{"x":4},None,{"x":None}],type=pa.struct([("x",pa.int64())]))
    write({"id": [1,2,3], "info": info})
    sql = f'select "Id" as id, "Info"."X" as x from {source(table)} order by 1'
    query(binary, sql, [dict(id=1,x=4),dict(id=2,x=None),dict(id=3,x=None)])
    # The exact name wins over one that differs in case. Two that only differ from it are ambiguous.
    write({"id": [7,8,9], "Id": [1,2,3], "info": info})
    query(binary, sql, [dict(id=1,x=4),dict(id=2,x=None),dict(id=3,x=None)])
    write({"id": [1,2,3], "ID": [7,8,9], "info": info})
    query(binary, sql, error="more than once")
    print("PASS nested names in another case")


def required_children(table):
    """Use external files so Spark's write constraints cannot mask its read behaviour."""
    log = table / "_delta_log"
    log.mkdir(parents=True)
    info = dict(type="struct", fields=[field("x", "long", False), field("y", "long")])
    schema = dict(type="struct", fields=[field("id", "long"), field("info", info)])
    meta = dict(id="required", format=dict(provider="parquet", options={}), partitionColumns=[],
                configuration={}, schemaString=json.dumps(schema))
    protocol = dict(minReaderVersion=1, minWriterVersion=2)
    for version, (ids, values) in enumerate([
        ([1, 2, 3], [dict(x=7, y=8), None, dict(x=None, y=None)]),
        ([4], [dict(y=9)]),
    ]):
        data = table / f"{version}.parquet"
        pq.write_table(pa.table({"id": ids, "info": values}), data, row_group_size=1)
        add = dict(path=data.name, size=data.stat().st_size, modificationTime=1, partitionValues={}, dataChange=True)
        actions = [] if version else [dict(protocol=protocol), dict(metaData=meta)]
        actions.append(dict(add=add))
        (log / f"{version:020}.json").write_text("".join(json.dumps(a) + "\n" for a in actions))


def check_required(binary, table):
    required_children(table)
    for cols in ("info", "info.x", "id, info.x"):
        query(binary, f"SELECT {cols} FROM {source(table)}", error="missing required nested field x")
    scan = source(table, 0)
    query(binary, f"SELECT info.x AS x FROM {scan} ORDER BY id", [dict(x=x) for x in (7, None, None)])
    query(binary, f"SELECT id, info IS NULL AS absent, info.y AS y FROM {scan} ORDER BY id",
          [dict(id=i, absent=i == 2, y=y) for i, y in enumerate((8, None, None), 1)])
    print("PASS required children and null parents")


def check_depth(binary, table):
    log = table / "_delta_log"
    log.mkdir()
    data = table / "data.parquet"
    typ, value = "long", 42
    for _ in range(32):
        typ = dict(type="array", elementType=typ, containsNull=True)
        value = [value]
    pq.write_table(pa.table({"deep": [value, None]}), data)
    add = dict(path=data.name, size=data.stat().st_size, modificationTime=1, partitionValues={}, dataChange=True)

    def write(kind, partitions=()):
        schema = dict(type="struct", fields=[field("deep", kind)])
        meta = dict(id="depth", format=dict(provider="parquet", options={}), partitionColumns=partitions,
                    configuration={}, schemaString=json.dumps(schema))
        actions = [dict(protocol=dict(minReaderVersion=1, minWriterVersion=2)), dict(metaData=meta), dict(add=add)]
        (log / f"{0:020}.json").write_text("".join(json.dumps(a) + "\n" for a in actions))

    sql = f"SELECT deep FROM {source(table)} ORDER BY deep IS NULL"
    write(typ)
    query(binary, sql, [dict(deep=str(value)), dict(deep=None)])
    write(dict(type="array", elementType=typ, containsNull=True))
    query(binary, sql, error="oversized nested Delta type")
    write(typ, ["deep"])
    query(binary, sql, error="Delta partition column deep")
    child = field("x", "long")
    child["metadata"]["delta.typeChanges"] = []
    write(dict(type="struct", fields=[child]))
    query(binary, sql, error="nested type widening")
    print("PASS nesting depth, partition and widening refusals")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        check_depth(sys.argv[1], Path(temp))
    with tempfile.TemporaryDirectory() as temp:
        check_required(sys.argv[1], Path(temp))
    with tempfile.TemporaryDirectory() as temp:
        check(sys.argv[1],Path(temp))
    with tempfile.TemporaryDirectory() as temp:
        check_case(sys.argv[1],Path(temp))
