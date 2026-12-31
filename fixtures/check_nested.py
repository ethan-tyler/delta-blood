"""Read nullable struct, array and map columns across multiple row groups."""
import json
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from check_iceblood import query, source


def field(name, typ):
    return dict(name=name, type=typ, nullable=True, metadata={})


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
    write(pa.int32())
    query(binary, f"select info.x from {scan}")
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


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        check(sys.argv[1],Path(temp))
    with tempfile.TemporaryDirectory() as temp:
        check_case(sys.argv[1],Path(temp))
