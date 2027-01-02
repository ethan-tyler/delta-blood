"""A V2 checkpoint whose tombstone and live vector refer to the same data file."""
import json
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from check_iceblood import query, source
from check_vectors import bitmap, z85


def check(binary, table):
    log = table / "_delta_log"
    folder = log / "_sidecars"
    folder.mkdir(parents=True)
    data = table / "data.parquet"
    pq.write_table(pa.table({"id": range(10)}), data, row_group_size=3)
    features = ["deletionVectors","v2Checkpoint"]
    protocol = dict(minReaderVersion=3,minWriterVersion=7,readerFeatures=features,writerFeatures=features)
    schema = dict(type="struct", fields=[dict(name="id",type="long",nullable=True,metadata={})])
    meta = dict(id="test",format=dict(provider="parquet",options={}),partitionColumns=[],configuration={},schemaString=json.dumps(schema))
    add = dict(path=data.name,size=data.stat().st_size,modificationTime=1,partitionValues={},dataChange=False,stats='{"numRecords":10}')
    def vector(pos):
        body = bitmap(pos)
        return dict(storageType="i",pathOrInlineDv=z85(body),sizeInBytes=len(body),cardinality=len(pos))
    dv = pa.struct([("storageType",pa.string()),("pathOrInlineDv",pa.string()),("offset",pa.int32()),("sizeInBytes",pa.int32()),("cardinality",pa.int64())])
    fields = pa.schema([("add",pa.struct([("path",pa.string()),("size",pa.int64()),("partitionValues",pa.map_(pa.string(),pa.string())),("stats",pa.string()),("deletionVector",dv)])),
                        ("remove",pa.struct([("path",pa.string()),("deletionVector",dv)]))])
    top = [dict(checkpointMetadata=dict(version=2)),dict(metaData=meta),dict(protocol=protocol)]
    file_actions = [dict(remove=dict(path=data.name,deletionVector=vector([0]))),dict(add=dict(add,deletionVector=vector([0,3,8])))]
    for i, action in enumerate(file_actions):
        f = folder/f"{i}.parquet"
        pq.write_table(pa.Table.from_pylist([action],schema=fields),f)
        top.append(dict(sidecar=dict(path=f.name,sizeInBytes=f.stat().st_size,modificationTime=1)))
    target = log/"00000000000000000002.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json"
    def write(rows):
        target.write_text("".join(json.dumps(row)+"\n" for row in rows))
    sql = f"select count(*) as n, sum(id) as s from {source(table)}"
    for rows in [top, top[:3]+top[3:][::-1],top[:3]+file_actions]:
        write(rows)
        query(binary,sql,[{"n":7,"s":34}])
    write(top+file_actions)
    query(binary,sql,error="mixed inline")
    (folder/"copy.parquet").write_bytes(f.read_bytes())
    write(top+[dict(sidecar=dict(top[-1]["sidecar"],path="copy.parquet"))])
    query(binary,sql,error="more than one checkpoint action")
    # With the whole history in commits, a checkpoint beyond the reader is passed over. A corrupt one is not.
    live = dict(add, dataChange=True)
    commits = [[dict(protocol=protocol),dict(metaData=meta),dict(add=live)],
               [dict(add=dict(live,deletionVector=vector([0]))),dict(remove=dict(path=data.name,dataChange=True))],
               [dict(add=dict(live,deletionVector=vector([0,3,8]))),dict(remove=dict(path=data.name,deletionVector=vector([0]),dataChange=True))]]
    for i, actions in enumerate(commits):
        (log/f"{i:020}.json").write_text("".join(json.dumps(a)+"\n" for a in actions))
    query(binary,sql,error="more than one checkpoint action")
    write(top+file_actions)
    query(binary,sql,[{"n":7,"s":34}])
    query(binary,f"select count(*) as n from {source(table,1)}",[{"n":9}])
    (log/f"{1:020}.json").unlink()
    query(binary,sql,error="mixed inline")
    # A file action without its path is refused as that, even if it has a vector. A bad vector is found first.
    # In a sidecar, the count of file actions is checked before either.
    maps = pa.map_(pa.string(),pa.string())
    names = pa.list_(pa.string())
    whole = pa.schema([("checkpointMetadata",pa.struct([("version",pa.int64())])),
        ("protocol",pa.struct([("minReaderVersion",pa.int32()),("minWriterVersion",pa.int32()),("readerFeatures",names),("writerFeatures",names)])),
        ("metaData",pa.struct([("id",pa.string()),("format",pa.struct([("provider",pa.string()),("options",maps)])),("schemaString",pa.string()),
                               ("partitionColumns",names),("configuration",maps)])), *fields])
    target.unlink()
    classic = log/"00000000000000000002.checkpoint.parquet"
    for kind, action in [("add",add),("remove",{})]:
        for bad, error in [({},f"missing checkpoint {kind}.path"),(dict(cardinality=None),"missing vector cardinality")]:
            broken = {kind:dict(action,path=None,deletionVector=dict(vector([0]),**bad))}
            pq.write_table(pa.Table.from_pylist(top[:3]+[broken],schema=whole),classic)
            query(binary,sql,error=error)
            classic.unlink()
            f = folder/"broken.parquet"
            pq.write_table(pa.Table.from_pylist([broken],schema=fields),f)
            write(top[:3]+[dict(sidecar=dict(path=f.name,sizeInBytes=f.stat().st_size,modificationTime=1))])
            query(binary,sql,error="non-file action in sidecar")
            target.unlink()
    print("PASS vector sidecars and inline checkpoint")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        check(sys.argv[1], Path(temp))
