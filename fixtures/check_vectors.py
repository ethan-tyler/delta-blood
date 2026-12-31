"""Exercise portable Delta vectors in JSON commits with PyArrow data files."""
import json
import struct
import sys
import tempfile
import zlib
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from check_iceblood import query, source


def z85(raw):
    alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#"
    return "".join(alphabet[n // 85**i % 85] for (n,) in struct.iter_unpack(">I", raw + bytes(-len(raw) % 4)) for i in reversed(range(5)))


def bitmap(rows):
    # One little-endian portable Roaring64 bucket with an array container.
    return struct.pack("<IQIIIHHI", 1681511377, 1, 0, 12346, 1, 0, len(rows)-1, 16) + struct.pack("<"+"H"*len(rows), *rows)


def check(binary, table):
    log = table / "_delta_log"
    log.mkdir()
    data = table / "data.parquet"
    pq.write_table(pa.table({"id": range(10)}), data, row_group_size=3)
    protocol = dict(minReaderVersion=3, minWriterVersion=7, readerFeatures=["deletionVectors"], writerFeatures=["deletionVectors"])
    schema = dict(type="struct", fields=[dict(name="id", type="long", nullable=True, metadata={})])
    meta = dict(id="test", format=dict(provider="parquet", options={}), partitionColumns=[], configuration={}, schemaString=json.dumps(schema))
    add = dict(path=data.name, size=data.stat().st_size, modificationTime=1, partitionValues={}, dataChange=True, stats='{"numRecords":10}')
    def commit(i, *actions):
        (log/f"{i:020}.json").write_text("".join(json.dumps(a)+"\n" for a in actions))
    commit(0, dict(protocol=protocol), dict(metaData=meta), dict(add=add))
    raw = bitmap([0, 3, 8])
    inline = dict(storageType="i", pathOrInlineDv=z85(raw), sizeInBytes=len(raw), cardinality=3)
    commit(1, dict(add=dict(add, deletionVector=inline)), dict(remove=dict(path=data.name, dataChange=True)))
    raw = bitmap([0, 3, 4, 8])
    stored = dict(storageType="u", pathOrInlineDv=z85(bytes(16)), offset=1, sizeInBytes=len(raw), cardinality=4)
    path = table / "deletion_vector_00000000-0000-0000-0000-000000000000.bin"
    blob = b"\x01"+struct.pack(">I",len(raw))+raw+struct.pack(">I",zlib.crc32(raw))
    path.write_bytes(blob)
    commit(2, dict(remove=dict(path=data.name, deletionVector=inline, dataChange=True)), dict(add=dict(add, deletionVector=stored)))
    for v, expected in enumerate([list(range(10)), [1,2,4,5,6,7,9], [1,2,5,6,7,9]]):
        for without in [False, True]:
            scan = source(table,v)
            query(binary, f"select id from {scan} order by id", [{"id": i} for i in expected], without=without)
            query(binary, f"select count(*) as n from {scan}", [{"n":len(expected)}], without=without)
            query(binary, f"select id from {scan} where id>=3 order by id limit 2", [{"id":i} for i in expected if i>=3][:2], without=without)
    trusted = source(table).replace(")", ", trust_log_stats => true)")
    query(binary, f"select count(*) as n from {trusted}", [{"n":6}])
    path.write_bytes(b"\x02"+blob[1:])
    query(binary, f"select count(*) from {source(table)}", error="deletion vector file version")
    path.write_bytes(blob[:-1]+bytes([blob[-1]^1]))
    query(binary, f"select count(*) from {source(table)}", error="checksum")
    path.write_bytes(blob)
    # A cardinality on either side of the bitmap's own count is refused.
    for dv in [dict(inline,cardinality=2),dict(inline,cardinality=4),dict(inline,pathOrInlineDv=z85(bitmap([0,1,10])))]:
        commit(3, dict(remove=dict(path=data.name, deletionVector=stored, dataChange=True)), dict(add=dict(add, deletionVector=dv)))
        query(binary, f"select count(*) from {source(table)}")
    # A canonical empty inline descriptor still identifies a different logical file.
    empty = dict(storageType="i", pathOrInlineDv="", sizeInBytes=0, cardinality=0)
    commit(3, dict(remove=dict(path=data.name, deletionVector=stored, dataChange=True)),
           dict(add=dict(add, deletionVector=empty)))
    query(binary, f"select count(*) as n, sum(id) as s from {source(table)}", [{"n":10,"s":45}])
    commit(4, dict(remove=dict(path=data.name, deletionVector=empty, dataChange=True)))
    query(binary, f"select count(*) as n from {source(table)}", [{"n":0}])
    print("PASS Delta vectors")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        check(sys.argv[1], Path(temp))
