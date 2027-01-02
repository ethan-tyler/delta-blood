"""Exercise UUID JSON, UUID Parquet and classic-name V2 checkpoints."""
import json
import sys
from pathlib import Path
from shutil import copy, copytree
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from check_iceblood import ROOT, query, source
from check_streaming import check as check_streaming


def run(binary, parent, suffix):
    table = copytree(ROOT / "orders_checkpoint", parent / "table")
    log = table / "_delta_log"
    original = next(log.glob("*.checkpoint.parquet"))
    data = pq.read_table(original)
    rows = data.to_pylist()
    protocol = dict(minReaderVersion=3, minWriterVersion=7,
                    readerFeatures=["v2Checkpoint"], writerFeatures=["v2Checkpoint"])
    meta = next(r["metaData"] for r in rows if r.get("metaData"))
    meta["configuration"] = dict(meta["configuration"])
    meta["format"]["options"] = dict(meta["format"]["options"] or [])
    files = [r for r in rows if r.get("add") or r.get("remove")]
    original.unlink()
    target = log / ("00000000000000000001.checkpoint." + suffix)
    folder = log / "_sidecars"
    folder.mkdir()
    top = [{"checkpointMetadata": {"version":1}}, {"protocol":protocol}, {"metaData":meta}]
    for i, row in enumerate(files):
        file = folder / f"part-{i}.parquet"
        pq.write_table(pa.Table.from_pylist([row], schema=data.schema).select(["add","remove"]), file)
        top.append({"sidecar":dict(path=file.name,sizeInBytes=file.stat().st_size,modificationTime=1)})
    schema = pa.schema([pa.field("checkpointMetadata",pa.struct([("version",pa.int64()),("tags",pa.map_(pa.string(),pa.string()))])),
        pa.field("protocol",pa.struct([("minReaderVersion",pa.int32()),("minWriterVersion",pa.int32()),
        ("readerFeatures",pa.list_(pa.string())),("writerFeatures",pa.list_(pa.string()))])),
        data.schema.field("metaData"),pa.field("sidecar",pa.struct([("path",pa.string()),("sizeInBytes",pa.int64()),("modificationTime",pa.int64())]))])
    def write(actions, fields=schema):
        if suffix.endswith("json"):
            target.write_text("".join(json.dumps(r)+"\n" for r in actions))
        else:
            pq.write_table(pa.Table.from_pylist(actions,schema=fields),target,row_group_size=2)
    write(top, schema.set(0, pa.field("checkpointMetadata",pa.struct([("version",pa.int64())]))))
    sql = f"select sum(amount) as total from {source(table)}"
    query(binary,sql,[{"total":330}])
    query(binary,f"select sum(amount) as total from {source(table,1)}",[{"total":350}])
    if suffix.endswith("parquet"):
        # Ignore unreadable keys and skip unknown values, even for repeated keys.
        unknown = [(b"future", None), (b"future", b"\xff"), (b"\xff\xfe", b"1")]
        raw = schema.set(0, pa.field("checkpointMetadata", pa.struct([
            ("version", pa.int64()), ("tags", pa.map_(pa.binary(), pa.binary()))])))
        rows = [{"checkpointMetadata":{"version":1, "tags":unknown}}, *top[1:]]
        batch = pa.Table.from_pylist(rows, schema=raw).cast(schema, safe=False)
        pq.write_table(batch, target)
        query(binary,sql,[{"total":330}])
    # Keep the history complete so a fallback would mask the bad checkpoint.
    first = Path(copy(ROOT / "orders" / "_delta_log" / f"{0:020}.json", log))
    at_one = f"select sum(amount) as total from {source(table,1)}"
    combined = folder / "combined.parquet"
    batch = pa.Table.from_pylist(files, schema=data.schema).select(["add", "remove"])
    tags = {"sidecarNumActions":str(len(files)), "numOfAddFiles":str(sum(bool(r.get("add")) for r in files)),
            "future":"unknown"}
    def counted(rows):
        pq.write_table(rows, combined)
        size = combined.stat().st_size
        tags["sidecarSizeInBytes"] = str(size)
        write([{"checkpointMetadata":{"version":1,"tags":tags}}, *top[1:3],
               {"sidecar":dict(path=combined.name,sizeInBytes=size,modificationTime=1)}])
    counted(batch)
    query(binary,at_one,[{"total":350}])
    # The shorter sidecar still has a valid footer and both byte sizes are correct.
    del tags["numOfAddFiles"]
    counted(batch.slice(1))
    query(binary,at_one,error=f"sidecarNumActions recorded {len(files)}, actual {len(files)-1}")
    write(top)
    # A coordinator that only the checkpoint names is refused, though all commits are there and say nothing of it.
    marked = dict(protocol, writerFeatures=["v2Checkpoint","coordinatedCommits-preview"])
    config = {"delta.coordinatedCommits.commitCoordinator-preview":"in-memory"}
    owned = dict(meta, configuration=config if suffix.endswith("json") else list(config.items()))
    for actions in [[top[0],{"protocol":marked},*top[2:]], [*top[:2],{"metaData":owned},*top[3:]]]:
        write(actions)
        query(binary,sql,error="a commit coordinator")
    write(top)
    query(binary,sql,[{"total":330}])
    first.unlink()
    qualified = {"sidecar":dict(top[-1]["sidecar"],path=file.as_uri())}
    write(top[:-1]+[qualified])
    query(binary,sql,[{"total":330}])
    foreign = {"sidecar":dict(top[-1]["sidecar"],path=(parent/file.name).as_uri())}
    # A checkpoint that is passed over for its sidecar leaves it to the commits, which name the same coordinator.
    # Commit 1 replaces the metadata of commit 0, so both have to have the configuration.
    second = log / f"{1:020}.json"
    originals = {path:path.read_text() for path in (ROOT / "orders" / "_delta_log" / first.name, second)}
    for p, added, error in [(marked,{},"a commit coordinator"),(protocol,config,"a commit coordinator"),(protocol,{},None)]:
        for path, text in originals.items():
            actions = [json.loads(line) for line in text.splitlines()]
            for action in actions:
                if "protocol" in action:
                    action["protocol"] = p
                if "metaData" in action:
                    action["metaData"]["configuration"].update(added)
            (log / path.name).write_text("".join(json.dumps(a)+"\n" for a in actions))
        merged = {**meta["configuration"], **added}
        owned = dict(meta, configuration=merged if suffix.endswith("json") else list(merged.items()))
        write([top[0],{"protocol":p},{"metaData":owned},*top[3:-1],foreign])
        query(binary,sql,None if error else [{"total":330}],error=error)
    first.unlink()
    second.write_text(originals[second])
    query(binary,sql,error="non-local sidecar name")
    for broken in [top+[qualified],top[:-1]+[foreign],top[1:],top+[top[-1]],top+[top[0]],[{"checkpointMetadata":{"version":0}}]+top[1:],
                   top[:-1]+[{"sidecar":dict(top[-1]["sidecar"],path="%2e%2e%2fx.parquet")}],
                   top[:-1]+[{"sidecar":dict(top[-1]["sidecar"],sizeInBytes=10)}]]:
        write(broken)
        query(binary,sql)
    write(top)
    mixed = pq.read_table(file).append_column("txn", pa.array([{"appId":"test","version":1}]))
    pq.write_table(mixed, file)
    write(top[:-1]+[{"sidecar":dict(top[-1]["sidecar"],sizeInBytes=file.stat().st_size)}])
    query(binary,sql,error="non-file action")
    write(top)
    file.unlink()
    query(binary,sql)
    print("PASS",suffix)


if __name__ == "__main__":
    for remote in (False, True):
        check_streaming(sys.argv[1], remote)
    for suffix in ["parquet"] + ["80a083e8-7026-4e79-81be-64bd76c43a11."+ext for ext in ["json","parquet"]]:
        with TemporaryDirectory() as temp:
            run(sys.argv[1],Path(temp),suffix)
