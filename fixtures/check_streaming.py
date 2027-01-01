"""Exercise a multi-group classic checkpoint and JSON tail with PyArrow and the CLI."""
import argparse
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from check_iceblood import ROOT, query, source


def check(binary, remote):
    with TemporaryDirectory() as temp:
        table = copytree(ROOT / "orders_checkpoint", Path(temp) / "table")
        checkpoint = next((table / "_delta_log").glob("*.checkpoint.parquet"))
        original = pq.read_table(checkpoint)
        add = next(row for row in original.to_pylist() if row["add"])
        protocol = next(row for row in original.to_pylist() if row["protocol"])
        # Unrelated tombstones force multiple batches and file ranges. The first
        # duplicate and a later protocol error must be reported in physical order.
        removed = pa.Table.from_pylist(
            [{"remove": {"path": f"retired-{i:08}.parquet", "dataChange": True}} for i in range(50000)],
            schema=original.schema,
        )
        if remote:
            import check_remote

            client = check_remote.Check(binary, temp)
        for early, extra, error in [
            ([], [], None),
            ([], [add, protocol], "more than one checkpoint action"),
            ([], [protocol, add], "duplicate checkpoint protocol"),
            # The duplicate in group 2 must win even if the last group is ready first.
            ([add], [protocol], "more than one checkpoint action"),
            ([protocol], [add], "duplicate checkpoint protocol"),
        ]:
            with pq.ParquetWriter(checkpoint, original.schema, compression="NONE") as writer:
                writer.write_table(original)
                if early:
                    writer.write_table(pa.Table.from_pylist(early, schema=original.schema))
                writer.write_table(removed, row_group_size=2048)
                for row in extra:
                    writer.write_table(pa.Table.from_pylist([row], schema=original.schema))
            assert pq.read_metadata(checkpoint).num_row_groups >= 26
            if remote:
                store = client.fresh()
                store.put_tree(check_remote.AT, table)
                if error:
                    client.no_total(error)
                else:
                    client.total(350, version=1)
                    client.total(330)
            else:
                for version, total in [(1, 350), ("latest", 330)]:
                    sql = f"SELECT sum(amount) AS total FROM {source(table, version)}"
                    query(binary, sql, None if error else [{"total": total}], error=error)
    print("PASS multi-group checkpoint, JSON tail and first failure")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("--remote", action="store_true", help="run against the loopback S3 fixture")
    args = parser.parse_args()
    check(args.binary, args.remote)
