"""Exercise a multi-group classic checkpoint and JSON tail with PyArrow and the CLI."""
import argparse
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
from threading import Condition

import pyarrow as pa
import pyarrow.parquet as pq

from check_iceblood import ROOT, query, source


def delayed_first_group(client, table, checkpoint, original, removed):
    """A serial scan must not start neighbouring groups while the first is outstanding."""
    import check_remote

    # Exceed the connection limit, with gaps too wide to merge adjacent projected reads.
    rows = pa.concat_tables([removed.slice(0, 96), original]).select(["remove", "add", "protocol", "metaData"])
    rows = rows.append_column("ignored", pa.array([b"x" * (96 * 1024)] * len(rows)))
    pq.write_table(rows, checkpoint, row_group_size=1, compression="NONE",
                   use_dictionary=False, write_statistics=False)
    meta = pq.read_metadata(checkpoint)
    first, second = [meta.row_group(i).column(0).data_page_offset for i in (0, 1)]
    assert meta.num_row_groups > 96 and second - first > 65536

    store = client.fresh()
    store.put_tree(check_remote.AT, table)
    pending = Condition(store.lock)
    served = []

    def delay(asked, _answer):
        if not asked.key.endswith(checkpoint.name):
            return
        if asked.range.startswith(f"bytes={second}-"):
            served.append(second)
            pending.notify_all()
        elif asked.range.startswith(f"bytes={first}-"):
            # Release the store lock so a separate connection can serve group 1 first.
            pending.wait_for(lambda: second in served, timeout=0.4)
            served.append(first)

    store.on_object = delay
    client.total(350, version=1)
    # The store sends under the same lock. Ignore retries of the same range.
    assert list(dict.fromkeys(served)) == [first, second], served
    print("PASS delayed first checkpoint group over S3")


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
            delayed_first_group(client, table, checkpoint, original, removed)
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
