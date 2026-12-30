"""Run python3 check_iceblood.py /path/to/iceblood against the bundled tables."""
import argparse
import json
from pathlib import Path
from shutil import copytree, which
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
RUNS = 0


def source(table, version="latest"):
    path = table.as_posix().replace("'", "''")
    option = "" if version == "latest" else f", version => {int(version)}"
    return f"delta_scan('{path}'{option})"


def query(binary, sql, expected=None, *, without=False, error=None):
    global RUNS
    RUNS += 1
    command = [binary, "--no-init", "--workers", "2", "--mode", "json"]
    if without:
        command += ["--without", "counts,skip"]
    result = subprocess.run(command + [sql], text=True, capture_output=True, timeout=60)
    detail = f"{' '.join(command)}\n{sql}\nexit {result.returncode}\n{result.stderr.strip()}"
    if expected is None:
        # The CLI reserves 1 for SQL failures. Reject usage errors, crashes and partial answers.
        if result.returncode != 1 or not result.stderr.strip() or result.stdout.strip():
            raise AssertionError(f"Expected a statement failure\n{detail}\n{result.stdout}")
        if error and error not in result.stderr:
            raise AssertionError(f"Expected {error!r}\n{detail}")
        print("Expected SQL error —", result.stderr.strip().splitlines()[0])
        return
    if result.returncode != 0:
        raise AssertionError(detail)
    try:
        rows = json.loads(result.stdout)
    except ValueError as exc:
        raise AssertionError(f"Invalid JSON\n{detail}\n{result.stdout}") from exc
    # Iceblood serializes object keys in result-column order. Verify the order too.
    if rows != expected or any(list(a) != list(b) for a, b in zip(rows, expected)):
        raise AssertionError(f"{detail}\nExpected {expected!r}\nReceived {rows!r}")


def snapshot(binary, case, without):
    table = source(ROOT / case["table"], case["requested"])
    cols = case["projection"]
    rows = [dict(zip(cols, row)) for row in case["rows"]]
    star = [{k: row[k] for k in case["schema_order"]} for row in rows]
    for projection, expected in [(", ".join(cols), rows), ("*", star)]:
        query(binary, f"SELECT {projection} FROM {table} ORDER BY order_id",
              expected, without=without)
    query(binary, f"SELECT count(*) AS n FROM {table}", [{"n": case["count"]}],
          without=without)
    query(binary, f"SELECT sum(amount) AS total FROM {table}",
          [{"total": case["sum_amount"]}], without=without)
    query(binary, f"SELECT sum(amount) AS total FROM {table} WHERE state = 'IN'",
          [{"total": case["sum_amount_IN"]}], without=without)
    print("PASS", case["table"], case["requested"], "without counts,skip" if without else "default")


def city(binary, case, without):
    """A remove whose path isn't spelled as in the add. Version 1 is also the latest one."""
    ids = case["ids"]
    for version in [case["version"]] + (["latest"] if case["version"] == 1 else []):
        table = source(ROOT / case["table"], version)
        query(binary, f"SELECT id FROM {table} ORDER BY id", [{"id": i} for i in ids], without=without)
        query(binary, f"SELECT id, city FROM {table} WHERE city = 'Zürich' ORDER BY id",
              [{"id": i, "city": "Zürich"} for i in ids], without=without)
        query(binary, f"SELECT count(*) AS n FROM {table}", [{"n": len(ids)}], without=without)
        print("PASS", case["table"], version, "without counts,skip" if without else "default")


def rewrite(table, version, change):
    """Pass each action of a commit to change, which returns the actions to have instead."""
    commit = table / "_delta_log" / f"{version:020d}.json"
    actions = [json.loads(line) for line in commit.read_text(encoding="utf-8").splitlines()]
    out = [b for a in actions for b in change(a)]
    commit.write_text("".join(json.dumps(a) + "\n" for a in out), encoding="utf-8")


def respelled(action, kind, spell):
    if kind in action:
        action[kind]["path"] = spell(action[kind]["path"])
    return [action]


def path_cases(binary, temp):
    def total(table, version="latest", expected=None):
        for off in [False, True]:
            query(binary, f"SELECT sum(amount) AS total FROM {source(table, version)}",
                  None if expected is None else [{"total": expected}], without=off)

    # Other escapes for the same file, after JSON commits and after a checkpoint.
    spellings = [lambda p: p.replace("=", "%3D"), lambda p: p.replace("=", "%3d").replace("part", "%70art")]
    for name in ["orders", "orders_checkpoint"]:
        for n, spell in enumerate(spellings):
            t = copytree(ROOT / name, temp / f"{name}-{n}")
            rewrite(t, 2, lambda a: respelled(a, "remove", spell))
            total(t, expected=330)
            # Adding the active files again replaces them, whatever their spelling.
            again = [a for a in map(json.loads, (t / "_delta_log" / f"{2:020d}.json").read_text().splitlines()) if "add" in a]
            for a in again:
                a["add"]["path"] = spell(a["add"]["path"])
            (t / "_delta_log" / f"{3:020d}.json").write_text("".join(json.dumps(a) + "\n" for a in again))
            total(t, expected=330)

    # A remove that can't be a file of the table fails. The versions before it can still be read.
    unsupported = [lambda p: "file:///" + p, lambda p: "s3://bucket/" + p, lambda p: "/" + p, lambda p: "./" + p,
                   lambda p: "x/../" + p, lambda p: "%2E%2E/" + p, lambda p: p.replace("/", "%2F"),
                   lambda p: p.replace("/", "//"), lambda p: p + "%", lambda p: p + "?x"]
    for n, spell in enumerate(unsupported):
        t = copytree(ROOT / "orders", temp / f"unsupported-{n}")
        rewrite(t, 2, lambda a: respelled(a, "remove", spell))
        total(t)
        total(t, version=1, expected=350)

    # One commit may not act twice on a file, even in two spellings.
    t = copytree(ROOT / "orders", temp / "twice")
    rewrite(t, 2, lambda a: [a, {"remove": {"path": spellings[0](a["add"]["path"]), "dataChange": True}}] if "add" in a else [a])
    total(t)

    # A catalog-managed table, though its reader version can't have the feature.
    t = copytree(ROOT / "orders", temp / "managed")
    protocol = {"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["catalogManaged"]}
    (t / "_delta_log" / f"{3:020d}.json").write_text(json.dumps({"protocol": protocol}) + "\n")
    total(t)
    total(t, version=2, expected=330)
    print("PASS path spellings, unsupported removes, repeated files and catalog-managed tables")


def edge_cases(binary, temp):
    def total(table, version="latest", expected=None):
        query(binary, f"SELECT sum(amount) AS total FROM {source(table, version)}",
              None if expected is None else [{"total": expected}])

    total(ROOT / "orders_checkpoint", version=0)
    gap = copytree(ROOT / "orders", temp / "gap")
    (gap / "_delta_log" / "00000000000000000001.json").unlink()
    total(gap)
    total(gap, version=0, expected=300)

    checkpoint = copytree(ROOT / "orders_checkpoint", temp / "hint")
    hint = checkpoint / "_delta_log" / "_last_checkpoint"
    hint.unlink()
    total(checkpoint, expected=330)
    hint.write_text('{"version":0,"size":4}\n', encoding="utf-8")
    total(checkpoint, expected=330)

    future = copytree(ROOT / "orders", temp / "future")
    protocol = {"minReaderVersion": 3, "minWriterVersion": 7,
                "readerFeatures": ["futureReaderFeature"],
                "writerFeatures": ["futureReaderFeature"]}
    commit = future / "_delta_log" / "00000000000000000003.json"
    commit.write_text(json.dumps({"protocol": protocol}) + "\n", encoding="utf-8")
    total(future)
    total(future, version=2, expected=330)


def partition_and_binding(binary, temp):
    # Contradict both a Hive-style directory and a physical column. The log wins.
    part = copytree(ROOT / "orders", temp / "partition")
    commit = part / "_delta_log" / "00000000000000000000.json"
    actions = [json.loads(line) for line in commit.read_text().splitlines()]
    for action in actions:
        if "metaData" in action:
            action["metaData"]["partitionColumns"] = ["state", "amount"]
        if "add" in action:
            add = action["add"]
            stats = json.loads(add["stats"])
            stats["minValues"]["amount"] = -10
            stats["maxValues"]["amount"] = -10
            stats["nullCount"]["amount"] = 1
            add["stats"] = json.dumps(stats)
            add["partitionValues"] = {"amount": "999", "state": "NY"}
    commit.write_text("\n".join(map(json.dumps, actions)), encoding="utf-8")
    for off in [False, True]:
        t = source(part, 0)
        query(binary, f"SELECT state, amount FROM {t} ORDER BY order_id",
              [{"state": "NY", "amount": 999}] * 2, without=off)
        query(binary, f"SELECT sum(amount) AS total FROM {t} WHERE state = 'NY'",
              [{"total": 1998}], without=off)
        query(binary, f"SELECT count(*) AS n FROM {t} WHERE amount = 999",
              [{"n": 2}], without=off)
    path = ROOT / "orders"
    old, new = source(path, 1), source(path, 2)
    query(binary, f"SELECT a.order_id, a.amount-b.amount AS reduction FROM {old} a "
          f"JOIN {new} b USING (order_id) WHERE a.amount <> b.amount",
          [{"order_id": 2, "reduction": 20}])
    quoted = path.as_posix().replace("'", "''")
    query(binary, f"SELECT sum(amount) AS total FROM read_delta('{quoted}', version => 1)",
          [{"total": 350}])
    query(binary, f"ATTACH '{quoted}' AS shop (TYPE delta); "
          "SELECT sum(amount) AS total FROM shop AT (VERSION => 1)", [{"total": 350}])
    query(binary, f"SELECT coupon FROM {source(path, 0)}")
    query(binary, f"SELECT count(*) FROM read_delta('{quoted}', tag => 'future')")
    query(binary, f"SELECT count(*) FROM {source(path, 9)}")
    for value in ["'true'", "1", "NULL", "CAST(NULL AS BOOLEAN)"]:
        query(binary, f"SELECT count(*) FROM read_delta('{quoted}', trust_log_stats => {value})",
              error="trust_log_stats of read_delta has to be a constant boolean")
    for value in ["'true'", '"true"', "1", "NULL", "getenv('HOME')", ""]:
        query(binary, f"ATTACH '{quoted}' AS shop (TYPE delta, TRUST_LOG_STATS {value})",
              error="trust_log_stats of ATTACH TYPE delta has to be a boolean")
    query(binary, f"SELECT count(*) FROM read_delta('{quoted}', trust_log_stats => true, trust_log_stats => false)",
          error="invalid or duplicate Delta option trust_log_stats")
    query(binary, f"SELECT state, sum(amount) AS revenue FROM {new} GROUP BY state ORDER BY state",
          [{"state": "IN", "revenue": 150}, {"state": "OH", "revenue": 180}])
    print("PASS partition constants, independent version binding, ATTACH and options")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="Iceblood CLI built with the Delta reader")
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve()) if Path(args.binary).is_file() else which(args.binary)
    if not binary:
        parser.error(f"Cannot find {args.binary}")
    expected = json.loads((ROOT / "expected.json").read_text(encoding="utf-8"))
    cases, cities = expected["cases"], expected["city_cases"]
    for without in [False, True]:
        for case in cases:
            snapshot(binary, case, without)
        for case in cities:
            city(binary, case, without)
    with TemporaryDirectory() as temp:
        edge_cases(binary, Path(temp))
        partition_and_binding(binary, Path(temp))
        path_cases(binary, Path(temp))
    print(f"PASS — {RUNS} CLI invocations including {len(cases) + len(cities)} snapshots in both modes")


if __name__ == "__main__":
    main()
