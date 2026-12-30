"""Run python3 check_remote.py /path/to/iceblood: Delta tables with immutable keys on loopback S3, R2 and Azure Blob routes.

Everything stays on 127.0.0.1 with made-up keys. The environment has no credentials and no settings of the user.
"""
import argparse
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
from shutil import which
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep

# The runner's last check is that nothing was added to the checkout.
sys.dont_write_bytecode = True
from loopback_store import AzureStore, Store  # noqa: E402

ROOT = Path(__file__).resolve().parent
EXPECTED = json.loads((ROOT / "expected.json").read_text(encoding="utf-8"))
MIB = 1 << 20
# Of Iceblood's listing: it fails rather than ask for another page.
PAGE_CAP = 100
OPT_IN = "remote Delta table without immutable => true"
# A space and a character beyond ASCII, to see each encoded once.
AT = "lake/wh/tä ble"


def log(version, end="json"):
    return f"{AT}/_delta_log/{version:020d}.{end}"


class Check:
    def __init__(self, binary, home):
        self.binary = binary
        self.env = {"PATH": os.environ.get("PATH", ""), "HOME": home, "TMPDIR": home, "AWS_EC2_METADATA_DISABLED": "true"}
        self.s3, self.r2 = Store("KEYS3"), Store("KEYR2")
        self.runs = 0
        self.setup = (f"CREATE SECRET a (TYPE s3, KEY_ID 'KEYS3', SECRET 's', REGION 'us-east-1', ENDPOINT '{self.s3.address}', URL_STYLE 'path'); "
                      f"CREATE SECRET b (TYPE r2, KEY_ID 'KEYR2', SECRET 's', ACCOUNT_ID 'loopback', ENDPOINT '{self.r2.address}'); ")

    def fresh(self, table=None, store=None):
        self.s3.reset()
        self.r2.reset()
        store = store or self.s3
        if table:
            store.put_tree(AT, ROOT / table)
        return store

    def run(self, sql, without=False):
        self.runs += 1
        command = [self.binary, "--no-init", "--workers", "2", "--mode", "json"]
        if without:
            command += ["--without", "counts,skip" if without is True else without]
        done = subprocess.run(command + [self.setup + sql], text=True, capture_output=True, timeout=120, env=self.env)
        wrong = self.s3.wrong + self.r2.wrong
        assert not wrong, f"{sql}\nrequests that must not be: {wrong}"
        return done

    def rows(self, sql, expected, without=False):
        done = self.run(sql, without)
        assert done.returncode == 0, f"{sql}\nexit {done.returncode}\n{done.stderr}"
        got = json.loads(done.stdout)
        assert got == expected, f"{sql}\nexpected {expected}\nreceived {got}"

    def refused(self, sql, why):
        done = self.run(sql)
        assert done.returncode == 1 and not done.stdout.strip(), f"{sql}\nexit {done.returncode}, expected a refusal\n{done.stdout}{done.stderr}"
        assert why in done.stderr, f"{sql}\nexpected the reason: {why}\nreceived: {done.stderr}"

    def total(self, expected, version=None, **more):
        self.rows(f"SELECT sum(amount) AS total FROM {source(version=version)}", [{"total": expected}], **more)

    def no_total(self, why, version=None):
        self.refused(f"SELECT sum(amount) AS total FROM {source(version=version)}", why)


def source(at=AT, version=None, scheme="s3", immutable="true", trust=None):
    options = [f"immutable => {immutable}"] if immutable else []
    options += [f"version => {version}"] if version is not None else []
    if trust is not None:
        options.append(f"trust_log_stats => {trust}")
    path = f"{scheme}://{at}".replace("'", "''")
    return f"read_delta({', '.join([f'{chr(39)}{path}{chr(39)}'] + options)})"


def kinds(store, *which):
    return [a for a in store.asked if a.kind in which]


def in_log(asked):
    return [a for a in asked if a.key.startswith(f"{AT}/_delta_log/")]


def in_data(store):
    return {a.key for a in store.asked if a.kind != "list" and a not in in_log(store.asked)}


def only_listed(store):
    assert not kinds(store, "probe", "read"), store.asked


def no_bodies(store):
    assert not kinds(store, "read"), store.asked


# ---- Snapshots


def snapshots(c):
    """Each fixture gives the same rows as on disk, over both routes and with and without shortcuts."""
    for scheme, store, other in [("s3", c.s3, c.r2), ("r2", c.r2, c.s3)]:
        for without in [False, True]:
            for case in EXPECTED["cases"]:
                c.fresh(case["table"], store)
                version = None if case["requested"] == "latest" else case["requested"]
                t, cols = source(version=version, scheme=scheme), case["projection"]
                rows = [dict(zip(cols, r)) for r in case["rows"]]
                c.rows(f"SELECT {', '.join(cols)} FROM {t} ORDER BY order_id", rows, without)
                c.rows(f"SELECT sum(amount) AS total FROM {t} WHERE state = 'IN'", [{"total": case["sum_amount_IN"]}], without)
            for case in EXPECTED["city_cases"]:
                c.fresh(case["table"], store)
                c.rows(f"SELECT id FROM {source(version=case['version'], scheme=scheme)} ORDER BY id", [{"id": i} for i in case["ids"]], without)
            assert not other.asked, f"{scheme} asked the other route: {other.asked}"


def json_requests(c):
    """One listing of the log, a probe and a read of each planned commit, and the live files only."""
    s = c.fresh("orders")
    c.total(330)
    lists = kinds(s, "list")
    assert len(lists) == 1, lists
    assert lists[0].query["prefix"] == "wh/tä ble/_delta_log/" and lists[0].query["delimiter"] == "/", lists
    commits = sorted(log(v) for v in range(3))
    assert sorted(a.key for a in in_log(kinds(s, "probe"))) == commits, s.asked
    assert sorted(a.key for a in in_log(kinds(s, "read"))) == commits, s.asked
    live = {f"{AT}/{path}" for case in EXPECTED["cases"] if case["table"] == "orders" and case["requested"] == "latest" for path in case["active_files"]}
    assert in_data(s) == live, (in_data(s), live)
    assert all(a.target.startswith("/lake/wh/t%C3%A4%20ble/") for a in kinds(s, "probe", "read")), s.asked


def checkpoint_requests(c):
    """The checkpoint and the commit after it, not the commit that the checkpoint covers or the hint."""
    s = c.fresh("orders_checkpoint")
    c.total(330)
    assert {a.key for a in in_log(kinds(s, "probe", "read"))} == {log(1, "checkpoint.parquet"), log(2)}, s.asked
    s = c.fresh("orders_checkpoint")
    c.total(350, version=1)
    assert {a.key for a in in_log(kinds(s, "probe", "read"))} == {log(1, "checkpoint.parquet")}, s.asked


def physical_counts(c):
    """Only known physical counts can answer COUNT(*) without touching data objects."""
    count = f"SELECT count(*) AS n FROM {source(trust="true")}"
    for table in ["orders", "orders_checkpoint"]:
        for trust in (None, "false"):
            s = c.fresh(table)
            c.rows(f"SELECT count(*) AS n FROM {source(trust=trust)}", [{"n": 3}])
            assert len(in_data(s)) == 3, s.asked
        for without in [False, True]:
            s = c.fresh(table)
            c.rows(count, [{"n": 3}], without)
            assert bool(in_data(s)) == without, s.asked
            data = [a for a in kinds(s, "probe", "read") if a.key in in_data(s)]
            print(f"COUNT(*) {table} {'trusted, counts disabled' if without else 'trusted'}: "
                  f"{len(s.asked)} total requests, {len(data)} data-file requests across {len(in_data(s))} files")

    for label, invalid in [
        ("missing", None), ("malformed", '{"numRecords":1'),
        ("duplicate", '{"numRecords":1,"numRecords":1}'),
        ("overflow", '{"numRecords":9223372036854775808}'),
        ("float", '{"numRecords":1.0}'), ("boolean", '{"numRecords":true}'),
        ("text", '{"numRecords":"1"}'), ("non-string stats", {"numRecords": 1}),
    ]:
        s = c.fresh("orders")
        actions = [json.loads(line) for line in s.objects[log(0)].splitlines()]
        adds = [a["add"] for a in actions if "add" in a]
        if invalid is None:
            adds[0].pop("stats")
        else:
            adds[0]["stats"] = invalid
        s.put(log(0), "\n".join(map(json.dumps, actions)).encode())
        c.rows(f"SELECT count(*) AS n FROM {source(version=0, trust="true")}", [{"n": 2}])
        unknown = f"{AT}/{adds[0]['path'].replace('%3D', '=')}"
        assert in_data(s) == {unknown}, (label, s.asked)
        reads = [a for a in kinds(s, "read") if a.key == unknown]
        assert reads, (label, s.asked)
        print(f"COUNT(*) mixed known/{label}: {len(s.asked)} total requests, {len(reads)} data-file reads")

    # Individually representable counts whose sum exceeds i64 take the footer path.
    s = c.fresh("orders")
    actions = [json.loads(line) for line in s.objects[log(0)].splitlines()]
    next(a["add"] for a in actions if "add" in a)["stats"] = '{"numRecords":9223372036854775807}'
    s.put(log(0), "\n".join(map(json.dumps, actions)).encode())
    c.rows(f"SELECT count(*) AS n FROM {source(version=0, trust="true")}", [{"n": 2}])
    assert len(in_data(s)) == 2, s.asked

    # Remove with the canonical identity, then restore the same immutable data object.
    s = c.fresh("orders")
    actions = [json.loads(line) for line in s.objects[log(0)].splitlines()]
    add = next(a["add"] for a in actions if "add" in a and a["add"]["partitionValues"]["state"] == "IN")
    path = add["path"].replace("%3D", "=")
    s.put(log(3), json.dumps({"remove": {"path": path, "dataChange": True}}).encode())
    s.put(log(4), json.dumps({"add": add}).encode())
    for version, rows in [(2, 3), (3, 2), (4, 3)]:
        c.rows(f"SELECT count(*) AS n FROM {source(version=version, trust="true")}", [{"n": rows}])
    assert not in_data(s), s.asked


def false_counts(c):
    for scheme, store in [("s3", c.s3), ("r2", c.r2)]:
        s = c.fresh("orders", store)
        actions = [json.loads(line) for line in s.objects[log(2)].splitlines()]
        next(a["add"] for a in actions if "add" in a)["stats"] = '{"numRecords":997}'
        s.put(log(2), "\n".join(map(json.dumps, actions)).encode())
        no = source(scheme=scheme)
        off = source(scheme=scheme, trust="false")
        yes = source(scheme=scheme, trust="true")
        sql = (f"SELECT (SELECT count(*) FROM {yes}) AS trusted, "
               f"(SELECT count(*) FROM {no}) AS safe, (SELECT count(*) FROM {off}) AS explicit")
        c.rows(sql, [{"trusted": 999, "safe": 3, "explicit": 3}])
        c.rows(sql, [{"trusted": 3, "safe": 3, "explicit": 3}], "counts")
        c.rows(f"ATTACH '{scheme}://{AT}' AS yes (TYPE delta, IMMUTABLE true, TRUST_LOG_STATS true); "
               f"ATTACH '{scheme}://{AT}' AS no (TYPE delta, IMMUTABLE true); "
               "SELECT (SELECT count(*) FROM yes) AS trusted, (SELECT count(*) FROM no) AS safe",
               [{"trusted": 999, "safe": 3}])


def physical_counts_filters(c):
    t = source(trust="true")
    for without in [False, True]:
        s = c.fresh("orders")
        c.rows(f"SELECT count(*) AS n FROM {t} WHERE state = 'IN'", [{"n": 2}], without)
        assert bool(in_data(s)) == without, s.asked
        s = c.fresh("orders")
        c.rows(f"SELECT count(*) AS n FROM {t} WHERE state = 'IN' AND amount >= 50 AND amount % 3 = 1",
               [{"n": 1}], without)
        assert in_data(s), s.asked
        if not without:
            assert all("/state=IN/" in key for key in in_data(s)), s.asked
        s = c.fresh("orders")
        c.rows(f"SELECT count(coupon) AS n, min(amount) AS lo, max(amount) AS hi FROM {t}",
               [{"n": 2, "lo": 50, "hi": 180}], without)
        assert in_data(s), s.asked
        for predicate, right in [(" WHERE state = 'OH'", 1), ("", 3)]:
            c.fresh("orders")
            c.rows(f"SELECT (SELECT count(*) FROM {t} WHERE state = 'IN') AS a, "
                   f"(SELECT count(*) FROM {t}{predicate}) AS b", [{"a": 2, "b": right}], without)


def pruning_reads(c, store, label, sql, rows, files, without=False):
    c.rows(sql, rows, without)
    reads = [a for a in kinds(store, "probe", "read") if a.key in in_data(store)]
    assert {a.key for a in reads} == files, (label, without, store.asked)
    mode = "counts,skip disabled" if without is True else f"{without} disabled" if without else "enabled"
    print(f"Delta bounds {label} {mode}: "
          f"{len(reads)} data-file requests across {len(files)} files")


def pruning_bounds(c):
    """Use one immutable object per add and count every data request, including footer prefetch."""
    with TemporaryDirectory(dir=c.env["TMPDIR"]) as tmp:
        a, b = [Path(tmp) / f"{name}.parquet" for name in ("a", "b")]
        for path, rows in [
            (a, "(5, date '1968-02-29', 'yes'), (null, null, 'yes')"),
            (b, "(20, date '2000-02-29', 'yes'), (21, date '2000-03-01', 'no')"),
        ]:
            result = c.run(f"COPY (SELECT n::integer AS n, d, tag, 99::integer AS p "
                           f"FROM (VALUES {rows}) AS t(n,d,tag)) TO '{path}'")
            assert result.returncode == 0, result.stderr
        data = {path.name: path.read_bytes() for path in (a, b)}

    fields = [{"name": k, "type": v, "nullable": True, "metadata": {}}
              for k, v in [("n", "integer"), ("d", "date"), ("tag", "string"), ("p", "integer")]]
    meta = {"id": "bounds", "format": {"provider": "parquet"}, "configuration": {},
            "partitionColumns": ["p"], "schemaString": json.dumps({"type": "struct", "fields": fields})}
    tight = {"numRecords": 2, "minValues": {"n": 5, "d": "1968-02-29", "p": 99},
             "maxValues": {"n": 5, "d": "1968-02-29", "p": 99}}
    wide = {"numRecords": 2, "tightBounds": False, "nullCount": {"n": 1},
            "minValues": {"n": 19, "d": "2000-01-01"}, "maxValues": {"n": 24, "d": "2000-12-31"}}
    left, right = f"{AT}/a.parquet", f"{AT}/b.parquet"
    both = {left, right}

    def reset(a_stats, b_stats=wide, extra="", evolve=False):
        store = c.fresh()
        actions = [json.dumps({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
                   json.dumps({"metaData": meta})]
        for i, (path, stats) in enumerate(zip(data, (a_stats, b_stats)), 1):
            body = data[path]
            store.put(f"{AT}/{path}", body)
            add = {"path": path, "size": len(body), "partitionValues": {"p": str(i)},
                   "modificationTime": 1, "dataChange": True,
                   "stats": json.dumps(stats) if isinstance(stats, dict) else stats}
            raw = json.dumps(add)
            actions.append('{"add":' + (raw[:-1] + extra + "}" if i == 1 else raw) + "}")
        store.put(log(0), "\n".join(actions).encode())
        if evolve:
            schema = {"type": "struct", "fields": [
                {"name": "late", "type": "long", "nullable": True, "metadata": {}}, *reversed(fields)]}
            store.put(log(1), json.dumps({"metaData": {**meta, "schemaString": json.dumps(schema)}}).encode())
        return store

    t = source(trust="true")
    for without in (False, True):
        for label, pred in [("integer", "n = 5"), ("date", "d = date '1968-02-29'")]:
            s = reset(tight)
            pruning_reads(c, s, label, f"SELECT n, p FROM {t} WHERE {pred}", [{"n": 5, "p": 1}],
                          both if without else {left}, without)
        s = reset(tight)
        pruning_reads(c, s, "equal with null and residual",
                      f"SELECT count(*) AS c FROM {t} WHERE n = 5 AND tag LIKE '%es' AND p = 1",
                      [{"c": 1}], both if without else {left}, without)
        s = reset(tight)
        pruning_reads(c, s, "wide and nulls",
                      f"SELECT min(n) AS lo, max(n) AS hi, count(n) AS c FROM {t} WHERE n >= 5",
                      [{"lo": 5, "hi": 21, "c": 3}], both, without)
        s = reset(tight)
        pruning_reads(c, s, "null arm",
                      f"SELECT n FROM {t} WHERE n IS NULL OR n = 20 ORDER BY n NULLS FIRST",
                      [{"n": None}, {"n": 20}], both, without)
        for label, pred, expected in [("overlapping arms", " WHERE n >= 5", 5), ("unfiltered arm", "", 6)]:
            s = reset(tight)
            pruning_reads(c, s, label,
                          f"SELECT (SELECT count(*) FROM {t} WHERE n = 5) AS a, "
                          f"(SELECT sum(p) FROM {t}{pred}) AS b",
                          [{"a": 1, "b": expected}], both, without)
        for version, expected in [(0, {"n": 5, "d": "1968-02-29", "tag": "yes", "p": 1}),
                                  (1, {"late": None, "p": 1, "tag": "yes", "d": "1968-02-29", "n": 5})]:
            s = reset(tight, evolve=True)
            pruning_reads(c, s, f"version {version}",
                          f"SELECT * FROM {source(version=version, trust="true")} WHERE n = 5", [expected],
                          both if without else {left}, without)

    false_bounds = {**tight, "minValues": {"n": 40}, "maxValues": {"n": 40}}
    for trust, rows, files, without in [
        (None, [{"n": 5, "p": 1}], {left}, False),
        ("false", [{"n": 5, "p": 1}], {left}, False),
        ("true", [], set(), False),
        ("true", [{"n": 5, "p": 1}], both, "skip"),
    ]:
        s = reset(false_bounds)
        pruning_reads(c, s, f"false bounds, trust={trust}",
                      f"SELECT n, p FROM {source(trust=trust)} WHERE n = 5 AND p = 1", rows, files, without)

    s = reset(tight)
    pruning_reads(c, s, "integer", f"SELECT n FROM {t} WHERE n = 5", [{"n": 5}], both, "skip")

    # Each rejected hint would exclude the needed first file if accepted as written.
    for label, stats, extra, pred in [
        ("broken JSON", '{"minValues":{"n":40},"maxValues":{"n":40}', "", "n = 5"),
        ("trailing JSON", '{"minValues":{"n":40},"maxValues":{"n":40}} {}', "", "n = 5"),
        ("missing endpoint", {"minValues": {"n": 40}}, "", "n = 5"),
        ("reversed", {"minValues": {"n": 41}, "maxValues": {"n": 40}}, "", "n = 5"),
        ("overflow", {"minValues": {"n": 2147483648}, "maxValues": {"n": 2147483648}}, "", "n = 5"),
        ("fraction", {"minValues": {"n": 40.0}, "maxValues": {"n": 40.0}}, "", "n = 5"),
        ("string number", {"minValues": {"n": "40"}, "maxValues": {"n": "40"}}, "", "n = 5"),
        ("duplicate object", '{"minValues":{"n":40},"minValues":{"n":40},"maxValues":{"n":40}}', "", "n = 5"),
        ("duplicate endpoint", r'{"minValues":{"n":40,"\u006e":40},"maxValues":{"n":40}}', "", "n = 5"),
        ("duplicate stats", wide, ', "stats": ' + json.dumps(json.dumps(wide)), "n = 5"),
        ("dual representation", wide, ', "stats_parsed": {}', "n = 5"),
        ("unknown metadata", {**wide, "unknown": 1}, "", "n = 5"),
        ("wrong tightBounds", {**wide, "tightBounds": "false"}, "", "n = 5"),
        ("oversize", json.dumps(wide) + " " * 4096, "", "n = 5"),
        ("invalid calendar", {"minValues": {"d": "1900-02-29"}, "maxValues": {"d": "1900-03-01"}}, "",
         "d = date '1968-02-29'"),
        ("unsupported text", {"minValues": {"tag": "zzz"}, "maxValues": {"tag": "zzz"}}, "",
         "tag = 'yes' AND p = 1 AND n IS NOT NULL"),
    ]:
        s = reset(stats, extra=extra)
        pruning_reads(c, s, label, f"SELECT n FROM {t} WHERE {pred}", [{"n": 5}], {left})

    for without in (False, True):
        s = c.fresh("orders_checkpoint")
        tail = [json.loads(line) for line in s.objects[log(2)].splitlines()]
        # A classic checkpoint still supplies the live files and counts from #7. The tail can supply hints.
        add = next(x["add"] for x in tail if "add" in x)
        new_path = f"{AT}/{add['path'].replace('%3D', '=')}"
        sql = f"SELECT amount FROM {t} WHERE amount < 150 ORDER BY amount"
        old = {k for k in s.objects if k.endswith(".parquet") and "/_delta_log/" not in k
               and "/state=IN/" in k}
        pruning_reads(c, s, "checkpoint and tail", sql, [{"amount": 50}, {"amount": 100}],
                      old | {new_path} if without else old, without)
        s = c.fresh("orders_checkpoint")
        add["stats"] = '{"minValues":{"amount":180}'
        s.put(log(2), "\n".join(map(json.dumps, tail)).encode())
        pruning_reads(c, s, "checkpoint with malformed tail stats", sql, [{"amount": 50}, {"amount": 100}],
                      old | {new_path}, without)


def mapped_bounds(c):
    """Bounds and counts of a table that maps columns by name count under physical names, and only they pick the files to ask for."""
    with TemporaryDirectory(dir=c.env["TMPDIR"]) as tmp:
        data = {}
        for name, rows in [("a", "(5, 20), (6, 21)"), ("b", "(20, 5), (21, 6)")]:
            path = Path(tmp) / f"{name}.parquet"
            done = c.run(f'COPY (SELECT v::integer AS "p.n", n::integer AS n FROM (VALUES {rows}) AS t(v,n)) TO \'{path}\'')
            assert done.returncode == 0, done.stderr
            data[path.name] = path.read_bytes()
    fields = [{"name": "n", "type": "integer", "nullable": True,
               "metadata": {"delta.columnMapping.id": 7, "delta.columnMapping.physicalName": "p.n"}},
              {"name": "part", "type": "integer", "nullable": True,
               "metadata": {"delta.columnMapping.id": 3, "delta.columnMapping.physicalName": "n"}}]
    meta = {"id": "mapped", "format": {"provider": "parquet"}, "configuration": {"delta.columnMapping.mode": "name"},
            "partitionColumns": ["part"], "schemaString": json.dumps({"type": "struct", "fields": fields})}
    left, right = f"{AT}/a.parquet", f"{AT}/b.parquet"
    t = source(trust="true")

    def reset(key="p.n", counts=True):
        store = c.fresh()
        actions = [{"metaData": meta}, {"protocol": {"minReaderVersion": 2, "minWriterVersion": 6}}]
        for i, (path, low) in enumerate([("a.parquet", 5), ("b.parquet", 20)], 1):
            store.put(f"{AT}/{path}", data[path])
            stats = {"minValues": {key: low}, "maxValues": {key: low + 1}, **({"numRecords": 2} if counts else {})}
            actions.append({"add": {"path": path, "size": len(data[path]), "partitionValues": {"n": str(i)},
                                    "modificationTime": 1, "dataChange": True, "stats": json.dumps(stats)}})
        store.put(log(0), "\n".join(map(json.dumps, actions)).encode())
        return store

    for without in (False, True):
        for counts in (True, False):
            s = reset(counts=counts)
            pruning_reads(c, s, "physical name", f"SELECT n, part FROM {t} WHERE n = 5", [{"n": 5, "part": 1}],
                          {left, right} if without else {left}, without)
        # Under the name in SQL, they are of no column.
        s = reset("N")
        pruning_reads(c, s, "other name", f"SELECT n, part FROM {t} WHERE n = 5", [{"n": 5, "part": 1}],
                      {left, right}, without)
        s = reset()
        c.rows(f"SELECT count(*) AS c FROM {t} WHERE part = 2", [{"c": 2}], without)
        assert bool(in_data(s)) == without, s.asked


def pruned(c):
    """A partition that the query doesn't want isn't read."""
    s = c.fresh("orders")
    c.rows(f"SELECT sum(amount) AS total FROM {source()} WHERE state = 'IN'", [{"total": 150}])
    assert in_data(s) and all("/state=IN/" in k for k in in_data(s)), s.asked


def encoding(c):
    """A decoded path is the raw key, encoded once on the wire: a literal % becomes %25."""
    s = c.fresh("orders")
    lines = [json.loads(x) for x in s.objects[log(0)].decode().splitlines()]
    for n, line in enumerate(lines):
        if "add" in line:
            raw = f"odd ä%20+&'?#{n}.parquet"
            s.put(f"{AT}/{raw}", s.objects[f"{AT}/{line['add']['path'].replace('%3D', '=')}"])
            line["add"]["path"] = f"odd%20%C3%A4%2520+&'%3F%23{n}.parquet"
    s.put(log(0), "\n".join(map(json.dumps, lines)).encode())
    c.total(300, version=0)
    targets = {a.target for a in s.asked if "/odd" in a.key}
    assert len(targets) == 2 and all(t.startswith("/lake/wh/t%C3%A4%20ble/odd%20%C3%A4%2520%2B%26%27%3F%23") for t in targets), s.asked
    assert all(a.key in s.objects for a in kinds(s, "read")), s.asked


# ---- Versions and discovery


def versions(c):
    """A version that isn't there, or has a gap before it, is refused from the names alone."""
    s = c.fresh("orders")
    c.no_total("version 9", version=9)
    only_listed(s)
    s = c.fresh("orders")
    del s.objects[log(1)]
    c.no_total("missing commit 1")
    only_listed(s)
    c.total(300, version=0)
    s = c.fresh("orders_checkpoint")
    c.no_total("version 0", version=0)
    only_listed(s)
    s = c.fresh()
    c.no_total("404")
    only_listed(s)


def lookalikes(c):
    """Only names right in _delta_log are log entries, even if the store ignores the delimiter."""
    for flat in [False, True]:
        s = c.fresh("orders")
        s.flat = flat
        commit = s.objects[log(2)]
        for name in ["_delta_log/old/00000000000000000003.json", "_delta_log/00000000000000000003.json/x", "_delta_log/_sidecars/00000000000000000009.json",
                     "_delta_log/00000000000000000003.checkpoint.d/x.parquet", "_delta_log_old/00000000000000000003.json", "_delta_log/00000000000000000003.json.tmp"]:
            s.put(f"{AT}/{name}", commit)
        s.put(f"{AT}2/_delta_log/00000000000000000003.json", commit)
        c.total(330)
        assert {a.key for a in in_log(kinds(s, "probe", "read"))} == {log(v) for v in range(3)}, s.asked


def pages(c):
    """A listing in many pages is read to its end. One that breaks, never ends or stops short gives no version."""
    s = c.fresh("orders")
    s.page_size = 1
    c.total(330)
    assert len(kinds(s, "list")) == 3, s.asked

    s = c.fresh("orders")
    s.page_size = 1
    s.on_page = lambda n, text: 403 if n >= 2 else text
    c.no_total("403")
    only_listed(s)

    # A token of its own on every page, without an end.
    s = c.fresh("orders")
    s.on_page = lambda n, text: text.replace(*TERMINAL, 1).replace("</ListBucketResult>", f"<NextContinuationToken>&amp;+{b64(n)}</NextContinuationToken></ListBucketResult>")
    c.no_total("too many files")
    assert len(kinds(s, "list")) == PAGE_CAP, len(kinds(s, "list"))
    only_listed(s)

    # One that comes again, at once or after another.
    for turn in [1, 2]:
        s = c.fresh("orders")
        s.on_page = lambda n, text, turn=turn: text.replace(*TERMINAL, 1).replace("</ListBucketResult>", f"<NextContinuationToken>&amp;+{b64(n % turn)}</NextContinuationToken></ListBucketResult>")
        c.no_total("the same continuation token")
        assert len(kinds(s, "list")) == turn + 1, s.asked
        only_listed(s)


def b64(n):
    return b64encode(f"{AT[5:]}/_delta_log/{n:04d}".encode()).decode()


TERMINAL = ("<IsTruncated>false</IsTruncated>", "<IsTruncated>true</IsTruncated>")
GOES_ON = "<IsTruncated>true</IsTruncated>"
TOKEN = re.compile("<NextContinuationToken>.*?</NextContinuationToken>")


def flag(to):
    return lambda text: text.replace(GOES_ON, to)


def damage(old, new):
    def change(text):
        assert old in text, (old, text)
        return text.replace(old, new, 1)
    return change


# What page 1 of 2 may look like. It has commits 0 and 1, so that believing it gives version 1 without a gap.
def prefixed(text):
    return re.sub(r"<(/?)([A-Z])", r"<\1s3:\2", text).replace("xmlns=", "xmlns:s3=")


def over_full(text, more):
    """`text`, which has two names, with `more` others, half of them directories, and nothing that counts them."""
    text = re.sub("<(KeyCount|MaxKeys)>[^<]*</\\1>", "", text)
    names = [f"<Contents><Key>{AT[5:]}/_delta_log/x{n}</Key></Contents>" if n % 2 else f"<CommonPrefixes><Prefix>{AT[5:]}/_delta_log/x{n}/</Prefix></CommonPrefixes>" for n in range(more)]
    return text.replace("</ListBucketResult>", "".join(names) + "</ListBucketResult>")


S3_SPACE = "http://s3.amazonaws.com/doc/2006-03-01/"
DAMAGED = {
    "no flag": flag(""),
    "empty flag": flag("<IsTruncated></IsTruncated>"),
    "closed flag": flag("<IsTruncated/>"),
    "flag TRUE": flag("<IsTruncated>TRUE</IsTruncated>"),
    "flag 0": flag("<IsTruncated>0</IsTruncated>"),
    "flag no": flag("<IsTruncated>no</IsTruncated>"),
    "flag with an element": flag("<IsTruncated><b>false</b></IsTruncated>"),
    "two flags": flag(GOES_ON * 2),
    "two flags that differ": flag("<IsTruncated>false</IsTruncated>" + GOES_ON),
    "flag only inside another element": flag(f"<Owner>{GOES_ON}</Owner>"),
    "flag only in a comment": flag(f"<!-- {GOES_ON} -->"),
    "another root": lambda text: text.replace("ListBucketResult", "ListBucketsResult"),
    "another namespace": damage("s3.amazonaws.com/doc/2006-03-01", "example.invalid"),
    "another namespace inside": flag('<IsTruncated xmlns="urn:x">true</IsTruncated>'),
    "a prefix for another namespace": lambda text: prefixed(text).replace("s3.amazonaws.com/doc/2006-03-01", "example.invalid"),
    "a prefix that isn't declared": lambda text: prefixed(text).replace("xmlns:s3=", "xmlns:s4="),
    "a prefix that isn't declared, on one element": lambda text: text.replace("IsTruncated>", "s3:IsTruncated>"),
    "a prefix that isn't declared, on an attribute": damage("<Contents>", '<Contents a:b="c">'),
    "a prefix declared only for an element before": damage("<Name>lake</Name>", '<Name xmlns:a="urn:a">lake</Name><New a:b="c"/>'),
    "a prefix taken away": damage("<Contents>", '<Contents xmlns:a="">'),
    "a prefix that is reserved": damage("<Contents>", '<Contents xmlns:xmlns="urn:a">'),
    "a prefix that is XML's own": damage("<Contents>", '<Contents xmlns:xml="urn:a">'),
    "a name with two colons": damage("<Contents>", '<Contents xmlns:a="urn:a" a:b:c="d">'),
    "one attribute under two prefixes": damage("<Contents>", '<Contents xmlns:a="urn:a" xmlns:b="urn:a" a:x="1" b:x="2">'),
    "end tag with another prefix": lambda text: prefixed(text).replace('xmlns:s3=', f'xmlns:s4="{S3_SPACE}" xmlns:s3=').replace("</s3:IsTruncated>", "</s4:IsTruncated>"),
    "a flag outside the namespace": flag('<IsTruncated xmlns="">true</IsTruncated>'),
    "an end tag missing": damage("</Contents>", ""),
    "end tags crossed": damage("</Key>", "</Kye>"),
    "root not closed": damage("</ListBucketResult>", ""),
    "two roots": lambda text: text + "<ListBucketResult/>",
    "text after the root": lambda text: text + "x",
    "text between elements": damage("<Contents>", "x<Contents>"),
    "a bare ampersand": damage("<Name>lake", "<Name>&lake"),
    "an unknown entity": damage("<Name>lake", "<Name>&lake;"),
    "a document type": damage("<ListBucketResult", "<!DOCTYPE x><ListBucketResult"),
    "a control character": damage("<Name>lake", "<Name>la\x01ke"),
    "another encoding": damage('encoding="UTF-8"', 'encoding="UTF-16"'),
    "encoded keys": damage("<Contents>", "<EncodingType>url</EncodingType><Contents>"),
    "a key without a name": damage("<Contents>", "<Contents></Contents><Contents>"),
    "a key from elsewhere": lambda text: re.sub("<Key>[^<]*</Key>", "<Key>wh/other/_delta_log/00000000000000000000.json</Key>", text, count=1),
    "another prefix": damage("/_delta_log/</Prefix>", "/_delta_lag/</Prefix>"),
    "another bucket": damage("<Name>lake", "<Name>lake2"),
    "a bucket without a name": damage("<Name>lake</Name>", "<Name/>"),
    "two buckets": damage("<Name>lake</Name>", "<Name>lake</Name><Name>lake</Name>"),
    "fewer names than it counts": damage("<KeyCount>2</KeyCount>", "<KeyCount>3</KeyCount>"),
    "more names than it counts": damage("<KeyCount>2</KeyCount>", "<KeyCount>1</KeyCount>"),
    "a count that is no number": damage("<KeyCount>2</KeyCount>", "<KeyCount>-2</KeyCount>"),
    # S3 counts a directory as one name, and R2 doesn't document another way.
    "a count without directories": lambda text: text.replace("<Contents>", f"<CommonPrefixes><Prefix>{AT[5:]}/_delta_log/a/</Prefix></CommonPrefixes><Contents>", 1),
    "more names than its most": damage("<MaxKeys>2</MaxKeys>", "<MaxKeys>1</MaxKeys>"),
    "a most over the one asked for": damage("<MaxKeys>2</MaxKeys>", "<MaxKeys>1001</MaxKeys>"),
    "a most that is no number": damage("<MaxKeys>2</MaxKeys>", "<MaxKeys>many</MaxKeys>"),
    "more than 1,000 names": lambda text: over_full(text, 999),
    "nothing": lambda text: "",
    "an error": lambda text: "<Error><Code>InternalError</Code></Error>",
    "HTML": lambda text: "<!DOCTYPE html><html><body>hello</body></html>",
    "half of it": lambda text: text[:text.index("</Contents>") + len("</Contents>")],
    "not UTF-8": lambda text: text.encode().replace(b"<Name>lake", b"<Name>l\xffke"),
}


def damaged_pages(c):
    """A page that isn't exactly a page of a listing gives no version, though its names are a history without a gap."""
    for scheme, store in [("s3", c.s3), ("r2", c.r2)]:
        def refused(what, change, at=1):
            s = c.fresh("orders", store)
            s.page_size = 2
            s.on_page = lambda n, text: change(text) if n == at else text
            try:
                c.refused(f"SELECT sum(amount) AS total FROM {source(scheme=scheme)}", "listing")
                only_listed(s)
                assert len(kinds(s, "list")) == at, s.asked
            except AssertionError as e:
                raise AssertionError(f"{what}: {e}") from e

        for what, change in DAMAGED.items():
            # As the last page it seems to be, and with a token that leads on.
            if what not in ["nothing", "an error", "HTML", "half of it", "not UTF-8"]:
                refused(f"{what}, with a token", change)
            refused(f"{what}, without a token", lambda text: change(TOKEN.sub("", text)))
        refused("true without a token", lambda text: TOKEN.sub("", text))
        refused("true with an empty token", lambda text: TOKEN.sub("<NextContinuationToken/>", text))
        refused("true with a blank token", lambda text: TOKEN.sub("<NextContinuationToken> </NextContinuationToken>", text))
        refused("true with two tokens", lambda text: TOKEN.sub(lambda m: m[0] * 2, text))
        refused("false with a token", flag("<IsTruncated>false</IsTruncated>"))
        for empty in ["<NextContinuationToken/>", "<NextContinuationToken></NextContinuationToken>", "<NextContinuationToken> </NextContinuationToken>"]:
            refused(f"false with {empty}", lambda text: TOKEN.sub(empty, text).replace(GOES_ON, TERMINAL[0]))
        # The page after a good one.
        for what in ["another root", "an error", "root not closed", "HTML"]:
            refused(f"{what}, on page 2", DAMAGED[what], 2)
        refused("no flag, on page 2", damage(TERMINAL[0], ""), 2)
        refused("another request's page, on page 2", lambda text: re.sub("<ContinuationToken>.*?</", "<ContinuationToken>x</", text), 2)


def spaced_pages(c):
    """What XML allows and means the same is read the same."""
    def spaced(n, text):
        text = text.replace("><", ">\r\n\t <").replace("<IsTruncated>", "<IsTruncated >\n ").replace("</IsTruncated>", " </IsTruncated\n>")
        text = text.replace('version="1.0" encoding="UTF-8"', "version = '1.0'  encoding='utf-8' standalone=\"yes\"")
        return "\ufeff" + text.replace("<Contents>", "<!-- a > b & c --><Contents>").replace("<MaxKeys>", "<New a='1' b=\"&lt;\"/><MaxKeys>").replace("wh/t", "&#119;&#x68;/<![CDATA[t]]>") + "\n"

    s = c.fresh("orders")
    s.page_size = 2
    s.on_page = spaced
    c.total(330)
    assert len(kinds(s, "list")) == 2, s.asked
    # The namespace of S3 under a prefix, under two, and with attributes of others.
    two = f' xmlns:x="{S3_SPACE}" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="y" type="z" xml:space="preserve">'
    for change in [prefixed, lambda text: prefixed(text).replace("<s3:Contents>", "<s3:Contents" + two).replace("s3:Key>", "x:Key>"),
                   lambda text: text.replace("<Contents>", "<Contents" + two).replace("Key>", "x:Key>"),
                   lambda text: prefixed(text).replace("<s3:Contents>", f'<Contents xmlns="{S3_SPACE}">').replace("</s3:Contents>", "</Contents>")]:
        s = c.fresh("orders")
        s.page_size = 2
        s.on_page = lambda n, text: spaced(n, change(text))
        c.total(330)
        assert len(kinds(s, "list")) == 2, s.asked
    # As many names as a page may have, and a directory that counts as one.
    s = c.fresh("orders")
    s.on_page = lambda n, text: over_full(text, 997)
    c.total(330)
    s = c.fresh("orders")
    s.put(f"{AT}/_delta_log/dir/x", b"x")
    s.on_page = lambda n, text: text if "<KeyCount>4</KeyCount>" in text and text.count("<CommonPrefixes>") == 1 else 500
    c.total(330)
    # Without the elements that only repeat the request, and without a namespace.
    s = c.fresh("orders")
    s.on_page = lambda n, text: re.sub("<(Name|Prefix|KeyCount|MaxKeys|Delimiter)>[^<]*</\\1>| xmlns=\"[^\"]*\"", "", text)
    c.total(330)


def large_page(c):
    """A page over the limit is refused by its head: the store claims a size here and never sends that much."""
    s = c.fresh("orders")
    s.page_claim = 16 * MIB + 1
    began = monotonic()
    c.no_total("_delta_log")
    assert monotonic() - began < 5 and len(kinds(s, "list")) == 1, (monotonic() - began, s.asked)
    only_listed(s)


def appended(c):
    """A commit that comes after the listing belongs to the next statement."""
    s = c.fresh("orders")
    rest = s.objects[log(2)]
    del s.objects[log(2)]

    def append(asked, answer):
        s.objects[log(2)] = rest
    s.on_object = append
    c.total(350)
    assert log(2) not in {a.key for a in kinds(s, "probe", "read")}, s.asked
    c.total(330)

    # Between two pages: the names of the first one are older, and what the second one has is planned.
    s = c.fresh("orders")
    del s.objects[log(2)]
    s.page_size = 1

    def between(n, text):
        s.objects[log(2)] = rest
        return text
    s.on_page = between
    c.total(330)


# ---- Identity and budgets


def on(key, kind, change):
    def fault(asked, answer):
        if asked.key == key and asked.kind == kind:
            change(answer)
    return fault


def setter(**to):
    def change(answer):
        for name, value in to.items():
            setattr(answer, name, value)
    return change


def probed_tags(c):
    """Without a strong ETag, or with nothing in it, no selected entry is read."""
    for table, key in [("orders", log(1)), ("orders_checkpoint", log(1, "checkpoint.parquet")), ("orders_checkpoint", log(2))]:
        for tag in ["", 'W/"weak"', "bare"]:
            s = c.fresh(table)
            s.on_object = on(key, "probe", setter(tag=tag))
            c.no_total("no strong ETag")
            no_bodies(s)
    s = c.fresh("orders")
    s.put(log(1), b"")
    c.no_total("is empty")
    no_bodies(s)


def budgets(c):
    """What is too large is refused by its size."""
    for table, key, size, why in [("orders", log(1), 64 * MIB + 1, "limit of 67108864 for a commit"),
                                  ("orders_checkpoint", log(1, "checkpoint.parquet"), 512 * MIB + 1, "limit of 536870912 for a checkpoint")]:
        s = c.fresh(table)
        s.on_object = on(key, "probe", setter(total=size))
        c.no_total(why)
        no_bodies(s)
    s = c.fresh("orders")
    for v in range(3, 5):
        s.put(log(v), b'{"commitInfo":{}}')

    def large(asked, answer):
        answer.total = 60 * MIB
    s.on_object = large
    c.no_total("limit of 268435456 for all commits")
    no_bodies(s)


def large_commits(c):
    """Commits that don't fit in one round of reads are still applied in their order."""
    for late in [False, True]:
        s = c.fresh("orders")
        for v in [3, 4]:
            s.put(log(v), json.dumps({"commitInfo": {"pad": "x" * (20 * MIB)}}).encode())
        # The last commit takes out the file that commit 2 added.
        [added] = [a["add"]["path"] for a in map(json.loads, s.objects[log(2)].splitlines()) if "add" in a]
        s.put(log(5), json.dumps({"remove": {"path": added, "dataChange": True}}).encode())
        waits = [0.5] if late else []
        s.on_object = on(log(5), "read", lambda answer: sleep(waits.pop()) if waits else None)
        c.total(150)
        # Iceblood asks again for what is late, by its own clock, so a slow machine may see a commit asked for twice.
        reads = [(a.key, a.range) for a in in_log(kinds(s, "read"))]
        assert sorted(key for key, _ in set(reads)) == [log(v) for v in range(6)], s.asked
        assert not late or reads.count((log(5), f"bytes=-{len(s.objects[log(5)])}")) > 1, s.asked


def changed_commits(c):
    """The read of a commit has to answer with the tag and size of the probe."""
    for change in [setter(tag='"other"'), setter(tag='W/"weak"'), setter(tag="")]:
        s = c.fresh("orders")
        s.on_object = on(log(1), "read", change)
        c.no_total("changed after it was found")
        assert not in_data(s), s.asked

    # Rewritten for good, with the same and with another size.
    for other in [lambda b: b.replace(b'"dataChange":true', b'"dataChange":TRUE'), lambda b: b + b"\n"]:
        s = c.fresh("orders")

        def rewrite(asked, answer, s=s, other=other):
            if asked.key == log(1) and asked.kind == "probe":
                s.objects[log(1)] = other(s.objects[log(1)])
        s.on_object = rewrite
        c.no_total("changed after it was found")
        assert not in_data(s), s.asked

    # Cut off and then answered with another object: the tag has to be that of the bytes that count.
    s = c.fresh("orders")
    tries = []

    def cut(asked, answer):
        if asked.key == log(1) and asked.kind == "read":
            tries.append(asked)
            if len(tries) == 1:
                answer.cut = 10
            else:
                answer.tag = '"other"'
    s.on_object = cut
    c.no_total("changed after it was found")
    assert len(tries) == 2 and not in_data(s), s.asked

    # Cut off and answered again with the same object is no fault.
    s = c.fresh("orders")
    tries.clear()

    def again(asked, answer):
        if asked.key == log(1) and asked.kind == "read":
            tries.append(asked)
            if len(tries) == 1:
                answer.cut = 10
    s.on_object = again
    c.total(330)
    assert len(tries) == 2, s.asked


def changed_checkpoints(c):
    """Range reads of a checkpoint refuse another strong tag. That a weak or missing one passes is a limit, noted here."""
    key = log(1, "checkpoint.parquet")
    s = c.fresh("orders_checkpoint")
    s.on_object = on(key, "read", setter(tag='"other"'))
    c.no_total("it was changed while it was read")
    assert not in_data(s), s.asked
    for tag in ['W/"weak"', ""]:
        s = c.fresh("orders_checkpoint")
        s.on_object = on(key, "read", setter(tag=tag))
        c.total(330)


def ranges(c):
    """An answer that isn't the range asked for is refused by its head, or is the whole object."""
    def whole(asked, answer):
        answer.status, answer.body = 200, s.objects[asked.key]

    # A store that ignores Range answers a probe with too much, which isn't taken in.
    s = c.fresh("orders")
    s.on_object = lambda asked, answer: whole(asked, answer) if asked.kind == "probe" else None
    c.no_total("_delta_log")
    no_bodies(s)
    # All of a commit is what was asked for.
    s = c.fresh("orders")
    s.on_object = lambda asked, answer: whole(asked, answer) if asked.key == log(1) and asked.kind == "read" else None
    c.total(330)
    # So is all of a checkpoint that is small enough for one range.
    key = log(1, "checkpoint.parquet")
    s = c.fresh("orders_checkpoint")
    s.on_object = lambda asked, answer: whole(asked, answer) if asked.key == key and asked.kind == "read" else None
    c.total(330)

    # More or less than the size that was probed, another total, or none that can be read, or another place than all of it, though
    # size, ETag and bytes are right. And a probe that isn't about the last byte. Each is asked for a few times with pauses, so these
    # run side by side, and the client's native tests have more of them.
    size = len((ROOT / "orders/_delta_log" / log(1).rpartition("/")[2]).read_bytes())
    elsewhere = setter(place=f"bytes 7-{size + 6}/{size}")
    wrong = [("s3", "read", lambda a: setattr(a, "body", a.body + b" ")), ("s3", "read", lambda a: setattr(a, "body", a.body[:-1])),
             ("s3", "read", setter(place="bytes 0-9/10")), ("s3", "read", setter(place="")), ("s3", "read", elsewhere), ("r2", "read", elsewhere),
             ("s3", "read", setter(place=f"bytes 1-{size - 1}/{size}")), ("s3", "probe", setter(place=f"bytes 0-0/{size}")), ("r2", "probe", setter(place=f"bytes 0-0/{size}"))]

    def refused(case):
        scheme, kind, change = case
        own = Check(c.binary, c.env["HOME"])
        s = own.fresh("orders", own.r2 if scheme == "r2" else own.s3)
        s.on_object = on(log(1), kind, change)
        own.refused(f"SELECT sum(amount) AS total FROM {source(scheme=scheme)}", log(1)[len(AT) + 1:])
        assert not in_data(s), s.asked
        if kind == "probe":
            no_bodies(s)
        return own.runs

    with ThreadPoolExecutor(3) as pool:
        c.runs += sum(pool.map(refused, wrong))
    # One that comes right when asked again.
    s = c.fresh("orders")
    places = [f"bytes 7-{size + 6}/{size}", None]
    s.on_object = on(log(1), "read", lambda a: setattr(a, "place", places.pop(0)))
    c.total(330)
    assert not places, places
    # A limit of Iceblood's ranges, noted here: if the length is right, it compares nothing of Content-Range for a checkpoint.
    for place in ["bytes 7-{}/{}", ""]:
        s = c.fresh("orders_checkpoint")
        size = len(s.objects[key])
        s.on_object = on(key, "read", setter(place=place.format(size + 6, size)))
        c.total(330)


# ---- What is refused without a request


def opt_in(c):
    s = c.fresh("orders")
    for immutable in [None, "false"]:
        c.refused(f"SELECT count(*) FROM {source(immutable=immutable)}", OPT_IN)
    c.refused(f"SELECT count(*) FROM read_delta('s3://{AT}', immutable => true, tag => 'x')", "option tag")
    c.refused(f"SELECT count(*) FROM read_delta('s3://{AT}', immutable => true, immutable => true)", "option immutable")
    c.refused(f"SELECT count(*) FROM read_delta('s3://{AT}', immutable => 'maybe')", "option immutable")
    c.refused(f"SELECT count(*) FROM {source(version=-1)}", "version -1")
    # On disk the option doesn't exist, as before.
    c.refused(f"SELECT count(*) FROM read_delta('{(ROOT / 'orders').as_posix()}', immutable => true)", "option immutable")
    assert not s.asked and not c.r2.asked, s.asked


def roots(c):
    s = c.fresh("orders")
    for at in ["lake", "lake/", "/wh/t", "lake//t", "lake/wh//t", "lake/t//", "lake/./t", "lake/../t", "lake/wh/..", "lake/t?versionId=1", "lake/t?", "lake/t#x",
               "lake/a%2Fb", "lake/a%20b", "lake/a\\b", "key:secret@lake/t", "key@lake/t", "lake:9000/t", "Lake/t", "la_ke/t", "la/t", "-lake/t", "lake-/t", "la..ke/t",
               "lake/a:b", "lake/a\tb", "lake/a\nb", "lake/a\x01b", "lake/a\x7fb"]:
        c.refused(f"SELECT count(*) FROM {source(at)}", "root of a remote Delta table")
    for scheme in ["s3a", "s3n", "S3", "gs", "abfss", "az", "http", "https", "\x01s3", "\x03s3"]:
        c.refused(f"SELECT count(*) FROM {source(scheme=scheme)}", "root of a remote Delta table")
    assert not s.asked and not c.r2.asked, s.asked
    # What may be a secret isn't repeated.
    for at in ["key:hush@lake/t", "lake/t?X-Amz-Signature=hush"]:
        assert "hush" not in c.run(f"SELECT count(*) FROM {source(at)}").stderr
    # One slash at the end is the same root.
    c.rows(f"SELECT sum(amount) AS total FROM {source(AT + '/')}", [{"total": 330}])
    assert all("//" not in a.target for a in s.asked), s.asked


def attached(c):
    s = c.fresh("orders")
    c.refused(f"ATTACH 's3://{AT}' AS shop (TYPE delta); SELECT count(*) FROM shop", OPT_IN)
    c.refused(f"ATTACH 's3://{AT}' AS shop (TYPE delta); SHOW TABLES FROM shop", OPT_IN)
    c.refused(f"ATTACH 's3://{AT}' AS shop (TYPE delta, IMMUTABLE true, MODE 'x'); SELECT count(*) FROM shop", "option mode")
    c.refused("ATTACH 's3://lake/a//b' AS shop (TYPE delta, IMMUTABLE true); SHOW TABLES FROM shop", "root of a remote Delta table")
    # The promise is for one root, not for every table below a directory.
    c.refused("ATTACH 's3://lake/wh' AS wh (TYPE delta, IMMUTABLE true); SELECT count(*) FROM wh.\"tä ble\"", OPT_IN)
    assert not s.asked, s.asked
    shop = f"ATTACH 's3://{AT}' AS shop (TYPE delta, IMMUTABLE true); "
    c.rows(shop + "SELECT sum(amount) AS total FROM shop", [{"total": 330}])
    c.rows(shop + "SELECT sum(amount) AS total FROM shop AT (VERSION => 1)", [{"total": 350}])
    lists = {a.query["prefix"] for a in kinds(s, "list")}
    assert lists == {"wh/tä ble/_delta_log/"}, lists


def onelake(c):
    store = AzureStore("test-token")
    setup = c.setup
    c.env["ONELAKE_TEST_TOKEN"] = "test-token"
    try:
        for workspace, item, table in [("MyWorkspace", "Sales.Lakehouse", "orders"),
                                       ("f9cfa232-609e-4ea8-baba-5450971b5560", "5482cd99-c497-4a94-a369-b7684a685673", "orders_checkpoint")]:
            store.reset()
            path = f"{item}/Tables/dbo/tä ble"
            root = f"{workspace}@onelake.dfs.fabric.microsoft.com/{path}"
            url = f"abfss://{root}"
            store.put_tree(f"{workspace}/{path}", ROOT / table)
            store.page_size = 1
            c.setup = (f"CREATE SECRET fabric (TYPE azure, PROVIDER access_token, ACCESS_TOKEN getenv('ONELAKE_TEST_TOKEN'), "
                       f"SCOPE '{url}', ENDPOINT '{store.address}'); ")
            query = f"SELECT sum(amount) AS total FROM {source(root, scheme='abfss')}"
            c.refused(f"SELECT * FROM {source(root, scheme='abfss', immutable=None)}", OPT_IN)
            assert not store.asked
            c.rows(query, [{"total": 330}])
            assert store.pages > 1 and not store.wrong, store.wrong
            c.rows(f"SELECT count(*) AS n FROM {source(root, scheme='abfss')}", [{"n": 3}])
            c.rows(f"SELECT sum(amount) AS total FROM {source(root, version=1, scheme='abfss')}", [{"total": 350}])
            c.rows(f"ATTACH '{url}' AS shop (TYPE delta, IMMUTABLE true); SELECT sum(amount) AS total FROM shop", [{"total": 330}])
            assert not store.wrong, store.wrong

        store.page_size = 5000
        # A page with no direct files can still point at the next page.
        store.pages = 0
        store.on_page = lambda n, text: (re.sub(r"<Blobs>.*</Blobs>", "<Blobs/>", text)
                                         .replace("<NextMarker></NextMarker>", "<NextMarker>&amp;+0</NextMarker>") if n == 1 else text)
        c.rows(query, [{"total": 330}])
        assert store.pages == 2
        store.on_page = lambda n, text: text
        for i in range(1001):
            store.put(f"{workspace}/{path}/_delta_log/ignored-{i}", b"")
        c.rows(query, [{"total": 330}])
        for old, new in [("<NextMarker></NextMarker>", ""), ("</NextMarker>", "</NextMarker><NextMarker/>"),
                         ("<Blobs>", "<Blobs/><Blobs>"), ('ContainerName="', 'ContainerName="other'),
                         ("<Name>", "<Name>elsewhere/"), ("<Name>", '<Name Encoded="true">')]:
            store.on_page = lambda n, text: text.replace(old, new)
            c.refused(query, "page of the listing")
        store.page_size = 1
        store.pages = 0
        store.on_page = lambda n, text: text if n == 1 else text[:-1]
        c.refused(query, "page of the listing")
        store.on_page = lambda n, text: re.sub(r"<NextMarker>.*?</NextMarker>", "<NextMarker>&amp;+1</NextMarker>", text)
        c.refused(query, "same continuation token")
        store.page_size = 5000
        store.on_page = lambda n, text: text
        for tag in ["", '"different"']:
            store.on_object = on(f"{workspace}/{path}/_delta_log/{2:020d}.json", "read", setter(tag=tag))
            c.refused(query, "log entry changed")
        assert not store.wrong, store.wrong
        store.reset()
        for bad in ["@onelake.dfs.fabric.microsoft.com/item/t", "user@"+root, root.replace(".com/", ".com.other/"),
                    root.replace(".com/", ".com:443/"), root + "/../t", root + "?token=hush", root + "/a%2Fb"]:
            c.refused(f"SELECT * FROM {source(bad, scheme='abfss')}", "root of a remote Delta table")
        assert not store.asked
    finally:
        c.setup = setup
        del c.env["ONELAKE_TEST_TOKEN"]
        store.close()


def outside(c):
    """Nothing in the log leads out of the root."""
    for path in ["s3://other/x.parquet", "file:///etc/hosts", "/etc/hosts", "../x.parquet", "a/%2E%2E/%2E%2E/x.parquet", "a%2Fb", "https://example.invalid/x"]:
        for action in ["add", "remove"]:
            s = c.fresh("orders")
            entry = {"path": path, "dataChange": True}
            if action == "add":
                entry |= {"partitionValues": {"state": "IN"}, "size": 1, "modificationTime": 1}
            s.put(log(3), json.dumps({action: entry}).encode())
            c.no_total("isn't a plain relative one")
            assert not in_data(s), s.asked


CHECKS = [snapshots, json_requests, checkpoint_requests, physical_counts, false_counts, physical_counts_filters, pruning_bounds, mapped_bounds, pruned, encoding, versions, lookalikes, pages, damaged_pages, spaced_pages, large_page, appended, probed_tags, budgets, large_commits,
          changed_commits, changed_checkpoints, ranges, opt_in, roots, attached, outside, onelake]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="Iceblood CLI built with the Delta reader")
    parser.add_argument("only", nargs="*", help="names of checks to run, or all")
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve()) if Path(args.binary).is_file() else which(args.binary)
    if not binary:
        parser.error(f"Cannot find {args.binary}")
    unknown = set(args.only) - {f.__name__ for f in CHECKS}
    if unknown:
        parser.error(f"No such check: {', '.join(sorted(unknown))}")
    failed = []
    with TemporaryDirectory() as home:
        c = Check(binary, home)
        for check in CHECKS:
            if args.only and check.__name__ not in args.only:
                continue
            try:
                check(c)
                print("PASS remote", check.__name__)
            except AssertionError as e:
                failed.append(check.__name__)
                print("FAIL remote", check.__name__, "—", str(e)[:3000])
    if failed:
        raise SystemExit(f"{len(failed)} remote checks failed: {', '.join(failed)}")
    print(f"PASS — {c.runs} CLI invocations against loopback S3, R2 and Azure Blob routes")


if __name__ == "__main__":
    main()
