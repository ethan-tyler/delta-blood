"""Run the designated Delta Acceptance Testing cases against an Iceblood CLI built with the Delta reader.

python3 run_dat.py /path/to/iceblood [--archive v0.0.8_dat_workloads.tar.gz] [--details]

dat.json pins the release by its SHA-256 and lists each case. The archive goes to a temporary directory, as do the
workloads of those cases and nothing else of it. Nothing of DAT is kept, installed or written to this checkout.
DAT states no license, so a failure is told without DAT's values and filters unless --details asks for them.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import datetime
from decimal import Decimal
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
import time
import urllib.parse
import urllib.request

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent
TRUSTED = "trusted log stats"
MODES = {"default": [], TRUSTED: [], "trusted without counts,skip": ["--without", "counts,skip"]}
# The types of this reader, as Delta's schemas, Iceblood and Arrow name them.
DELTA_TYPES = {"long": "BIGINT", "integer": "INTEGER", "string": "VARCHAR", "boolean": "BOOLEAN", "date": "DATE",
               "float": "FLOAT", "double": "DOUBLE", "binary": "BLOB", "timestamp": "TIMESTAMP WITH TIME ZONE", "timestamp_ntz": "TIMESTAMP"}
DESCRIBED = ["column_name", "column_type", "null", "key", "default", "extra"]
ARROW_TYPES = {pa.int64(): "BIGINT", pa.int32(): "INTEGER", pa.string(): "VARCHAR", pa.bool_(): "BOOLEAN", pa.date32(): "DATE",
               pa.float32(): "FLOAT", pa.float64(): "DOUBLE", pa.binary(): "BLOB"}
AREAS = {"log replay", "unknown fields, actions and writer features", "checkpoints", "versions and schemas", "values and partitions",
         "filters and statistics", "column mapping by name", "decimals", "deletion vectors",
         "broken tables", "features beyond this reader"}


def type_name(kind, names):
    """Iceblood's name of a type of Delta or Arrow. A decimal has its precision and scale in it."""
    if isinstance(kind, str) and kind.startswith("decimal("):
        return kind.upper()
    if isinstance(kind, pa.Decimal128Type):
        return f"DECIMAL({kind.precision},{kind.scale})"
    if isinstance(kind, pa.TimestampType):
        return "TIMESTAMP" if kind.tz is None else "TIMESTAMP WITH TIME ZONE"
    return names.get(kind, str(kind))


class Mismatch(Exception):
    """The reader, or the corpus, isn't as the manifest says. What may have values of DAT in it goes to `details`."""

    def __init__(self, what, details=""):
        super().__init__(what)
        self.details = details


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def fetch(release, to):
    for wait in [2, 10, 30, None]:
        try:
            with urllib.request.urlopen(release["url"], timeout=60) as response, open(to, "wb") as out:
                # One byte more than there should be is enough to know that it isn't the pinned archive.
                out.write(response.read(release["size"] + 1))
            return to
        except (OSError, http.client.HTTPException) as e:
            if wait is None:
                raise Mismatch(f"the archive can't be downloaded: {e}") from e
            time.sleep(wait)


def check_archive(release, archive):
    if archive.stat().st_size != release["size"] or digest(archive) != release["sha256"]:
        raise Mismatch(f"the archive isn't the pinned {release['tag']} archive")


def member_parts(name):
    """The parts of a member's path below the archive's root, which no member may leave, whether it is wanted or not."""
    parts = name.removeprefix("./").split("/")
    if name != "." and (any(p in {"", ".", ".."} for p in parts) or "\\" in name or "\0" in name):
        raise Mismatch(f"the archive has the unsafe path {name!r}")
    return parts


def extract(archive, workloads, to):
    """Only the files and directories of these workloads. Each has to be there. All names are checked before the first file
    is written. An empty directory is made, too: a table with an empty log isn't one without a log. Returns the names of
    all specs in the archive, designated or not."""
    found, specs = set(), []
    with tarfile.open(archive, "r:gz") as tar:
        members = [(member, member_parts(member.name)) for member in tar.getmembers()]
        for member, parts in members:
            if len(parts) == 3 and parts[1] == "specs" and parts[2].endswith(".json"):
                specs.append(f"{parts[0]}/{parts[2].removesuffix('.json')}")
            if len(parts) < 2 or parts[0] not in workloads or parts[1] not in {"delta", "specs", "expected"}:
                continue
            if member.isdir():
                to.joinpath(*parts).mkdir(parents=True, exist_ok=True)
                continue
            if not member.isfile():
                raise Mismatch(f"{member.name} isn't a regular file")
            # With today's date: what cleans up temporary directories by age would take files with DAT's.
            member.mtime = time.time()
            tar.extract(member, to, filter="data")
            found.add(parts[0])
    if missing := sorted(workloads - found):
        raise Mismatch(f"the archive lacks the designated workloads {', '.join(missing)}")
    return specs


def names_digest(names):
    return hashlib.sha256("".join(f"{name}\n" for name in sorted(names)).encode()).hexdigest()


def check_inventory(specs, designated, undesignated):
    """Every spec of the archive is a case, a difference, or one of those that were left out on purpose, which the manifest
    has by number and digest. So none disappears from the run unnoticed, and none is new without a decision."""
    if missing := sorted(designated - set(specs)):
        raise Mismatch(f"the archive lacks the designated specs {', '.join(missing)}")
    rest = [spec for spec in specs if spec not in designated]
    if len(specs) != len(set(specs)) or len(rest) != undesignated["count"] or names_digest(rest) != undesignated["names_sha256"]:
        raise Mismatch(f"the archive has {len(rest)} specs that aren't designated, with the digest {names_digest(rest)}. "
                       f"The manifest accounts for {undesignated['count']} with {undesignated['names_sha256']}")


def once(pairs):
    """An object of the manifest, in which JSON would let the last of two equal keys win."""
    if len(dict(pairs)) != len(pairs):
        raise Mismatch(f"an object in the manifest has a key twice: {', '.join(key for key, _ in pairs)}")
    return dict(pairs)


def check_manifest(manifest):
    """Nothing that this runner would pass over: no unknown key or area, and no case twice."""
    def keys(what, entry, needed, allowed=frozenset()):
        if not needed <= set(entry) <= needed | allowed:
            raise Mismatch(f"{what} in the manifest has the keys {', '.join(sorted(entry))}")
    keys("the top level", manifest, {"release", "undesignated", "cases", "differences"})
    keys("the release", manifest["release"], {"tag", "commit", "url", "sha256", "size"})
    keys("undesignated", manifest["undesignated"], {"count", "names_sha256"})
    for case in manifest["cases"]:
        keys(f"the case {case.get('spec')}", case, {"spec", "area"} | ({"refused", "dat_error"} if "refused" in case else set()),
             {"absent"} if "refused" in case else {"trusted_count"})
        if case["area"] not in AREAS or case.get("absent", "log") not in {"log", "data file"} or case.get("trusted_count", "log") != "log":
            raise Mismatch(f"the case {case['spec']} in the manifest has an unknown area or value")
    for case in manifest["differences"]:
        keys(f"the difference {case.get('spec')}", case, {"spec", "differs", "result_sha256"})
    names = [c["spec"] for c in manifest["cases"] + manifest["differences"]]
    if not manifest["cases"] or len(set(names)) != len(names):
        raise Mismatch("the manifest has no cases, or one twice")


def run(binary, sql, mode):
    command = [binary, "--no-init", "--workers", "2", "--mode", "json", *MODES[mode], sql]
    return subprocess.run(command, text=True, encoding="utf-8", capture_output=True, timeout=120)


def answer(binary, sql, mode, names):
    """The values of each row, all of which have to have exactly the columns `names`, in that order."""
    done = run(binary, sql, mode)
    if done.returncode != 0:
        raise Mismatch(f"the statement failed with exit code {done.returncode}", f"{sql}\n{done.stderr.strip()}")
    # Tuples of pairs, so that an object isn't taken for an array and a repeated key isn't lost.
    # A number with a point keeps its digits, as a double could be close to a wrong decimal. See plain. So does -0, whose
    # sign an integer would lose. Any other integer is exact.
    rows = json.loads(done.stdout, object_pairs_hook=tuple, parse_float=lambda digits: {"decimal": digits},
                      parse_int=lambda digits: {"decimal": digits} if digits == "-0" else int(digits))
    if not isinstance(rows, list) or not all(isinstance(row, tuple) for row in rows):
        raise Mismatch("the answer isn't an array of objects", f"{sql}\n{done.stdout[:500]}")
    for n, row in enumerate(rows, 1):
        same(f"columns of row {n}", names, [name for name, _ in row], sql)
    return [[value for _, value in row] for row in rows]


def refusal(binary, sql, mode, table, message, files):
    """The CLI ends with 1 if a statement fails. A crash, a usage error or a partial answer isn't a refusal, and neither
    is a failure for another reason: the whole diagnostic is compared. {data file} stands for one of `files`, as the manifest
    doesn't have DAT's file names, and a table with several live ones may be refused for any of them."""
    done = run(binary, sql, mode)
    if done.returncode != 1 or done.stdout.strip():
        raise Mismatch(f"the statement isn't refused, but ends with exit code {done.returncode}", f"{sql}\n{done.stdout[:500]}{done.stderr.strip()}")
    if "{data file}" in message and not files:
        raise Mismatch("the table has no live data file that the diagnostic could name")
    possible = [f"iceblood: {message.replace('{table}', table.as_posix()).replace('{data file}', file)}" for file in files or [""]]
    if done.stderr.strip() not in possible:
        raise Mismatch("unexpected diagnostic", f"{sql}\nexpected {possible!r}\nreceived {done.stderr.strip()!r}")


def quoted(name):
    return '"' + name.replace('"', '""') + '"'


def query(table, spec, mode="default"):
    if odd := set(spec) - {"type", "version", "columns", "predicate", "expected", "error"}:
        raise Mismatch(f"this runner doesn't know {', '.join(sorted(odd))} in a spec")
    path = table.as_posix().replace("'", "''")
    version = f", version => {spec['version']}" if "version" in spec else ""
    trust = ", trust_log_stats => true" if mode != "default" else ""
    columns = ", ".join(map(quoted, spec["columns"])) if "columns" in spec else "*"
    where = f" WHERE {spec['predicate']}" if "predicate" in spec else ""
    return f"SELECT {columns} FROM read_delta('{path}'{version}{trust}){where}"


def real(value):
    """A float or double by its exact value, which Python has as a double. -0.0 isn't 0.0."""
    return {"real": repr(float(value))}


def plain(value, kind):
    """A value that PyArrow read, as Iceblood's JSON has it."""
    if value is None:
        return None
    if kind in {"FLOAT", "DOUBLE"}:
        return real(value)
    if kind == "BLOB":
        return "".join(chr(b) if 32 <= b <= 126 and b not in b"\\'\"" else f"\\x{b:02X}" for b in value)
    if isinstance(value, Decimal):
        # JSON writes one without digits after the point like any integer.
        return int(value) if value.as_tuple().exponent == 0 else {"decimal": format(value, "f")}
    if isinstance(value, datetime.datetime):
        zone = "" if value.tzinfo is None else "+00"
        if zone:
            value = value.astimezone(datetime.UTC).replace(tzinfo=None)
        fraction = f".{value.microsecond:06}".rstrip("0") if value.microsecond else ""
        return value.isoformat(sep=" ", timespec="seconds") + fraction + zone
    return value.isoformat() if isinstance(value, datetime.date) else value


def received(value, kind):
    """A value of Iceblood's JSON, in which only a float or double isn't compared as it is written. Iceblood has strings for
    what isn't finite, so a number that only rounding makes infinite, or zero, is wrong."""
    if kind not in {"FLOAT", "DOUBLE"}:
        return value
    if isinstance(value, str) and value in {"nan", "inf", "-inf"}:
        return real(value)
    if type(value) is not int and not isinstance(value, dict):
        return value
    digits = Decimal(value["decimal"] if isinstance(value, dict) else value)
    # Rounded once, from the digits: by way of a double, some would become the neighbor of the nearest float.
    number = pa.scalar(str(digits)).cast(pa.float32()).as_py() if kind == "FLOAT" else float(digits)
    if math.isinf(number) or (number == 0) != digits.is_zero():
        raise Mismatch(f"a number is beyond the range of {kind}", str(digits))
    return real(number)


def bag(rows):
    """Rows in any order, each as often as it is there. JSON keeps true apart from 1, and null from an empty string."""
    return Counter(json.dumps(row, ensure_ascii=False) for row in rows)


def canonical_digest(columns, rows):
    """The SHA-256 of the columns and the multiset of rows, as README.md describes it."""
    lines = [json.dumps(row, ensure_ascii=False).encode() for row in rows]
    head = json.dumps([list(column) for column in columns], ensure_ascii=False).encode()
    return hashlib.sha256(b"".join(line + b"\n" for line in [head, *sorted(lines)])).hexdigest()


def expected_table(file):
    """Spark writes an instant as INT96, which has no time zone in Parquet. PyArrow would take it for a wall time, and
    for one in nanoseconds, which don't reach as far as Spark's years."""
    parquet = pq.ParquetFile(file, coerce_int96_timestamp_unit="us")
    table, physical = parquet.read(), {c.path: c.physical_type for c in map(parquet.schema.column, range(len(parquet.schema)))}
    instant = pa.timestamp("us", "UTC")
    return table.cast(pa.schema([f.with_type(instant) if physical.get(f.name) == "INT96" else f for f in table.schema]))


def expected_rows(folder):
    """The rows of the Parquet files in a folder, which Spark wrote, and the columns with their types."""
    tables = [expected_table(f) for f in sorted(folder.glob("*.parquet"))]
    if not tables:
        raise Mismatch("the corpus has no expected data")
    columns = [(f.name, type_name(f.type, ARROW_TYPES)) for f in tables[0].schema]
    if any([(f.name, f.type) for f in t.schema] != [(f.name, f.type) for f in tables[0].schema] for t in tables):
        raise Mismatch("the files of the expected data have different columns")
    rows = [[plain(v, kind) for v, (_, kind) in zip(row, columns, strict=True)] for t in tables for row in zip(*(c.to_pylist() for c in t.columns), strict=True)]
    return columns, rows


def described(binary, sql, mode):
    return [(row[0], row[1]) for row in answer(binary, f"DESCRIBE {sql}", mode, DESCRIBED)]


def same(what, expected, received, context=""):
    if expected != received:
        raise Mismatch(f"unexpected {what}", f"{context}\nexpected {expected!r}\nreceived {received!r}")


def check_rows(binary, columns, rows, sql, mode, *, expected_count=None):
    same("columns", columns, described(binary, sql, mode), sql)
    answered = [[received(v, kind) for v, (_, kind) in zip(row, columns, strict=True)] for row in answer(binary, sql, mode, [name for name, _ in columns])]
    want, got = bag(rows), bag(answered)
    if want != got:
        raise Mismatch(f"rows: {(want - got).total()} missing and {(got - want).total()} unexpected of {len(rows)} expected",
                       f"{sql}\nmissing {dict(want - got)}\nunexpected {dict(got - want)}")
    # As JSON, as Python takes True and 1.0 for 1.
    count = answer(binary, f"SELECT count(*) AS n FROM ({sql}) AS t", mode, ["n"])
    expected_count = len(rows) if expected_count is None else expected_count
    same("count", json.dumps([[expected_count]]), json.dumps(count), sql)


def log_actions(table):
    logs = sorted((table / "_delta_log").glob("*.json"))
    return [json.loads(line) for log in logs for line in log.read_text(encoding="utf-8").splitlines()]


def live_files(table, version=None):
    """The data files of the table at this version, or the latest, by its JSON commits. All of them have to be there."""
    logs = {int(log.stem): log for log in (table / "_delta_log").glob("*.json") if log.stem.isdigit()}
    if not logs or sorted(logs) != list(range(len(logs))):
        raise Mismatch("the live files aren't known without all commits")
    if version is not None and version not in logs:
        raise Mismatch(f"the table has no commit for version {version}")
    live = set()
    for number in sorted(logs):
        if version is not None and number > version:
            break
        actions = [json.loads(line) for line in logs[number].read_text(encoding="utf-8").splitlines()]
        # A file that gets another deletion vector is removed and added in one commit, in any order.
        for kind, change in [("remove", live.discard), ("add", live.add)]:
            for action in actions:
                if kind in action:
                    change(urllib.parse.unquote(action[kind]["path"]))
    return sorted(live)


def logged_count(table, rows):
    """The false number of rows that the log of this table declares. It is taken from the log and not from the manifest."""
    actions = log_actions(table)
    if any("remove" in a for a in actions):
        raise Mismatch("the table with the declared false count removes files")
    count = sum(json.loads(a["add"]["stats"])["numRecords"] for a in actions if "add" in a)
    if count == rows:
        raise Mismatch("the log has the right count, so there is no difference to declare")
    return count


def check_nested(binary, folder, sql, mode, count):
    # CLI JSON renders containers as strings. COPY preserves types, parent validity and map entries.
    expected = pa.concat_tables([expected_table(f) for f in sorted(folder.glob("*.parquet"))])
    same("row count in the corpus", count, len(expected))
    with TemporaryDirectory() as tmp:
        dest = Path(tmp) / "result.parquet"
        path = str(dest).replace("'", "''")
        done = run(binary, f"COPY ({sql}) TO '{path}'", mode)
        same("COPY exit code", 0, done.returncode, done.stderr)
        actual = pq.read_table(dest)
    same("nested schema", expected.schema, actual.schema, sql)
    same("nested rows", bag(expected.to_pylist()), bag(actual.to_pylist()), sql)
    result = answer(binary, f"SELECT count(*) AS n FROM ({sql}) AS t", mode, ["n"])
    same("count", json.dumps([[count]]), json.dumps(result), sql)


def check_read(binary, spec, folder, sql, mode, case, table):
    if case["spec"] == "types_nested_types/types_nested_types_read_all":
        return check_nested(binary, folder / "expected_data", sql, mode, spec["expected"]["rowCount"])
    columns, rows = expected_rows(folder / "expected_data")
    same("row count in the corpus", spec["expected"]["rowCount"], len(rows))
    # A declared false count is confined to the trusted count query. Schema and rows still come from DAT.
    expected_count = logged_count(table, len(rows)) if mode == TRUSTED and "trusted_count" in case else None
    check_rows(binary, columns, rows, sql, mode, expected_count=expected_count)


def check_snapshot(binary, spec, sql, mode):
    fields = json.loads(spec["expected"]["metadata"]["schemaString"])["fields"]
    same("schema", [(f["name"], type_name(f["type"], DELTA_TYPES)) for f in fields], described(binary, sql, mode), sql)


def check_difference(binary, sql, spec, case, table, mode):
    """A table that DAT's own reader refuses and this one reads. It isn't a pass, but it has to stay as documented. DAT
    has no result for it. All of the table's data files are live, so PyArrow reads the expected rows from them. That they
    are what was reviewed is known by the digest, as the manifest has no rows of DAT."""
    if "error" not in spec:
        raise Mismatch("DAT expects a result, so this isn't the documented difference")
    columns, rows = expected_rows(table)
    same("digest of the reviewed result", case["result_sha256"], canonical_digest(columns, rows))
    check_rows(binary, columns, rows, sql, mode)


def check_absent(table, absent):
    """Iceblood says that it can't read a path, but not why. So exactly one path is missing: the log's directory, or one
    of the files that the log adds. Returns that path."""
    if absent == "log":
        missing = [] if (table / "_delta_log").exists() or not table.is_dir() else ["_delta_log"]
    else:
        missing = [a["add"]["path"] for a in log_actions(table) if "add" in a and not (table / a["add"]["path"]).exists()]
    if len(missing) != 1:
        raise Mismatch(f"{len(missing)} paths are missing in the table, and not one {absent}")
    return missing[0]


def check(binary, top, case, mode):
    workload, name = case["spec"].split("/")
    file = top / workload / "specs" / f"{name}.json"
    if not file.is_file():
        raise Mismatch("the archive lacks the designated spec")
    spec = json.loads(file.read_text(encoding="utf-8"))
    table = top / workload / "delta"
    sql = query(table, spec, mode)
    if spec["type"] not in {"read", "snapshot"}:
        raise Mismatch(f"this runner can't check a spec of type {spec['type']}")
    if "differs" in case:
        check_difference(binary, sql, spec, case, table, mode)
    elif "refused" in case:
        # DAT itself says whether the table is broken, or only beyond this reader.
        same("answer to whether DAT expects an error", case["dat_error"], "error" in spec)
        files = []
        if "absent" in case:
            files = [check_absent(table, case["absent"])]
        elif "{data file}" in case["refused"]:
            files = live_files(table, spec.get("version"))
        refusal(binary, sql, mode, table, case["refused"], files)
    elif "error" in spec:
        raise Mismatch("DAT expects an error, but the manifest a result")
    elif spec["type"] == "read":
        check_read(binary, spec, top / workload / "expected" / name, sql, mode, case, table)
    else:
        check_snapshot(binary, spec, sql, mode)


def outcome(binary, top, case, mode, details=False):
    """Any exception is a failure of the case. Only a Mismatch is known to have no value of DAT in its text."""
    try:
        check(binary, top, case, mode)
    except Mismatch as e:
        return False, f"FAIL {case['spec']} [{mode}]: {e}{f'\n{e.details}' if details and e.details else ''}"
    except Exception as e:  # noqa: BLE001
        return False, f"FAIL {case['spec']} [{mode}]: {type(e).__name__}{f': {e}' if details else ''}"
    if "differs" in case:
        return True, f"DIFFERS {case['spec']} [{mode}]: {case['differs']}"
    if mode == TRUSTED and "trusted_count" in case:
        return True, f"DIFFERS {case['spec']} [{mode}]: count(*) is the false one of the log; schema and rows agree"
    return True, f"PASS {case['spec']} [{mode}]{' refused' if 'refused' in case else ''}"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("binary", type=Path, help="Iceblood CLI built with the Delta reader")
    parser.add_argument("--archive", type=Path, help="the pinned archive, if it is there already")
    parser.add_argument("--details", action="store_true", help="tell failures with DAT's values and filters: not for public logs")
    parser.add_argument("--manifest", type=Path, default=ROOT / "dat.json")
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"), object_pairs_hook=once)
    check_manifest(manifest)
    release, cases, differences = manifest["release"], manifest["cases"], manifest["differences"]
    everything = cases + differences
    binary = str(args.binary.resolve(strict=True))
    with TemporaryDirectory(prefix="dat-") as temp:
        archive = args.archive or fetch(release, Path(temp) / "dat.tar.gz")
        check_archive(release, archive)
        print(f"DAT {release['tag']} sha256 {release['sha256']}")
        top = Path(temp) / "workloads"
        specs = extract(archive, {c["spec"].split("/")[0] for c in everything}, top)
        check_inventory(specs, {c["spec"] for c in everything}, manifest["undesignated"])
        with ThreadPoolExecutor(min(4, os.cpu_count() or 1)) as pool:
            jobs = [pool.submit(outcome, binary, top, case, mode, args.details) for case in everything for mode in MODES]
            results = [job.result() for job in jobs]
    for _, line in results:
        print(line)
    failed = sum(not passed for passed, _ in results)
    refused = sum("refused" in c for c in cases)
    for mode in MODES:
        passed = [line.split(" ", 1)[0] for ok, line in results if ok and f" [{mode}]" in line]
        print(f"{mode}: {passed.count('PASS')} pass, {passed.count('DIFFERS')} differ as documented, {len(everything) - len(passed)} fail")
    print(f"{'FAIL' if failed else 'PASS'} — {len(cases)} DAT cases in {len(MODES)} modes: {len(cases) - refused} with results, {refused} refused. {len(differences)} known differences. {failed} failures")
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Mismatch as e:
        sys.exit(f"FAIL {e}")
