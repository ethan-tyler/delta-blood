"""The DAT runner fails for a changed archive, a missing or extra case and a wrong answer. It needs no Blood and no network.

python3 -m unittest discover -s acceptance
"""
from contextlib import redirect_stdout
import datetime
from decimal import Context, Decimal
import hashlib
import io
import json
import math
from pathlib import Path
import struct
import sys
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_dat

ROWS = [{"id": 1, "on": True, "day": "1970-01-02"}, {"id": 1, "on": True, "day": "1970-01-02"}, {"id": 2, "on": None, "day": None}]
COLUMNS = [("id", "BIGINT"), ("on", "BOOLEAN"), ("day", "DATE")]
SCHEMA = {"fields": [{"name": "id", "type": "long"}, {"name": "on", "type": "boolean"}, {"name": "day", "type": "date"}]}

# Answers as told in the file beside it, in place of Iceblood.
CLI = """#!{python}
import json, pathlib, sys
told = json.loads(pathlib.Path(__file__).with_name("told.json").read_text())
sql = sys.argv[-1]
# The options of the three modes, and no others. The last one goes with trusted statistics only.
common = ["--no-init", "--workers", "2", "--mode", "json"]
if sys.argv[1:-1] not in [common, common + ["--without", "counts,skip"]] or ("--without" in sys.argv and "trust_log_stats => true" not in sql):
    sys.exit("unexpected arguments: " + repr(sys.argv[1:]))
if "/bad/" in sql:
    table = sql.split("'")[1]
    print(told["stderr"].replace("{table}", table), file=sys.stderr)
    sys.exit(told["exit"])
if "/odd/" in sql and told["strict"]:
    sys.exit(1)
if "/odd/" in sql:
    told.update(told["odd"])
if "raw" in told and sql.startswith(told["for"]) and told.get("only", "") in sql:
    print(told["raw"])
elif sql.startswith("DESCRIBE"):
    print(json.dumps([dict(column_name=n, column_type=t, null="YES", key=None, default=None, extra=None) for n, t in told["columns"]]))
elif sql.startswith("SELECT count(*)"):
    n = told.get("trusted_metadata_count", told["count"]) if "/good/" in sql and "trust_log_stats => true" in sql and "--without" not in sys.argv else told["count"]
    print(json.dumps([dict(n=n)]))
else:
    print(json.dumps(told["shortcut" if "--without" in sys.argv else "rows"]))
"""


class RunDat(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.top = Path(temp.name)
        corpus = self.top / "corpus"
        for workload in ["good", "bad", "odd"]:
            (corpus / workload / "specs").mkdir(parents=True)
            (corpus / workload / "delta" / "_delta_log").mkdir(parents=True)
            (corpus / workload / "delta" / "_delta_log" / "0.json").write_text("{}")
        self.spec(corpus, "good/read", {"type": "read", "expected": {"rowCount": 3}})
        self.spec(corpus, "good/snapshot", {"type": "snapshot", "expected": {"metadata": {"schemaString": json.dumps(SCHEMA)}}})
        self.spec(corpus, "bad/read", {"type": "read", "error": {"errorCode": "X"}})
        self.spec(corpus, "odd/read", {"type": "read", "error": {"errorCode": "X"}})
        # The log of this one adds two files, of which one is there.
        adds = [json.dumps({"add": {"path": f}}) for f in ["here.parquet", "gone.parquet"]]
        (corpus / "bad" / "delta" / "_delta_log" / "0.json").write_text("\n".join(adds))
        (corpus / "bad" / "delta" / "here.parquet").touch()
        self.corpus = corpus
        data = corpus / "good" / "expected" / "read" / "expected_data"
        data.mkdir(parents=True)
        # Two files, as Spark writes them, with the rows in another order than the CLI has them.
        for n, (ids, on, day) in enumerate([([2, 1], [None, True], [None, datetime.date(1970, 1, 2)]), ([1], [True], [datetime.date(1970, 1, 2)])]):
            pq.write_table(pa.table({"id": pa.array(ids, pa.int64()), "on": pa.array(on, pa.bool_()), "day": pa.array(day, pa.date32())}), data / f"{n}.parquet")
        self.bad = {"spec": "bad/read", "area": "broken tables", "refused": "{table} has a gap", "dat_error": True}
        self.manifest = {
            "undesignated": {"count": 0, "names_sha256": run_dat.names_digest([])},
            "cases": [{"spec": "good/read", "area": "log replay"}, {"spec": "good/snapshot", "area": "log replay"}, self.bad],
            "differences": [{"spec": "odd/read", "differs": "it reads"}],
        }
        self.archive = self.top / "dat.tar.gz"
        self.odd = {}
        # Invented, with one row twice.
        self.odd_table([(70, "pear"), (80, None), (70, "pear")])
        self.told = {"columns": COLUMNS, "rows": ROWS, "shortcut": ROWS, "count": 3, "exit": 1, "stderr": "iceblood: {table} has a gap", "strict": False, "odd": self.odd}
        self.cli = self.top / "cli"
        self.cli.write_text(CLI.replace("{python}", sys.executable))
        self.cli.chmod(0o755)

    def spec(self, corpus, name, spec):
        workload, name = name.split("/")
        (corpus / workload / "specs" / f"{name}.json").write_text(json.dumps(spec))

    def odd_table(self, rows):
        """The table of the difference has these rows, the manifest their digest, and the CLI gives them the other way round."""
        columns = [("n", "INTEGER"), ("s", "VARCHAR")]
        table = pa.table({"n": pa.array([n for n, _ in rows], pa.int32()), "s": pa.array([s for _, s in rows], pa.string())})
        pq.write_table(table, self.corpus / "odd" / "delta" / "part.parquet")
        told = [{"n": n, "s": s} for n, s in rows[::-1]]
        self.odd.update(columns=columns, rows=told, shortcut=told, count=len(rows))
        self.manifest["differences"][0].update(result_sha256=run_dat.canonical_digest(columns, rows))
        self.pack()

    def pack(self, *others):
        with tarfile.open(self.archive, "w:gz") as tar:
            tar.add(self.corpus, ".")
            for member in others:
                tar.addfile(member)
        self.manifest["release"] = {"tag": "t", "commit": "c", "url": "", "sha256": run_dat.digest(self.archive), "size": self.archive.stat().st_size}

    def run_it(self, *more):
        (self.top / "told.json").write_text(json.dumps(self.told))
        manifest = self.top / "dat.json"
        manifest.write_text(json.dumps(self.manifest))
        out = io.StringIO()
        args = ["run_dat.py", str(self.cli), "--archive", str(self.archive), "--manifest", str(manifest), *more]
        with mock.patch.object(sys, "argv", args), redirect_stdout(out):
            code = run_dat.main()
        return code, out.getvalue()

    def assert_fails(self, what, count):
        code, out = self.run_it()
        self.assertEqual(code, 1, out)
        self.assertIn(what, out)
        self.assertIn(f"{count} failures", out)

    def test_right_answers_pass(self):
        code, out = self.run_it()
        self.assertEqual(code, 0, out)
        self.assertIn("PASS — 3 DAT cases in 3 modes: 2 with results, 1 refused. 1 known differences. 0 failures", out)
        self.assertNotIn("PASS odd", out)

    def test_wrong_rows_fail(self):
        for rows in [ROWS[:2], ROWS + ROWS[2:], [ROWS[0], ROWS[2], ROWS[2]], [{**ROWS[0], "on": 1}, *ROWS[1:]], [*ROWS[:2], {**ROWS[2], "day": ""}], []]:
            with self.subTest(rows=rows):
                self.told["rows"] = self.told["shortcut"] = rows
                self.assert_fails("rows: ", 3)

    def test_one_wrong_mode_fails(self):
        self.told["shortcut"] = ROWS[:1]
        self.assert_fails("FAIL good/read [trusted without counts,skip]", 1)

    def test_each_mode_has_its_own_arguments(self):
        common = ["--no-init", "--workers", "2", "--mode", "json"]
        modes = {"default": (common, False), "trusted log stats": (common, True), "trusted without counts,skip": ([*common, "--without", "counts,skip"], True)}
        self.assertEqual(list(run_dat.MODES), list(modes))
        (self.top / "told.json").write_text(json.dumps(self.told))
        for mode, (options, trusted) in modes.items():
            for case, statements in [*zip(self.manifest["cases"], [3, 1, 1], strict=True), (self.manifest["differences"][0], 3)]:
                with self.subTest(mode=mode, case=case["spec"]), mock.patch.object(run_dat.subprocess, "run", wraps=run_dat.subprocess.run) as ran:
                    passed, line = run_dat.outcome(str(self.cli), self.corpus, case, mode)
                    self.assertTrue(passed, line)
                    self.assertEqual(ran.call_count, statements)
                    table = (self.corpus / case["spec"].split("/")[0] / "delta").as_posix()
                    for call in ran.call_args_list:
                        command = call.args[0]
                        self.assertEqual(command[:-1], [str(self.cli), *options])
                        self.assertIn(f"read_delta('{table}'{', trust_log_stats => true' if trusted else ''})", command[-1])

    def test_wrong_schemas_and_counts_fail(self):
        self.told["columns"] = [("id", "INTEGER"), *COLUMNS[1:]]
        self.assert_fails("unexpected schema", 6)
        self.told["columns"] = [COLUMNS[1], COLUMNS[0], COLUMNS[2]]
        self.assert_fails("unexpected columns", 6)

    def test_only_the_exact_count_passes(self):
        for count in [2, 3.0, "3", None, [3]]:
            with self.subTest(count=count):
                self.told["count"] = count
                self.assert_fails("unexpected count", 3)
        self.told["for"] = "SELECT count(*)"
        for raw in ["[]", '[{"n":3},{"n":3}]', '[{"m":3}]', '[{"n":3,"n":3}]', "[3]", '{"n":3}', "null"]:
            with self.subTest(raw=raw):
                self.told["raw"] = raw
                self.assert_fails("FAIL good/read", 6)

    def test_decimals_are_compared_digit_by_digit(self):
        self.told["columns"] = [("d", "DECIMAL(38,18)"), ("n", "DECIMAL(38,0)")]
        exact = "12345678901234567890.123456789012345678"
        table = pa.table({"d": pa.array([Decimal(exact), None, Decimal("-1.5")], pa.decimal128(38, 18)), "n": pa.array([10**38 - 1, -7, None], pa.decimal128(38, 0))})
        data = self.corpus / "good" / "expected" / "read" / "expected_data"
        for f in data.glob("*.parquet"):
            f.unlink()
        pq.write_table(table, data / "0.parquet")
        schema = {"fields": [{"name": "d", "type": "decimal(38,18)"}, {"name": "n", "type": "decimal(38,0)"}]}
        self.spec(self.corpus, "good/snapshot", {"type": "snapshot", "expected": {"metadata": {"schemaString": json.dumps(schema)}}})
        self.pack()
        half = "-1.500000000000000000"
        rows = '[{"d":%s,"n":%s},{"d":null,"n":-7},{"d":%s,"n":null}]'
        self.told.update({"for": "SELECT *", "only": "/good/"})
        self.told["raw"] = rows % (exact, "9" * 38, half)
        code, out = self.run_it()
        self.assertEqual(code, 0, out)
        # The last digit, a scale that is too small, a double and text aren't the decimal.
        for wrong in [exact[:-1] + "9", exact[:-1], "1.2345678901234567e19", f'"{exact}"']:
            with self.subTest(wrong=wrong):
                self.told["raw"] = rows % (wrong, "9" * 38, half)
                self.assert_fails("rows: ", 3)

    def test_a_declared_false_count_changes_only_the_trusted_count_expectation(self):
        def log(*actions):
            (self.corpus / "good" / "delta" / "_delta_log" / "0.json").write_text("\n".join(map(json.dumps, actions)))
            self.pack()
        add = {"add": {"path": "a", "stats": json.dumps({"numRecords": 40})}}
        log(add)
        self.manifest["cases"][0]["trusted_count"] = "log"
        self.told["trusted_metadata_count"] = 40
        code, out = self.run_it()
        self.assertEqual(code, 0, out)
        self.assertIn("PASS good/read [default]", out)
        self.assertIn("DIFFERS good/read [trusted log stats]: count(*) is the false one of the log", out)
        self.assertIn("PASS good/read [trusted without counts,skip]", out)
        self.assertIn("trusted log stats: 2 pass, 2 differ as documented, 0 fail", out)
        for wrong in [41, 3]:
            self.told["trusted_metadata_count"] = wrong
            self.assert_fails("FAIL good/read [trusted log stats]: unexpected count", 1)
        self.told["trusted_metadata_count"] = 40
        self.told["count"] = 40
        self.assert_fails("FAIL good/read [trusted without counts,skip]: unexpected count", 2)
        self.told["count"] = 3
        self.told["rows"] = ROWS[:1]
        self.assert_fails("FAIL good/read [default]: rows: ", 2)
        self.told["rows"] = ROWS
        # A log that is right, or whose live files aren't just those that it adds, has nothing to declare.
        log({"add": {"path": "a", "stats": json.dumps({"numRecords": 3})}})
        self.assert_fails("no difference to declare", 1)
        log(add, {"remove": {"path": "a"}})
        self.assert_fails("removes files", 1)

    def expect(self, table):
        """Spark's rows for good/read, in place of those of setUp."""
        data = self.corpus / "good" / "expected" / "read" / "expected_data"
        for f in data.glob("*.parquet"):
            f.unlink()
        pq.write_table(table, data / "0.parquet", use_deprecated_int96_timestamps="instant" in table.schema.names)
        self.pack()

    def test_floats_times_and_bytes_are_compared_exactly(self):
        utc, at = datetime.UTC, datetime.datetime(1969, 12, 31, 23, 59, 59, 120000)
        # Two instants outside of what nanoseconds reach, which INT96 in microseconds has to keep.
        columns = {"f": ("FLOAT", "float", pa.array([0.1, -0.0, float("nan")], pa.float32())), "d": ("DOUBLE", "double", pa.array([0.1, float("-inf"), 1e300], pa.float64())),
                   "b": ("BLOB", "binary", pa.array([b"a'\\\xff", b"", None], pa.binary())), "wall": ("TIMESTAMP", "timestamp_ntz", pa.array([at, None, at.replace(microsecond=0)], pa.timestamp("us")))}
        self.told["columns"] = [(name, kind) for name, (kind, _, _) in columns.items()]
        self.spec(self.corpus, "good/snapshot", {"type": "snapshot", "expected": {"metadata": {"schemaString": json.dumps({"fields": [{"name": n, "type": t} for n, (_, t, _) in columns.items()]})}}})
        self.expect(pa.table({name: values for name, (_, _, values) in columns.items()}))
        self.told.update({"for": "SELECT *", "only": "/good/"})
        right = [r'{"f":0.1,"d":0.1,"b":"a\\x27\\x5C\\xFF","wall":"1969-12-31 23:59:59.12"}', '{"f":-0.0,"d":"-inf","b":"","wall":null}', '{"f":"nan","d":1e+300,"b":null,"wall":"1969-12-31 23:59:59"}']
        self.told["raw"] = f"[{','.join(right)}]"
        code, out = self.run_it("--details")
        self.assertEqual(code, 0, out)
        for a, b in [('"f":0.1', '"f":0.10001'), ('"d":0.1', '"d":0.10000000000000002'), ('"d":0.1', '"d":"0.1"'), ("-0.0", "0.0"), ('"-inf"', '"inf"'), ('"nan"', "null"), ("59.12", "59.120001"), ("FF", "FE")]:
            with self.subTest(wrong=b):
                self.told["raw"] = f"[{','.join(right)}]".replace(a, b)
                self.assertNotEqual(self.told["raw"], f"[{','.join(right)}]")
                self.assert_fails("rows: 1 missing and 1 unexpected of 3 expected", 3)
        self.assertEqual(run_dat.plain(at.replace(tzinfo=utc), "TIMESTAMP WITH TIME ZONE"), "1969-12-31 23:59:59.12+00")

    def test_the_sign_of_zero_and_the_range_of_numbers_are_kept(self):
        kinds = {"DOUBLE": pa.float64(), "FLOAT": pa.float32()}
        self.told.update({"for": "SELECT *", "only": "/good/", "count": 1})
        self.spec(self.corpus, "good/read", {"type": "read", "expected": {"rowCount": 1}})
        for kind, arrow in kinds.items():
            self.told["columns"] = [("x", kind)]
            self.spec(self.corpus, "good/snapshot", {"type": "snapshot", "expected": {"metadata": {"schemaString": json.dumps({"fields": [{"name": "x", "type": kind.lower()}]})}}})
            for expected, right, wrong in [(0.0, ["0.0", "0"], ["-0.0", "-0", "1e-999", "-1e-999"]), (-0.0, ["-0.0", "-0"], ["0.0", "0", "-1e-999"]),
                                           (float("inf"), ['"inf"'], ["1e999", "1" + "0" * 400, "Infinity", '"-inf"', '"Infinity"']), (float("-inf"), ['"-inf"'], ["-1e999", "-Infinity", '"inf"'])]:
                self.expect(pa.table({"x": pa.array([expected], arrow)}))
                for token in right + wrong:
                    with self.subTest(kind=kind, expected=expected, token=token[:9]):
                        self.told["raw"] = f'[{{"x":{token}}}]'
                        code, out = self.run_it()
                        self.assertEqual(code, 0 if token in right else 1, out)
                        self.assertIn(f"{0 if token in right else 3} failures", out)

    def test_a_float_has_the_precision_and_range_of_one(self):
        # The float nearest to 0.1, as its shortest digits, as a double and as its neighbors.
        nearest = run_dat.plain(pa.scalar(0.1, pa.float32()).as_py(), "FLOAT")
        for digits in ["0.1", "0.10000000149011612"]:
            self.assertEqual(run_dat.received({"decimal": digits}, "FLOAT"), nearest)
        for digits in ["0.10000001", "0.099999994"]:
            self.assertNotEqual(run_dat.received({"decimal": digits}, "FLOAT"), nearest)
        self.assertNotEqual(run_dat.received({"decimal": "0.1"}, "DOUBLE"), nearest)
        # In the range of a double only.
        for digits in ["3.5e38", "-3.5e38", "1e-46"]:
            run_dat.received({"decimal": digits}, "DOUBLE")
            with self.subTest(digits=digits), self.assertRaisesRegex(run_dat.Mismatch, "beyond the range of FLOAT"):
                run_dat.received({"decimal": digits}, "FLOAT")
    def test_a_float_is_rounded_once_from_its_digits(self):
        # The bits are those of IEEE 754, and not computed by the runner. A tie goes to the even one.
        nearest = [
            ("1.0000000596046448", 0x3F800001), ("1.000000059604644775390624", 0x3F800000), ("1.000000059604644775390625", 0x3F800000), ("1.000000059604644775390626", 0x3F800001),
            ("1.000000178813934326171874", 0x3F800001), ("1.000000178813934326171875", 0x3F800002), ("16777217", 0x4B800000), ("16777219", 0x4B800002),
            ("7.006492321624086e-46", 0x00000001), ("1.401298464324817e-45", 0x00000001), ("1.1754943508222875e-38", 0x00800000),
            ("3.4028234663852886e38", 0x7F7FFFFF), ("3.4028235677973365e38", 0x7F7FFFFF), ("340282356779733661637539395458142568447", 0x7F7FFFFF), ("0.0", 0x00000000), ("-0", 0x80000000)]
        for digits, bits in nearest:
            for digits, bits in [(digits, bits), (f"-{digits}", bits | 0x80000000)] if digits[0] != "-" else [(digits, bits)]:
                with self.subTest(digits=digits):
                    value, = struct.unpack(">f", struct.pack(">I", bits))
                    # As a token that JSON takes for an integer comes, too.
                    for token in [{"decimal": digits}, *([int(digits)] if digits.lstrip("-").isdigit() and digits != "-0" else [])]:
                        got = float(run_dat.received(token, "FLOAT")["real"])
                        self.assertEqual((got, math.copysign(1, got)), (value, math.copysign(1, value)))
                        self.assertEqual(run_dat.received(token, "FLOAT"), run_dat.plain(value, "FLOAT"))
        # The tie above the largest float goes to infinity, and the one below the smallest to zero: 2**-150, in full.
        smallest_tie = str(Decimal(5**150).scaleb(-150, Context(prec=200)))
        for digits in ["340282356779733661637539395458142568448", "3.4028235677973367e38", "7.006492321624085e-46", smallest_tie]:
            for digits in [digits, f"-{digits}"]:
                with self.subTest(digits=digits), self.assertRaisesRegex(run_dat.Mismatch, "beyond the range of FLOAT"):
                    run_dat.received({"decimal": digits}, "FLOAT")

    def test_an_integer_or_a_decimal_has_no_negative_zero(self):
        for kind in ["BIGINT", "DECIMAL(38,0)"]:
            self.assertNotEqual(run_dat.received({"decimal": "-0"}, kind), 0)

    def test_nested_reads_compare_child_values_and_parent_validity(self):
        folder = self.top / "nested"
        (folder / "expected_data").mkdir(parents=True)
        expected = pa.table({"item": [{"n": 1}, {"n": None}, None]})
        pq.write_table(expected, folder / "expected_data" / "part.parquet")

        def export(binary, sql, mode):
            self.assertTrue(sql.startswith("COPY (SELECT *) TO "))
            pq.write_table(actual, sql.split("'")[1])
            return mock.Mock(returncode=0, stderr="")

        def check():
            run_dat.check_read("cli", {"expected": {"rowCount": 3}}, folder, "SELECT *", "default",
                               {"area": "nested types"}, self.top)

        with mock.patch.object(run_dat, "run", export), mock.patch.object(run_dat, "answer", return_value=[[3]]):
            actual = expected
            check()
            for rows in [[{"n": 2}, {"n": None}, None], [{"n": 1}, None, None]]:
                actual = pa.table({"item": rows})
                with self.assertRaisesRegex(run_dat.Mismatch, "unexpected nested rows"):
                    check()

    def test_int96_is_an_instant_beyond_the_range_of_nanoseconds(self):
        file = self.top / "instant.parquet"
        instants = [datetime.datetime(9999, 12, 31, 1, 2, 3), datetime.datetime(1, 1, 1), None]
        pq.write_table(pa.table({"instant": pa.array(instants, pa.timestamp("us")), "n": [1, 2, 3]}), file, use_deprecated_int96_timestamps=True)
        (folder := self.top / "expected").mkdir()
        file.rename(folder / file.name)
        columns, rows = run_dat.expected_rows(folder)
        self.assertEqual(columns, [("instant", "TIMESTAMP WITH TIME ZONE"), ("n", "BIGINT")])
        self.assertEqual(rows, [["9999-12-31 01:02:03+00", 1], ["0001-01-01 00:00:00+00", 2], [None, 3]])

    def test_true_isnt_a_count_of_one(self):
        self.odd_table([(70, "pear")])
        self.assertEqual(self.run_it()[0], 0)
        self.odd["count"] = True
        self.assert_fails("unexpected count", 3)

    def test_every_row_needs_the_right_columns(self):
        second = ROWS[1]
        for wrong in [{"id": 1, "no": True, "day": second["day"]}, {"on": True, "id": 1, "day": second["day"]}, {"id": 1, "on": True}, {**second, "more": 1}, {}]:
            with self.subTest(row=wrong):
                self.told["rows"] = self.told["shortcut"] = [ROWS[0], wrong, ROWS[2]]
                self.assert_fails("unexpected columns of row 2", 3)

    def test_a_result_of_another_shape_fails(self):
        self.told["for"] = "SELECT *"
        for raw in ["null", "{}", "3", "[null]", "[[1,true,null]]", '[{"id":1,"id":1,"on":true,"day":null}]', "", "[", "[] []"]:
            with self.subTest(raw=raw):
                self.told["raw"] = raw
                # The read and the difference, each in all three modes.
                self.assert_fails("FAIL good/read", 6)

    def test_only_a_refusal_for_the_right_reason_passes(self):
        right = self.told["stderr"]
        others = ["", "iceblood: can't read {table}", right + " and more", "warning\n" + right, "iceblood: {table}/x has a gap", right.replace("{table}", "/other")]
        for told in [{"exit": 0}, {"exit": 2}, {"exit": 139}, *({"stderr": e} for e in others)]:
            with self.subTest(told=told):
                self.told.update({"exit": 1, "stderr": right, **told})
                self.assert_fails("FAIL bad/read", 3)

    def test_a_data_file_in_a_diagnostic_has_to_be_live(self):
        log = self.corpus / "bad" / "delta" / "_delta_log"
        def commit(version, *actions):
            (log / f"{version:020}.json").write_text("".join(json.dumps({kind: {"path": path}}) + "\n" for kind, path in actions))
        (log / "0.json").unlink()
        commit(0, ("add", "old.parquet"), ("add", "a%20b.parquet"))
        # The second file gets a deletion vector, and its add comes first.
        commit(1, ("add", "a%20b.parquet"), ("remove", "a%20b.parquet"), ("remove", "old.parquet"), ("add", "new.parquet"))
        for name in ["old.parquet", "a b.parquet", "new.parquet", "stray.parquet", "_delta_log/1.checkpoint.parquet"]:
            (self.corpus / "bad" / "delta" / name).touch()
        self.pack()
        self.bad["refused"] = "bad type in {table}/{data file}"
        for name, live in [("a b.parquet", True), ("new.parquet", True), ("old.parquet", False), ("stray.parquet", False), ("_delta_log/1.checkpoint.parquet", False), ("{data file}", False)]:
            with self.subTest(name=name):
                self.told["stderr"] = f"iceblood: bad type in {{table}}/{name}"
                code, out = self.run_it()
                self.assertEqual(code, 0 if live else 1, out)
        self.assertEqual(run_dat.live_files(self.corpus / "bad" / "delta", 0), ["a b.parquet", "old.parquet"])
        for version in [-1, 2, 99]:
            with self.subTest(version=version), self.assertRaisesRegex(run_dat.Mismatch, f"no commit for version {version}$"):
                run_dat.live_files(self.corpus / "bad" / "delta", version)
        # Without a live file, not even the placeholder itself is a name for one.
        commit(2, ("remove", "a%20b.parquet"), ("remove", "new.parquet"))
        self.pack()
        self.assertEqual(self.told["stderr"], "iceblood: bad type in {table}/{data file}")
        self.assert_fails("no live data file", 3)
        # Without the first commit, or without any, nothing says what is live.
        for path in sorted(log.glob("*.json")):
            path.unlink()
            self.pack()
            self.assert_fails("live files aren't known", 3)

    def test_a_missing_file_isnt_any_failure_to_read(self):
        self.bad.update(refused="can't read {table}/{data file}", absent="data file")
        right = "iceblood: can't read {table}/gone.parquet"
        self.told["stderr"] = right
        self.assertEqual(self.run_it()[0], 0)
        for other in ["iceblood: can't read {table}/here.parquet", "iceblood: can't read {table}/_delta_log", "iceblood: can't read {table}", "iceblood: can't read /etc/hosts", right + ".crc"]:
            with self.subTest(stderr=other):
                self.told["stderr"] = other
                self.assert_fails("unexpected diagnostic", 3)
        # The same message for a file that is there would have another cause, such as its permissions.
        self.told["stderr"] = right
        (self.corpus / "bad" / "delta" / "gone.parquet").touch()
        self.pack()
        self.assert_fails("paths are missing", 3)
        # As would one where more is missing than was meant to be.
        (self.corpus / "bad" / "delta" / "gone.parquet").unlink()
        (self.corpus / "bad" / "delta" / "here.parquet").unlink()
        self.pack()
        self.assert_fails("paths are missing", 3)

    def test_a_missing_log_has_to_be_missing(self):
        self.bad.update(refused="can't read {table}", absent="log")
        self.told["stderr"] = "iceblood: can't read {table}"
        self.assert_fails("paths are missing", 3)
        # An empty one is there.
        (self.corpus / "bad" / "delta" / "_delta_log" / "0.json").unlink()
        self.pack()
        self.assert_fails("paths are missing", 3)
        (self.corpus / "bad" / "delta" / "_delta_log").rmdir()
        self.pack()
        self.assertEqual(self.run_it()[0], 0)
        self.told["stderr"] = "iceblood: can't read {table}/_delta_log"
        self.assert_fails("unexpected diagnostic", 3)

    def test_a_difference_that_is_gone_fails(self):
        self.told["strict"] = True
        self.assert_fails("FAIL odd/read", 3)

    def test_a_difference_has_to_give_the_reviewed_result(self):
        right = dict(self.odd)
        n = right["rows"]
        # The first line has only right rows, but not each as often as it is there.
        for wrong in [{"rows": []}, {"rows": n[:1]}, {"rows": n[:2]}, {"rows": n + n[:1]}, {"rows": [n[0], n[1], n[1]]},
                      {"rows": [*n[:2], {"n": 70, "s": "plum"}]}, {"rows": [*n[:2], {"n": 70.0, "s": "pear"}]}, {"rows": [*n[:2], {"n": "70", "s": "pear"}]},
                      {"rows": [*n[:2], {"s": "pear", "n": 70}]}, {"rows": [*n[:2], {"n": 70, "t": "pear"}]}, {"rows": None}, {"rows": {}}, {"rows": [None] * 3},
                      {"columns": []}, {"columns": [("n", "BIGINT"), ("s", "VARCHAR")]}, {"columns": right["columns"][::-1]}, {"count": 4}, {"count": None}]:
            with self.subTest(wrong=wrong):
                self.odd.update(right, **wrong)
                if "rows" in wrong:
                    self.odd["shortcut"] = wrong["rows"]
                self.assert_fails("FAIL odd/read", 3)
        self.odd.update(right, shortcut=[])
        self.assert_fails("FAIL odd/read [trusted without counts,skip]", 1)

    def test_a_difference_has_to_be_the_reviewed_one(self):
        reviewed = self.manifest["differences"][0]
        right = dict(reviewed)
        reviewed["result_sha256"] = "0" * 64
        self.assert_fails("FAIL odd/read [default]: unexpected digest of the reviewed result", 3)
        # The table and the CLI agree on other rows than those that were reviewed.
        self.odd_table([(70, "pear"), (80, None), (80, None)])
        reviewed.update(right)
        self.assert_fails("digest of the reviewed result", 3)

    def test_the_digest_is_the_documented_one(self):
        columns = [("n", "INTEGER"), ("s", "VARCHAR"), ("on", "BOOLEAN"), ("day", "DATE")]
        rows = [[9, "Zürich", True, "2000-12-31"], [10, 'a"\n', None, None], [9, "Zürich", True, "2000-12-31"]]
        text = """[["n", "INTEGER"], ["s", "VARCHAR"], ["on", "BOOLEAN"], ["day", "DATE"]]
[10, "a\\"\\n", null, null]
[9, "Zürich", true, "2000-12-31"]
[9, "Zürich", true, "2000-12-31"]
"""
        want = hashlib.sha256(text.encode()).hexdigest()
        self.assertEqual(run_dat.canonical_digest(columns, rows), want)
        self.assertEqual(run_dat.canonical_digest(columns, rows[::-1]), want)
        for others in [rows[:2], [rows[0], rows[1], rows[1]], [[9, "Zürich", 1, "2000-12-31"], *rows[1:]]]:
            self.assertNotEqual(run_dat.canonical_digest(columns, others), want)
        self.assertNotEqual(run_dat.canonical_digest([("n", "BIGINT"), *columns[1:]], rows), want)

    def test_missing_cases_fail(self):
        self.manifest["cases"].append({"spec": "good/gone", "area": "log replay"})
        with self.assertRaisesRegex(run_dat.Mismatch, "designated specs good/gone"):
            self.run_it()
        self.manifest["cases"].append({"spec": "gone/read", "area": "log replay"})
        with self.assertRaisesRegex(run_dat.Mismatch, "designated workloads gone"):
            self.run_it()

    def test_every_spec_of_the_archive_is_accounted_for(self):
        # One that the manifest doesn't know, in a designated workload and in another one.
        for name in ["good/new", "other/new"]:
            (self.corpus / name.split("/")[0] / "specs").mkdir(parents=True, exist_ok=True)
            self.spec(self.corpus, name, {"type": "read"})
            self.pack()
            with self.subTest(extra=name), self.assertRaisesRegex(run_dat.Mismatch, "specs that aren't designated"):
                self.run_it()
        self.manifest["undesignated"] = {"count": 2, "names_sha256": run_dat.names_digest(["other/new", "good/new"])}
        code, out = self.run_it()
        self.assertEqual(code, 0, out)
        # As many, but others.
        (self.corpus / "other" / "specs" / "new.json").rename(self.corpus / "other" / "specs" / "newer.json")
        self.pack()
        with self.assertRaisesRegex(run_dat.Mismatch, "specs that aren't designated"):
            self.run_it()

    def test_a_case_that_is_dropped_from_the_manifest_fails(self):
        for part, at in [("cases", 0), ("cases", 2), ("differences", 0)]:
            dropped = self.manifest[part].pop(at)
            with self.subTest(dropped=dropped["spec"]), self.assertRaisesRegex(run_dat.Mismatch, "1 specs that aren't designated"):
                self.run_it()
            self.manifest[part].insert(at, dropped)
        self.assertEqual(self.run_it()[0], 0)

    def test_what_the_runner_doesnt_know_in_the_manifest_fails(self):
        good, odd = self.manifest["cases"][0], self.manifest["differences"][0]
        for entry, change in [(good, {"refuse": "x"}), (good, {"absent": "log"}), (good, {"dat_error": True}), (good, {"area": "other"}), (good, {"trusted_count": 999}),
                              (self.bad, {"absent": "x.parquet"}), (self.bad, {"trusted_count": "log"}), (odd, {"rows": []}), (self.manifest, {"more": []}), (self.manifest["undesignated"], {"names": []})]:
            with self.subTest(change=change):
                before = dict(entry)
                entry.update(change)
                with self.assertRaisesRegex(run_dat.Mismatch, "in the manifest has"):
                    self.run_it()
                entry.clear()
                entry.update(before)
        del self.bad["dat_error"]
        with self.assertRaisesRegex(run_dat.Mismatch, "in the manifest has"):
            self.run_it()

    def test_a_key_that_is_there_twice_in_the_manifest_fails(self):
        self.assertEqual(self.run_it()[0], 0)
        raw = (self.top / "dat.json").read_text()
        # At the top, in the release, in undesignated, in a case and in a difference.
        for key in ['"differences": ', '"sha256": ', '"count": ', '"refused": ', '"differs": ']:
            with self.subTest(key=key):
                self.assertEqual(raw.count(key), 1)
                twice = self.top / "twice.json"
                twice.write_text(raw.replace(key, f'{key}"first", {key}'))
                json.loads(twice.read_text())
                with self.assertRaisesRegex(run_dat.Mismatch, "a key twice"):
                    self.run_it("--manifest", str(twice))

    def test_only_details_tell_values_and_filters(self):
        self.spec(self.corpus, "good/read", {"type": "read", "predicate": "s = 'secret filter'", "expected": {"rowCount": 3}})
        self.pack()
        wrong = [{**ROWS[0], "day": "secret value"}, *ROWS[1:]]
        for told in [{"rows": wrong, "shortcut": wrong}, {"columns": [("secret value", "DATE")]}, {"stderr": "iceblood: secret value"}, {"count": "secret value"},
                     {"raw": "secret value", "for": "SELECT *"}, {"raw": '[{"secret value":1}]', "for": "SELECT *"}, {"raw": '"secret value"', "for": "SELECT *"}]:
            with self.subTest(told=told):
                before = dict(self.told)
                self.told.update(told)
                code, out = self.run_it()
                self.assertEqual(code, 1, out)
                self.assertNotIn("secret", out)
                self.told = before
        self.told.update(rows=wrong, shortcut=wrong)
        out = self.run_it("--details")[1]
        self.assertIn("secret value", out)
        self.assertIn("secret filter", out)

    def test_any_exception_in_a_case_is_a_failure(self):
        for error in [RuntimeError("secret value"), pa.ArrowNotImplementedError("secret value")]:
            with self.subTest(error=error), mock.patch.object(run_dat, "expected_rows", side_effect=error):
                code, out = self.run_it()
                self.assertEqual(code, 1, out)
                self.assertIn(f"FAIL good/read [default]: {type(error).__name__}\n", out)
                self.assertNotIn("secret", out)

    def test_the_manifest_of_this_repository_is_valid(self):
        manifest = json.loads((run_dat.ROOT / "dat.json").read_text(encoding="utf-8"))
        run_dat.check_manifest(manifest)
        self.assertEqual(run_dat.AREAS, {c["area"] for c in manifest["cases"]})

    def test_an_empty_or_repeated_list_fails(self):
        for cases in [[], self.manifest["cases"] * 2]:
            self.manifest["cases"] = cases
            with self.assertRaisesRegex(run_dat.Mismatch, "no cases, or one twice"):
                self.run_it()

    def test_another_archive_fails(self):
        with open(self.archive, "ab") as f:
            f.write(b"x")
        with self.assertRaisesRegex(run_dat.Mismatch, "isn't the pinned"):
            self.run_it()

    def test_unsafe_paths_fail_before_anything_is_unpacked(self):
        # In a designated workload, in another one, and outside of any.
        for name in ["good/delta/../../../x", "good/delta/..", "unlisted/../x", "../x", "/x", "./../x", "good//delta/x", "good/./delta/x", "good\\..\\x"]:
            with self.subTest(name=name):
                self.pack(tarfile.TarInfo(name))
                to = self.top / "to"
                with self.assertRaisesRegex(run_dat.Mismatch, "unsafe path"):
                    run_dat.extract(self.archive, {"good"}, to)
                self.assertFalse(to.exists())

    def test_links_in_a_designated_workload_fail(self):
        link = tarfile.TarInfo("good/delta/link")
        link.type, link.linkname = tarfile.SYMTYPE, "/etc/hosts"
        self.pack(link)
        with self.assertRaisesRegex(run_dat.Mismatch, "isn't a regular file"):
            self.run_it()


if __name__ == "__main__":
    unittest.main()
