"""Run python3 check_decimals.py /path/to/iceblood against the decimal tables that Spark wrote.

Each answer is compared digit by digit with one that Python's exact decimals give for the rows of decimals.json. The keys of its
objects have to be the columns asked for, and a decimal has to be a JSON number, not text with the same digits.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal, getcontext
import json
from pathlib import Path
from shutil import copy, copytree
import subprocess
from tempfile import TemporaryDirectory

from decimals import ENCODINGS, ROOT, TABLES, encoded, values

getcontext().prec = 100
MODES = {"default": [], "without counts,skip": ["--without", "counts,skip"]}
DESCRIBED = ["column_name", "column_type", "null", "key", "default", "extra"]
PRICES = ["id", "quantity", "extendedprice", "discount", "tax", "small"]


def source(table, version=None):
    path = table.as_posix().replace("'", "''")
    return f"read_delta('{path}'{'' if version is None else f', version => {version}'})"


def run(binary, sql, mode):
    command = [binary, "--no-init", "--workers", "2", "--mode", "json", *MODES[mode], sql]
    return subprocess.run(command, text=True, capture_output=True, timeout=60)


def token(value):
    """The JSON of a value. A decimal is a number with all of its digits."""
    return format(value, "f") if isinstance(value, Decimal) else json.dumps(value)


def tokens(answer):
    """The rows of a JSON answer as pairs of a name and the value's JSON, in the order they are in."""
    # Numbers keep their digits, since 1.5, 1.50 and the nearest double would be equal or close.
    rows = json.loads(answer, parse_float=Number, parse_int=Number, parse_constant=Number, object_pairs_hook=tuple)
    if not isinstance(rows, list) or not all(isinstance(row, tuple) for row in rows):
        raise AssertionError(f"not an array of objects: {answer[:500]}")
    return [[(name, value.digits if isinstance(value, Number) else json.dumps(value)) for name, value in row] for row in rows]


@dataclass
class Number:
    digits: str


def wanted(names, rows):
    assert all(len(row) == len(names) for row in rows)
    return [[(name, token(value)) for name, value in zip(names, row)] for row in rows]


def self_check():
    """What isn't the answer has to be told from it."""
    want = wanted(["id", "d"], [[1, Decimal("1.50")], [2, None]])
    right = '[{"id":1,"d":1.50},{"id":2,"d":null}]'
    assert tokens(right) == want
    for old, new in [("1.50", '"1.50"'), ("1.50", "1.5"), ("1.50", "1.500"), ("1.50", "15e-1"), ("1.50", "1.51"), ("1.50", "null"), ('"d":1.50', '"e":1.50'), ('"id":1,"d":1.50', '"d":1.50,"id":1'),
                     ('"id":1,', ""), ('"id":1', '"id":true'), ('"id":1', '"id":"1"'), ('"id":1', '"id":1.0'), (":null", ':"null"'), (":null", ":0"), (",{", ',{"id":2,"d":null},{')]:
        assert old in right and tokens(right.replace(old, new, 1)) != want, (old, new)


def answered(binary, sql, mode, names, rows):
    done = run(binary, sql, mode)
    if done.returncode != 0:
        raise AssertionError(f"{sql}\n[{mode}] exit {done.returncode}: {done.stderr.strip()}")
    got, want = tokens(done.stdout), wanted(names, rows)
    if got != want:
        raise AssertionError(f"{sql}\n[{mode}] expected {want}\nreceived {got}")


def refused(binary, sql, mode, why):
    done = run(binary, sql, mode)
    if done.returncode != 1 or done.stdout.strip() or why not in done.stderr:
        raise AssertionError(f"{sql}\n[{mode}] isn't refused with {why!r}: exit {done.returncode}\n{done.stdout}{done.stderr}")


def total(items):
    """SQL's sum: nulls don't count, and nothing but nulls has none."""
    items = [i for i in items if i is not None]
    return sum(items[1:], items[0]) if items else None


def snapshots():
    """Every version of each table with its columns, types and rows."""
    for name, versions in TABLES.items():
        for number, version in enumerate(versions):
            table = source(ROOT / name, number)
            columns = list(version["schema"])
            types = [{"long": "BIGINT", "string": "VARCHAR"}.get(t, t.upper()) for t in version["schema"].values()]
            yield f"SELECT * FROM {table} ORDER BY id", columns, values(version)
            yield f"DESCRIBE SELECT * FROM {table}", DESCRIBED, [[c, t, "YES", None, None, None] for c, t in zip(columns, types)]
            for i, (column, kind) in enumerate(version["schema"].items()):
                if not kind.startswith("decimal"):
                    continue
                held = [row[i] for row in values(version) if row[i] is not None]
                yield (f"SELECT count(*) AS n, count({column}) AS held, sum({column}) AS total, min({column}) AS least, max({column}) AS most FROM {table}",
                       ["n", "held", "total", "least", "most"], [[len(version["rows"]), len(held), total(held), min(held), max(held)]])
                for value in {min(held), max(held), held[0]}:
                    for sign, holds in [("=", value.__eq__), ("<", value.__gt__), (">=", value.__le__), ("<>", value.__ne__)]:
                        rows = [[row[0]] for row in values(version) if row[i] is not None and holds(row[i])]
                        yield f"SELECT id FROM {table} WHERE {column} {sign} {token(value)} ORDER BY id", ["id"], rows
                yield f"SELECT id FROM {table} WHERE {column} IS NULL ORDER BY id", ["id"], [[row[0]] for row in values(version) if row[i] is None]


def arithmetic():
    """The expressions of TPC-H Q1 and Q6, whose products need more than 64 bits here."""
    version = TABLES["decimals"][1]
    table = source(ROOT / "decimals", 1)
    rows = [dict(zip(version["schema"], row)) for row in values(version)]

    def of(row, formula):
        used = [row[c] for c in PRICES[1:5]]
        return None if None in used else formula(*used)

    def disc_price(_, price, discount, tax):
        return price * (1 - discount)

    def charge(_, price, discount, tax):
        return price * (1 - discount) * (1 + tax)

    yield (f"SELECT id, extendedprice * (1 - discount) AS price, extendedprice * (1 - discount) * (1 + tax) AS charge FROM {table} WHERE quantity IS NOT NULL ORDER BY id",
           ["id", "price", "charge"], [[r["id"], of(r, disc_price), of(r, charge)] for r in rows if r["quantity"] is not None])
    groups = []
    for flag in sorted({r["flag"] for r in rows}):
        some = [r for r in rows if r["flag"] == flag]
        # The price and discount of row 9 are there or not on their own.
        price = total(r["extendedprice"] * (1 - r["discount"]) for r in some if r["extendedprice"] is not None and r["discount"] is not None)
        taxed = total(of(r, charge) for r in some)
        groups.append([flag, total(r["quantity"] for r in some), total(r["extendedprice"] for r in some), price, taxed, len(some)])
    yield (f"SELECT flag, sum(quantity) AS qty, sum(extendedprice) AS base, sum(extendedprice * (1 - discount)) AS price, sum(extendedprice * (1 - discount) * (1 + tax)) AS charge, count(*) AS n FROM {table} GROUP BY flag ORDER BY flag",
           ["flag", "qty", "base", "price", "charge", "n"], groups)
    low, high = Decimal("0.06") - Decimal("0.02"), Decimal("0.06") + Decimal("0.03")
    some = [r for r in rows if r["discount"] is not None and low <= r["discount"] <= high and r["quantity"] is not None and r["quantity"] < 24]
    yield (f"SELECT sum(extendedprice * discount) AS revenue FROM {table} WHERE discount BETWEEN 0.06 - 0.02 AND 0.06 + 0.03 AND quantity < 24",
           ["revenue"], [[total(r["extendedprice"] * r["discount"] for r in some)]])
    # 0.1 + 0.2 isn't 0.3 in doubles.
    yield f"SELECT id FROM {table} WHERE quantity + extendedprice = small ORDER BY id", ["id"], [[r["id"]] for r in rows if None not in (r["quantity"], r["small"]) and r["quantity"] + r["extendedprice"] == r["small"]]
    yield f"SELECT a.id, a.extendedprice - b.extendedprice AS less FROM {table} a JOIN {source(ROOT / 'decimals', 0)} b ON a.extendedprice = b.extendedprice ORDER BY a.id", ["id", "less"], [[r["id"], Decimal("0.00")] for r in rows[:6] if r["extendedprice"] is not None]


def encoding(temp, name):
    """A table whose one file is that of an encoding."""
    table = temp / f"encoding-{name}"
    (table / "_delta_log").mkdir(parents=True)
    file = copy(ROOT / "decimal_encodings" / f"{name}.parquet", table)
    schema = {"type": "struct", "fields": [{"name": "price", "type": "decimal(9,2)", "nullable": True, "metadata": {}}]}
    actions = [{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
               {"metaData": {"id": name, "format": {"provider": "parquet"}, "schemaString": json.dumps(schema), "partitionColumns": [], "configuration": {}}},
               {"add": {"path": f"{name}.parquet", "partitionValues": {}, "size": Path(file).stat().st_size, "modificationTime": 1, "dataChange": True}}]
    (table / "_delta_log" / f"{0:020d}.json").write_text("".join(json.dumps(a) + "\n" for a in actions), encoding="utf-8")
    return source(table)


def encodings(temp):
    """The same decimal(9,2) in each of Parquet's types, some of which are refused."""
    good, bad = [], []
    for name, (_, taken) in ENCODINGS.items():
        table = encoding(temp, name)
        rows = [None if v is None else Decimal(v) for v in encoded(name)]
        held = [v for v in rows if v is not None]
        if taken:
            good.append((f"SELECT price FROM {table} ORDER BY price NULLS FIRST", ["price"], [[None]] + [[v] for v in sorted(held)]))
            good.append((f"SELECT count(*) AS n, count(price) AS held, sum(price) AS total, min(price) AS least, max(price) AS most FROM {table}", ["n", "held", "total", "least", "most"], [[len(rows), len(held), total(held), min(held), max(held)]]))
            good.append((f"SELECT price * price AS square FROM {table} WHERE price = -5.25", ["square"], [[Decimal("27.5625")]]))
            good.append((f"SELECT count(*) AS n FROM {table} WHERE price < 0", ["n"], [[2]]))
            good.append((f"SELECT count(*) AS n FROM {table} WHERE price IS NULL", ["n"], [[1]]))
        else:
            bad += [(f"SELECT {what} FROM {table}", "column price: is of another type than DECIMAL(9,2)") for what in ["price", "sum(price)", "min(price)", "count(price)"]]
    return good, bad


def altered(table, number, old, new):
    commit = table / "_delta_log" / f"{number:020d}.json"
    was = commit.read_text(encoding="utf-8")
    assert old in was
    commit.write_text(was.replace(old, new), encoding="utf-8")


def refusals(temp):
    """Spark's table with another type in its log than its files have, or with none that there is."""
    for n, (typ, why) in enumerate([
            ("decimal(39,2)", "Delta type decimal(39,2) on quantity"), ("decimal(1,2)", "Delta type decimal(1,2) on quantity"),
            ("decimal(15,-2)", "Delta type decimal(15,-2) on quantity"), ("decimal(15)", "Delta type decimal(15) on quantity"), ("decimal", "Delta type decimal on quantity"),
            ("decimal(14,2)", "column quantity: is of another type than DECIMAL(14,2)"), ("decimal(16,2)", "column quantity: is of another type than DECIMAL(16,2)"),
            ("decimal(15,3)", "column quantity: is of another type than DECIMAL(15,3)"), ("decimal(38,2)", "column quantity: is of another type than DECIMAL(38,2)")]):
        table = copytree(ROOT / "decimals", temp / f"type-{n}")
        old, new = (f'\\"name\\":\\"quantity\\",\\"type\\":\\"{t}\\"' for t in ["decimal(15,2)", typ])
        altered(table, 0, old, new)
        for what in ["quantity", "sum(quantity)", "min(quantity)", "count(quantity)"]:
            yield f"SELECT {what} FROM {source(table, 0)}", why
    table = copytree(ROOT / "decimals", temp / "partitioned")
    altered(table, 0, '"partitionColumns":[]', '"partitionColumns":["tax"]')
    yield f"SELECT count(*) FROM {source(table, 0)}", "the Delta partition column tax of a decimal type"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="Iceblood CLI built with the Delta reader")
    binary = str(parser.parse_args().binary.resolve(strict=True))
    self_check()
    with TemporaryDirectory() as temp, ThreadPoolExecutor(4) as pool:
        good, bad = encodings(Path(temp))
        jobs = [pool.submit(answered, binary, sql, mode, names, rows) for sql, names, rows in [*snapshots(), *arithmetic(), *good] for mode in MODES]
        answers = len(jobs)
        jobs += [pool.submit(refused, binary, sql, mode, why) for sql, why in [*refusals(Path(temp)), *bad] for mode in MODES]
        for job in jobs:
            job.result()
    print(f"PASS — {answers} answers from Spark's decimal tables and {len(jobs) - answers} refusals in {len(MODES)} modes")


if __name__ == "__main__":
    main()
