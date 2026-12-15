#!/usr/bin/env python3
"""What PyArrow and DuckDB read in the files csv2pq writes. It is Python because PyArrow is; the writer's other tests are not.

    python3 tests/written.py build/csv2pq build/pq2csv

PyArrow writes a table, pq2csv (which tests/judge.py holds to PyArrow) gives it as CSV, csv2pq writes that, and PyArrow must
read the first table back, its types and its nulls too, with every page's checksum verified. DuckDB and pq2csv read it as well.
"""
import datetime as dt
import os
import random
import sys
import tempfile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

import judge
from judge import held, run

TYPES = {"int32": "int32", "int64": "int64", "double": "double", "bool": "boolean", "text": "text", "few": "text", "bytes": "bytes", "date": "date",
         "stamp_us": "datetime", "stamp_us_utc": "timestamp", "dec_4_0": "decimal(4,0)", "dec_9_2": "decimal(9,2)", "dec_18_18": "decimal(18,18)"}


def said(schema):
    """The --types of a table of `judge.made`'s columns."""
    return ",".join("%s=%s%s" % (f.name, TYPES[f.name], "" if f.nullable else "!") for f in schema)


def made(rng, rows, nulls):
    """`judge.made`'s columns of those types, with their types even when they have no value."""
    whole = judge.made(random.Random(1), 100, 0.0).select(list(TYPES)).schema
    return judge.made(rng, rows, nulls).select(list(TYPES)).cast(whole)


def placed(file):
    """Which columns have a dictionary in every row group, and None if a file's footer does not say where its pages are."""
    names = set(file.schema_arrow.names)
    for g in range(file.metadata.num_row_groups):
        at = 4 if g == 0 else at
        for c in range(file.metadata.num_columns):
            chunk = file.metadata.row_group(g).column(c)
            first = chunk.dictionary_page_offset if chunk.has_dictionary_page else chunk.data_page_offset
            if first != at or chunk.has_dictionary_page != (chunk.data_page_offset > at) or chunk.has_dictionary_page != ("RLE_DICTIONARY" in chunk.encodings):
                return None
            at += chunk.total_compressed_size
            if not chunk.has_dictionary_page:
                names.discard(chunk.path_in_schema)
    return names


def differs(to, back, d, table, types, codec, groups=1, dictionaries=None):
    first, csv, path = (os.path.join(d, x) for x in ("first.parquet", "t.csv", "t.parquet"))
    pq.write_table(table, first)
    code, out, err = run(back, [first])
    if code:
        return code, err
    with open(csv, "wb") as f:
        f.write(out)
    code, out, err = run(to, ["--types", types, "--codec", codec, csv] if types else ["--codec", codec, csv])
    if code or err:
        return code, err
    with open(path, "wb") as f:
        f.write(out)
    file = pq.ParquetFile(path, page_checksum_verification=True)
    got = file.read()
    if got.schema != table.schema:
        return "PyArrow's schema", got.schema, table.schema
    if not all(judge.cells(got.column(i)) == judge.cells(table.column(i)) for i in range(table.num_columns)):
        return "PyArrow's cells", [n for n in table.column_names if judge.cells(got[n]) != judge.cells(table[n])]
    if file.metadata.num_row_groups != (groups if table.num_rows else 0):
        return "row groups", file.metadata.num_row_groups
    if file.metadata.num_rows != table.num_rows:
        return "the footer's rows", file.metadata.num_rows
    chunks = [file.metadata.row_group(g).column(c) for g in range(file.metadata.num_row_groups) for c in range(table.num_columns)]
    if codec == "none" and any(c.total_uncompressed_size != c.total_compressed_size for c in chunks):
        return "sizes of what is not compressed"
    if codec != "none" and table.num_rows == 1:
        # a chunk of one page would be what it is with no compression, but that its header says other sizes and another CRC,
        # in eight bytes at most
        code, out, err = run(to, ["--types", types, "--codec", "none", csv] if types else ["--codec", "none", csv])
        with open(path + ".none", "wb") as f:
            f.write(out)
        plain = pq.ParquetFile(path + ".none").metadata.row_group(0)
        if any(abs(c.total_uncompressed_size - plain.column(i).total_compressed_size) > 8 for i, c in enumerate(chunks)):
            return "sizes before compression"
    if any(c.compression != {"none": "UNCOMPRESSED"}.get(codec, codec.upper()) for c in chunks):
        return "the codec in the footer"
    found = placed(file)
    if found is None or dictionaries is not None and table.num_rows and found != set(dictionaries):
        return "dictionaries", found
    duck = duckdb.connect()
    duck.sql("set timezone = 'UTC'")
    rows = duck.sql("select count(*) from '%s'" % path).fetchone()[0]
    for a, b in ((path, first), (first, path)):
        n = duck.sql("select count(*) from (from '%s' except all from '%s')" % (a, b)).fetchone()[0]
        if n or rows != table.num_rows:
            return "DuckDB", rows, n
    return judge.differs(back, path)


def main():
    to, back = (os.path.abspath(x) for x in sys.argv[1:3])
    rng = random.Random(3)
    with tempfile.TemporaryDirectory() as d:
        for codec in ("gzip", "none", "snappy"):
            wrong = None
            for rows, nulls in ((0, 0.5), (1, 0.0), (1, 1.0), (7, 0.5), (8, 0.5), (9, 0.5), (3000, 0.0), (3000, 0.2), (3001, 0.9), (500, 1.0)):
                t = made(rng, rows, nulls)
                wrong = wrong or differs(to, back, d, t, said(t.schema), codec)
            held("%s: every type, with and without nulls" % codec, wrong is None, wrong)
            t = made(rng, 2000, 0.0)
            t = t.cast(pa.schema([pa.field(f.name, f.type, nullable=False) for f in t.schema]))
            wrong = differs(to, back, d, t, said(t.schema), codec)
            held("%s: columns that have no nulls, and no levels" % codec, wrong is None, wrong)
            # pages past a megabyte, of each kind of value, and a cell longer than a page
            n = 1_200_000
            t = pa.table({"n": pa.array(range(n), pa.int64()), "o": pa.array([None if i % 3 == 0 else i % 7 < 3 for i in range(n)]),
                          "x": pa.array([None if 1000 < i < 700_000 else i / 7 for i in range(n)]),
                          "t": pa.array(["x" * 3_000_000 if i == 5 else None if i % 11 == 0 else "row %d" % i for i in range(n)])})
            wrong = differs(to, back, d, t, "n=int64,o=boolean,x=double", codec, groups=2)
            held("%s: %d rows, in pages and two row groups" % (codec, n), wrong is None, wrong)
            # dictionaries: of every type that can have one, in pages and two row groups, and beside them columns that are
            # smaller without one or whose values are more than a dictionary may be
            n = 700_000
            days, places = dt.date(2026, 1, 1), [rng.randrange(n) for _ in range(n)]
            t = pa.table({"one": pa.array(["always"] * n), "n": pa.array([None if i % 5 == 0 else i % 300 - 7 for i in range(n)], pa.int64()),
                          "x": pa.array([[0.0, -0.0, float("nan"), 1.5][i // 1000 % 4] for i in range(n)]),
                          "d": pa.array([days + dt.timedelta(i % 365) for i in range(n)], pa.date32()),
                          "t": pa.array([None if i % 9 == 0 else "item %d" % (p % 40_000) for i, p in enumerate(places)]),
                          "all": pa.array(range(n), pa.int64()), "o": pa.array([i % 2 == 0 for i in range(n)]),
                          "none": pa.array([None] * n, pa.int64()), "many": pa.array(["%010d" % (p % 80_000) for p in places])})
            wrong = differs(to, back, d, t, "n=int64,x=double,d=date,all=int64,o=boolean,none=int64", codec, groups=2, dictionaries=["one", "n", "x", "d", "t"])
            held("%s: dictionaries where they are smaller" % codec, wrong is None, wrong)
            size = os.path.getsize(os.path.join(d, "t.parquet"))
            whole = sum(b.size for c in t.columns for a in c.chunks for b in a.buffers() if b)
            held("%s: and the file is (%d bytes, of %d)" % (codec, size, whole), size < whole * 0.6, (size, whole))
        t = pa.table({"column %d" % i: pa.array([i, None], pa.int64()) for i in range(1000)})
        wrong = differs(to, back, d, t, ",".join("%s=int64" % n for n in t.column_names), "gzip")
        held("a thousand columns", wrong is None, wrong)
        big = pa.table({"t": pa.array(["y" * 60_000_000, "z"])})
        wrong = differs(to, back, d, big, "", "gzip")
        held("a cell of 60 MB", wrong is None, wrong)
    return 1 if judge.bad else 0


sys.exit(main())
