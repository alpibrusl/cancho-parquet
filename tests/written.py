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


# The bytes of CSV a row group is made of (tools/csv2pq.cho's range_bytes).
RANGE = 16 << 20


def groups_of(csv):
    """The rows of each row group csv2pq makes of a CSV: the rows that end in each RANGE bytes after the first line, a row
    that ends past them taking the next ones' place."""
    ends, quoted = [], False
    for i, c in enumerate(csv):
        if c == 34:
            quoted = not quoted
        elif c == 10 and not quoted:
            ends.append(i)
    if not csv.endswith(b"\n"):
        ends.append(len(csv))
    first, groups, k, at = ends[0] + 1, [], 0, 1
    while at < len(ends):
        stop = first + (k + 1) * RANGE - 1
        rows = 0
        while at < len(ends):
            at, rows = at + 1, rows + 1
            if ends[at - 1] >= stop:
                break
        groups, k = groups + [rows] * (rows > 0), k + 1
    return groups


# The most memory, in MB, of `bounded`'s writing by one thread and by four. On Linux they were 58 and 186 before a range's
# room was made ahead, and are 52 and 151; macOS's vary by more than that from run to run, so there they only bound it.
CEILING = (62, 170) if sys.platform.startswith("linux") else (100, 400)


# The thread counts that must write what one thread does.
THREADS = (2, 5)


def threads_agree(to, args):
    """The status, bytes and line on standard error with one thread, if 2, 3 and 7 give the same, else what differs."""
    got = [run(to, ["--threads", str(n)] + args) for n in (1, 2, 3, 7)]
    return got[0] if all(g == got[0] for g in got) else ("other with threads", [(g[0], len(g[1]), g[2][:100]) for g in got])


def bounded(to, d):
    """The memory of 100 MB of CSV written by one thread and by four: what a range's rows hold is about what they need, and a
    thread's slot about what its row groups do. Before the other tests, as a child's peak starts at what its parent holds."""
    csv = os.path.join(d, "wide.csv")
    with open(csv, "w") as f:
        f.write("id,status,bytes,path,ratio,agent\n")
        for k in range(0, 1_250_000, 10_000):
            f.write("".join("%d,%d,%d,/p/%d,%r,user agent number %d\n" % (i, i * 919 % 1000, i * 4729, i, i / 7, i) for i in range(k, k + 10_000)))
    types = ["--types", "id=int64,status=int32,bytes=int64,path=text,ratio=double,agent=text"]
    for n, most in ((1, CEILING[0]), (4, CEILING[1])):
        code, used = weighed([to] + types + ["--codec", "snappy", "--threads", str(n), csv])
        held("%d MB of CSV by %d thread%s, in under %d MB (%d)" % (os.path.getsize(csv) >> 20, n, "s" * (n > 1), most, used), code == 0 and used < most, (code, used))


# A small Python that runs a program, its output to nowhere, and says its status and the most memory it had. On Linux a child
# of this one would start at the most this one has had.
WEIGH = """import os, sys
pid = os.fork()
if pid == 0:
    out = os.open(os.devnull, os.O_WRONLY)
    os.dup2(out, 1)
    os.dup2(out, 2)
    os.execv(sys.argv[1], sys.argv[1:])
_, status, used = os.wait4(pid, 0)
print(os.waitstatus_to_exitcode(status), used.ru_maxrss // (1 << 20 if sys.platform == "darwin" else 1 << 10))
"""


def weighed(args):
    """A program's status and the most memory it had, in MB."""
    code, out, said = run(sys.executable, ["-c", WEIGH] + args)
    return tuple(int(x) for x in out.split()) if code == 0 else (None, said)


def threaded(to, back, d):
    """CSVs of many ranges, which threads read: rows that cross their edges, a row more than a thread holds, a range of
    several row groups, and a fault late in the file, which is said as one thread says it."""
    rng = random.Random(4)
    csv, path = os.path.join(d, "big.csv"), os.path.join(d, "big.parquet")

    def wrote(rows, args, label):
        got = threads_agree(to, args + [csv])
        if len(got) != 3 or got[0] != 0:
            return held(label, False, got)
        with open(path, "wb") as f:
            f.write(got[1])
        t = pq.read_table(path)
        held(label, t.num_rows == len(rows) and [tuple(r.values()) for r in t.to_pylist()] == rows, (t.num_rows, len(rows)))

    # lines inside quotes, and cells of up to 6 MB, over many ranges' edges
    rows = []
    for i in range(30_000):
        k = rng.random()
        rows.append((i, "x" * rng.randrange(1000) if k < 0.7 else "line\n" * rng.randrange(1, 40_000) if k < 0.99 else "z\n" * rng.randrange(1, 3_000_000)))
    with open(csv, "w") as f:
        f.write("a,b\n" + "".join('%d,"%s"\n' % r for r in rows))
    wrote(rows, ["--types", "a=int64"], "lines inside quotes across the edges of ranges, by threads")
    # 40 MB that do not compress, not compressed: more than a thread's slot
    rows = [(1, "x"), (2, "".join(rng.choice("abcdefghijklmnopqrstuvwxyz\n,") for _ in range(40_000_000)))] + [(3, "y")] * 1_000_000
    with open(csv, "w") as f:
        f.write("a,b\n" + "".join('%d,"%s"\n' % r for r in rows))
    wrote(rows, ["--codec", "none", "--types", "a=int64"], "a row more than a thread holds")
    # ranges that compress well and then not at all: a thread's groups are more than the slot the ones before asked for, and
    # are made again in a larger one
    rows = [(i, "a" * 90) for i in range(520_000)] + [(i, rng.randbytes(45).hex()) for i in range(520_000, 1_040_000)]
    with open(csv, "w") as f:
        f.write("a,b\n" + "".join("%d,%s\n" % r for r in rows))
    wrote(rows, ["--codec", "snappy", "--types", "a=int64"], "ranges that compress less than the ones before")
    # 1,000 columns of nulls: 16 MB of them are two row groups and more
    names = ["c%d" % i for i in range(1000)]
    with open(csv, "w") as f:
        f.write(",".join(names) + "\n" + ("," * 999 + "\n") * 40_000)
    wrote([(None,) * 1000] * 40_000, ["--types", ",".join(n + "=int64" for n in names)], "ranges of several row groups each")
    with open(path, "wb") as f:
        f.write(threads_agree(to, ["--types", ",".join(n + "=int64" for n in names), csv])[1])
    held("and they are", pq.ParquetFile(path).metadata.num_row_groups > 3, pq.ParquetFile(path).metadata.num_row_groups)
    # a line that ends a byte before a range does, as it does, and a byte after: the row is that range's or the next's
    wrong = None
    for off in (-1, 0, 1):
        # "a,b\n", then "1," and the x's: the line's end is at byte RANGE + 3 + off, and the range's last is RANGE + 3
        rows = [(1, "x" * (RANGE - 3 + off))] + [(i, "y") for i in range(2, 500)]
        with open(csv, "w") as f:
            f.write("a,b\n" + "".join("%d,%s\n" % r for r in rows))
        got = threads_agree(to, ["--types", "a=int64", csv])
        if len(got) != 3 or got[0] != 0:
            wrong = wrong or (off, got)
            continue
        with open(path, "wb") as f:
            f.write(got[1])
        m = pq.ParquetFile(path).metadata
        sizes = [m.row_group(g).num_rows for g in range(m.num_row_groups)]
        if sizes != [1 + (off < 0), 498 - (off < 0)] or sizes != groups_of(open(csv, "rb").read()):
            wrong = wrong or (off, sizes)
    held("a line that ends at a range's last byte, and one before and after it", wrong is None, wrong)
    # a fault late in the file: the line one thread says
    good = "".join("%d,c%d,%d,%d.5,%d,2026-01-%02d,item %d\n" % (i, i % 997, 200 + i % 3, i, i * 7, 1 + i % 28, i % 40_000) for i in range(1_100_000))
    types = ["--types", "id=int64,status=int32,x=double,bytes=int64,day=date"]
    wrong = None
    for tag, text, bad in (("parquet.bad-cell", ", column id: a cell is not a value of its column's type", "x,c1,200,1.0,5,2026-01-01,n\n"),
                           ("csv", ": a row of fewer cells than there are columns", "1,c1,200\n"),
                           ("csv", ": a row of more cells than there are columns", "1,c1,200,1.0,5,2026-01-01,a,b\n"),
                           ("csv", ": a quote inside a cell that does not begin and end with one", '1,c"1,200,1.0,5,2026-01-01,n\n'),
                           ("csv", ": a \\r with no \\n after it and no quotes around it", "1,c1\r,200,1.0,5,2026-01-01,n\n")):
        for at in (0.1, 0.55, 0.97):
            cut = good.index("\n", int(len(good) * at)) + 1
            with open(csv, "w") as f:
                f.write("id,customer,status,x,bytes,day,note\n" + good[:cut] + bad + good[cut:])
            got = threads_agree(to, types + [csv])
            want = (3, "%s: %s, line %d%s\n" % (tag, csv, good[:cut].count("\n") + 2, text))
            if len(got) != 3 or (got[0], got[2]) != want:
                wrong = wrong or (tag, at, got[0], got[2][:200], want)
    held("a fault late in the file, by threads: its line and status", wrong is None, wrong)
    # bytes changed at random in 40 MB: every thread count answers as one does
    with open(csv, "w") as f:
        f.write("id,customer,status,x,bytes,day,note\n" + good[:40_000_000])
    clean = open(csv, "rb").read()
    wrong = None
    for i in range(int(os.environ.get("TRIES", "300")) // 30):
        b = bytearray(clean)
        for _ in range(rng.choice([1, 3, 8])):
            b[rng.randrange(len(b))] = rng.choice(b'",\r\nx0')
        with open(csv, "wb") as f:
            f.write(b)
        got = threads_agree(to, types + [csv])
        if len(got) != 3:
            wrong = wrong or got
    held("damaged CSVs: threads say what one says", wrong is None, wrong)


def differs(to, back, d, table, types, codec, dictionaries=None):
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
    for n in THREADS:
        if run(to, ["--threads", str(n), "--types", types, "--codec", codec, csv] if types else ["--threads", str(n), "--codec", codec, csv]) != (code, out, err):
            return "other bytes with --threads %d" % n
    with open(path, "wb") as f:
        f.write(out)
    file = pq.ParquetFile(path, page_checksum_verification=True)
    got = file.read()
    if got.schema != table.schema:
        return "PyArrow's schema", got.schema, table.schema
    if not all(judge.cells(got.column(i)) == judge.cells(table.column(i)) for i in range(table.num_columns)):
        return "PyArrow's cells", [n for n in table.column_names if judge.cells(got[n]) != judge.cells(table[n])]
    with open(csv, "rb") as f:
        groups = groups_of(f.read()) if table.num_rows else []
    got = [file.metadata.row_group(g).num_rows for g in range(file.metadata.num_row_groups)]
    if got != groups:
        return "row groups", got[:9], groups[:9]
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
        bounded(to, d)
        for codec in ("gzip", "none", "snappy", "zstd"):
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
            wrong = differs(to, back, d, t, "n=int64,o=boolean,x=double", codec)
            wrong = wrong or (pq.ParquetFile(os.path.join(d, "t.parquet")).metadata.num_row_groups < 2 and "one row group")
            # booleans past a page, which is a million of them, in one row group
            wrong = wrong or differs(to, back, d, pa.table({"o": pa.array([None if i % 13 == 0 else i % 3 == 0 for i in range(1_500_000)])}), "o=boolean", codec)
            held("%s: %d rows, in pages and a row group for every 16 MB of CSV" % (codec, n), wrong is None, wrong)
            # dictionaries: of every type that can have one, in pages and two row groups, and beside them columns that are
            # smaller without one or whose values are more than a dictionary may be
            n = 700_000
            days, places = dt.date(2026, 1, 1), [rng.randrange(n) for _ in range(n)]
            t = pa.table({"one": pa.array(["always"] * n), "n": pa.array([None if i % 5 == 0 else i % 300 - 7 for i in range(n)], pa.int64()),
                          "x": pa.array([[0.0, -0.0, float("nan"), 1.5][i // 1000 % 4] for i in range(n)]),
                          "d": pa.array([days + dt.timedelta(i % 365) for i in range(n)], pa.date32()),
                          "t": pa.array([None if i % 9 == 0 else "item %d" % (p % 40_000) for i, p in enumerate(places)]),
                          "all": pa.array(range(n), pa.int64()), "o": pa.array([i % 2 == 0 for i in range(n)]),
                          "none": pa.array([None] * n, pa.int64()), "many": pa.array(["%010d" % p for p in places])})
            wrong = differs(to, back, d, t, "n=int64,x=double,d=date,all=int64,o=boolean,none=int64", codec, dictionaries=["one", "n", "x", "d", "t"])
            held("%s: dictionaries where they are smaller" % codec, wrong is None, wrong)
            size = os.path.getsize(os.path.join(d, "t.parquet"))
            whole = sum(b.size for c in t.columns for a in c.chunks for b in a.buffers() if b)
            held("%s: and the file is (%d bytes, of %d)" % (codec, size, whole), size < whole * 0.6, (size, whole))
        t = pa.table({"column %d" % i: pa.array([i, None], pa.int64()) for i in range(1000)})
        wrong = differs(to, back, d, t, ",".join("%s=int64" % n for n in t.column_names), "gzip")
        held("a thousand columns", wrong is None, wrong)
        threaded(to, back, d)
        big = pa.table({"t": pa.array(["y" * 60_000_000, "z"])})
        wrong = differs(to, back, d, big, "", "gzip")
        held("a cell of 60 MB", wrong is None, wrong)
    return 1 if judge.bad else 0


sys.exit(main())
