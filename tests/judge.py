#!/usr/bin/env python3
"""The judge of the reader: it shares no code with it.

    python3 tests/judge.py build/pq2csv [<a parquet file> ...]

It has two other programs, PyArrow and DuckDB, write files of every type, encoding and codec the reader says it reads, and
holds every cell `pq2csv` prints to the value PyArrow reads from the same file. Then files it must refuse, each with the tag
the reader gives for it. Files named after the program are held to PyArrow in the same way. Prints one line a check, `ok` or
`FAILS`, exits 1 if any failed.
"""
import csv
import datetime as dt
import decimal
import gzip
import hashlib
import io
import os
import random
import struct
import subprocess
import sys
import tempfile
import uuid

import pyarrow as pa
import pyarrow.parquet as pq

try:
    import duckdb
except ImportError:
    duckdb = None  # its command line, then

bad = 0


def held(what, yes, shown=""):
    global bad
    print(("ok    " if yes else "FAILS ") + what + ("" if yes else ": " + str(shown)[:700]), flush=True)
    bad += not yes


def run(prog, args):
    p = subprocess.run([prog] + args, capture_output=True, timeout=300)
    return p.returncode, p.stdout, p.stderr.decode("utf-8", "replace")


def clock(h, m, s, nanos):
    t = "%02d:%02d:%02d" % (h, m, s)
    if nanos:
        digits = "%09d" % nanos
        t += "." + (digits[:3] if digits[3:] == "000000" else digits[:6] if digits[6:] == "000" else digits)
    return t


def floating(x, single):
    """The shortest decimal, written out between 1e-4 and 1e16."""
    if x != x:
        return "NaN"
    if x in (float("inf"), float("-inf")):
        return "inf" if x > 0 else "-inf"
    if single:
        # the fewest digits that read back to the same 32 bits, and of those the nearest
        want = struct.pack("<f", x)
        for digits in range(1, 18):
            # a value half way between two of them is written away from zero, as std.fmt32 and Rust do
            t = str(decimal.Context(prec=digits, rounding=decimal.ROUND_HALF_UP).create_decimal(decimal.Decimal(x)))
            try:
                if struct.pack("<f", float(t)) == want:
                    break
            except OverflowError:
                continue
        x = float(t)
    t = repr(float(x))
    if "e" in t:
        m, e = t.split("e")
        t = m + "e" + str(int(e))
    return t


def cell(v, t):
    """What the reader should print for a value of an Arrow column."""
    if v is None:
        return None
    if pa.types.is_boolean(t):
        return b"true" if v else b"false"
    if pa.types.is_integer(t):
        return b"%d" % v
    if pa.types.is_floating(t):
        return floating(v, t == pa.float32()).encode()
    if pa.types.is_decimal(t):
        return format(v, "f").encode()
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return v.encode()
    if pa.types.is_fixed_size_binary(t):
        return str(uuid.UUID(bytes=v)).encode()
    if pa.types.is_binary(t) or pa.types.is_large_binary(t):
        return v
    if pa.types.is_date(t):
        return v.isoformat().encode()
    if pa.types.is_dictionary(t):
        return cell(v, t.value_type)
    raise TypeError(t)


def cells(column):
    """A column's cells as the reader should print them."""
    t = column.type
    if isinstance(t, pa.BaseExtensionType):
        column, t = pa.chunked_array([c.storage for c in column.chunks], t.storage_type), t.storage_type
    if pa.types.is_timestamp(t) or pa.types.is_time(t):
        # by the number, so that nothing is rounded to Python's microseconds
        per = {"s": 1, "ms": 10 ** 3, "us": 10 ** 6, "ns": 10 ** 9}[t.unit]
        wide = pa.int32() if pa.types.is_time32(t) else pa.int64()
        out = []
        for v in column.cast(wide).to_pylist():
            if v is None:
                out.append(None)
                continue
            s, f = divmod(v, per)
            day, s = divmod(s, 86400)
            text = clock(s // 3600, s // 60 % 60, s % 60, f * (10 ** 9 // per))
            if pa.types.is_timestamp(t):
                text = (dt.date(1970, 1, 1) + dt.timedelta(days=day)).isoformat() + "T" + text + ("Z" if t.tz else "")
            out.append(text.encode())
        return out
    if pa.types.is_date64(t):
        column = column.cast(pa.date32())
    return [cell(v, column.type) for v in column.to_pylist()]


def parsed(text):
    """CSV as rows of cells, None for an empty cell with no quotes. Bytes, because a cell may not be UTF-8."""
    rows, row, at, n = [], [], 0, len(text)
    while at < n:
        if text[at] == 34:
            parts = []
            at += 1
            while True:
                q = text.index(b'"', at)
                parts.append(text[at:q])
                at = q + 1
                if at < n and text[at] == 34:
                    parts.append(b'"')
                    at += 1
                else:
                    break
            row.append(b"".join(parts))
        else:
            e = at
            while text[e] not in b",\n":
                e += 1
            row.append(text[at:e] if e > at else None)
            at = e
        if text[at] == 10:
            rows.append(row)
            row = []
        at += 1
    return rows


def leaves(schema):
    """The names of the columns that have one value a row, as the reader names them, and how to take each from a table."""
    out = []

    def walk(prefix, field, path):
        t = field.type
        if pa.types.is_struct(t):
            for i in range(t.num_fields):
                walk(prefix + field.name + ".", t.field(i), path + [i])
        elif not pa.types.is_nested(t):
            out.append((prefix + field.name, path))

    for i, f in enumerate(schema):
        walk("", f, [i])
    return out


def take(table, path):
    column = table.column(path[0])
    for i in path[1:]:
        column = pa.chunked_array([c.flatten()[i] for c in column.chunks], column.type.field(i).type)
    return column


def differs(prog, path, only=None):
    """None if `pq2csv` prints what PyArrow reads, else the first thing that differs."""
    table = pq.read_table(path, partitioning=None, memory_map=False)
    flat = leaves(table.schema)
    if only:
        flat = [x for x in flat if x[0] in only]
    args = [path]
    if only or len(flat) != len(pq.ParquetFile(path).schema):
        args = ["--columns", ",".join(x[0] for x in flat), path]
    code, out, err = run(prog, args)
    if code or err:
        return code, err
    for n in THREADS:
        if run(prog, ["--threads", str(n)] + args) != (code, out, err):
            return "other bytes with --threads %d" % n
    got = parsed(out)
    names = [x[0].encode() for x in flat]
    if got[0] != names:
        return got[0], names
    if any(len(x) != len(names) for x in got):
        return "a row with other than %d cells" % len(names)
    if len(got) - 1 != table.num_rows:
        return "%d rows, not %d" % (len(got) - 1, table.num_rows)
    for i, (name, where) in enumerate(flat):
        want = cells(take(table, where))
        for r, (w, g) in enumerate(zip(want, (x[i] for x in got[1:]))):
            if w != g:
                return name, r, "printed", g, "PyArrow", w
    return None


def made(rng, rows, nulls):
    """A table with a column of every type the reader says it reads, at their edges too."""
    def some(edge, f):
        return [None if rng.random() < nulls else rng.choice(edge) if rng.random() < 0.1 else f() for _ in range(rows)]

    def signed(bits):
        top = 2 ** (bits - 1)
        return some([-top, top - 1, 0, -1], lambda: rng.randrange(-top, top) >> rng.randrange(bits))

    def unsigned(bits):
        return some([0, 2 ** bits - 1, 2 ** (bits - 1)], lambda: rng.randrange(2 ** bits) >> rng.randrange(bits))

    def double():
        return rng.choice([rng.random(), rng.uniform(-1e6, 1e6), rng.randrange(1000) / 10, float(rng.randrange(10 ** 18)),
                           struct.unpack("<d", rng.randbytes(8))[0]])

    def single():
        return struct.unpack("<f", rng.randbytes(4))[0]

    odd = [0.0, -0.0, float("inf"), float("-inf"), float("nan"), 1e16, 1e-4, 9.999e-5, 1e15, 5e-324, 1.7976931348623157e308]
    words = ["", "a", "caf\u00e9, \U0001f600", 'say "hi"', "two\nlines", " ", "\r", "x" * 3000]

    def dec(digits, scale):
        with decimal.localcontext(decimal.Context(prec=90)):
            top = 10 ** digits - 1
            return pa.array(some([decimal.Decimal(x).scaleb(-scale) for x in (0, 1, -1, top, -top)],
                                 lambda: decimal.Decimal(rng.randrange(-top, top + 1) // 10 ** rng.randrange(digits)).scaleb(-scale)),
                            pa.decimal128(digits, scale) if digits <= 38 else pa.decimal256(digits, scale))

    def ints(t, low, high):
        return pa.array(some([0, low, high, -1, 1], lambda: rng.randrange(low, high)), pa.int64()).cast(t)

    days = (dt.date(1, 1, 1).toordinal() - 719163, dt.date(9999, 12, 31).toordinal() - 719163)
    out = {
        "bool": pa.array(some([True], lambda: rng.random() < 0.5)),
        "double": pa.array(some(odd, double)),
        "float": pa.array(some([x for x in odd if x == 0 or x != x or x in (1e16, 1e-4, 1e15)] + [float("inf")], single), pa.float32()),
        "text": pa.array(some(words, lambda: "".join(rng.choice("abc, \u00f1") for _ in range(rng.randrange(40))))),
        "few": pa.array(some(["only"], lambda: rng.choice(["red", "green", "blue"]))),
        "bytes": pa.array(some([b"\xff\x00"], lambda: rng.randbytes(rng.randrange(9))), pa.binary()),
        "date": ints(pa.int32(), *days).cast(pa.date32()),
        "time_ms": pa.array(some([0, 86399999], lambda: rng.randrange(86400000)), pa.int32()).cast(pa.time32("ms")),
        "time_us": pa.array(some([0, 86399999999], lambda: rng.randrange(86400 * 10 ** 6)), pa.int64()).cast(pa.time64("us")),
        "time_ns": pa.array(some([0], lambda: rng.randrange(86400 * 10 ** 9)), pa.int64()).cast(pa.time64("ns")),
    }
    for bits in (8, 16, 32, 64):
        out["int%d" % bits] = pa.array(signed(bits), getattr(pa, "int%d" % bits)())
        out["uint%d" % bits] = pa.array(unsigned(bits), getattr(pa, "uint%d" % bits)())
    for unit, per in (("ms", 10 ** 3), ("us", 10 ** 6), ("ns", 10 ** 9)):
        for tz in (None, "UTC"):
            low, high = (days[0] * 86400 * per, (days[1] + 1) * 86400 * per - 1) if unit != "ns" else (-2 ** 63, 2 ** 63 - 1)
            out["stamp_%s%s" % (unit, "_utc" if tz else "")] = ints(pa.int64(), low, high).cast(pa.timestamp(unit, tz))
    for digits, scale in ((4, 0), (9, 2), (18, 18), (38, 10), (76, 30)):
        out["dec_%d_%d" % (digits, scale)] = dec(digits, scale)
    inner = pa.array([None if rng.random() < nulls else {"a": rng.randrange(9), "b": rng.choice(["x", None])} for _ in range(rows)],
                     pa.struct([("a", pa.int64()), ("b", pa.string())]))
    out["pair"] = inner
    return pa.table(out)


def duck(sql):
    if duckdb:
        duckdb.sql(sql)
        return
    p = subprocess.run(["duckdb", "-c", sql], capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(p.stderr)


# The thread counts that must print what one thread does.
THREADS = (2, 5)


def threaded(prog, d):
    """Ranges inside a row group, which begin in the middle of pages, and ranges whose rows are more than a thread may hold."""
    rng = random.Random(5)
    path = os.path.join(d, "t.parquet")
    for codec, version, dictionary in (("snappy", "1.0", True), ("none", "2.0", False), ("gzip", "2.0", True), ("zstd", "1.0", True)):
        pq.write_table(made(rng, 200_000, 0.3), path, compression=codec, data_page_version=version, use_dictionary=dictionary,
                       data_page_size=rng.choice([3000, 70_000]), row_group_size=150_000)
        held("%s, version %s, %s: 200,000 rows in two row groups, by threads" % (codec, version, "dictionaries" if dictionary else "plain"),
             differs(prog, path) is None, differs(prog, path))
    # 40 MB of rows in the first range, which takes 16 MB: they are read on in the next wave
    pq.write_table(pa.table({"n": pa.array(range(70_000), pa.int64()), "t": pa.array(["%06d" % i + "x" * 600 for i in range(70_000)])}), path,
                   row_group_size=70_000)
    held("ranges whose rows are more than a thread holds", differs(prog, path) is None, differs(prog, path))
    # a row of 20 MB, longer than any thread holds, which is read by the program itself
    pq.write_table(pa.table({"t": pa.array(["a", "b" * 20_000_000, "c"] * 3)}), path, row_group_size=4)
    held("a row longer than a thread holds", differs(prog, path) is None, differs(prog, path))


def ranges(prog, d):
    """What `reader.open_at` gives (tests/range.cho, built beside pq2csv as `range`): a range that begins and ends at every
    place near the edges of pages of 100 rows and of row groups, held to the rows pq2csv prints of the whole file."""
    tool = os.path.join(os.path.dirname(prog), "range")
    path = os.path.join(d, "r.parquet")
    rng = random.Random(6)
    n = 1000
    t = pa.table({"n": pa.array([None if i % 7 == 3 else i for i in range(n)], pa.int64()), "t": pa.array(["w%d" % rng.randrange(30) for _ in range(n)]),
                  "x": pa.array([None if i % 4 == 0 else i / 8 for i in range(n)]), "b": pa.array([i % 3 == 0 for i in range(n)]),
                  "d": pa.array([None if i % 5 == 0 else dt.date(2026, 1, 1) + dt.timedelta(i) for i in range(n)])})

    def lines(text):
        return [b",".join(b"null" if c is None else c for c in row) for row in parsed(text)[1:]]

    for codec, version, dictionary in (("none", "1.0", True), ("snappy", "2.0", True), ("gzip", "1.0", False), ("none", "2.0", False)):
        # a page is a batch of 100 rows, as the page's bytes are fewer than one
        pq.write_table(t, path, compression=codec, data_page_version=version, use_dictionary=dictionary, data_page_size=1, write_batch_size=100,
                       row_group_size=600)
        whole = lines(run(prog, [path])[1])
        wrong = None
        for g, base, size in ((0, 0, 600), (1, 600, 400)):
            for first in (0, 1, 99, 100, 101, 199, 200, 250, 399, 599):
                for count in (1, 99, 100, 101, 10 ** 9):
                    if first >= size:
                        continue
                    code, out, err = run(tool, [path, str(g), str(first), str(count)])
                    want = whole[base + first:base + min(size, first + count)]
                    if out.split(b"\n")[:-2] != want or out.split(b"\n")[-2] != b"status 0":
                        wrong = wrong or (codec, version, g, first, count, out[-80:])
        code, out, err = run(tool, [path, "2", "0", "5"])
        if out != b"status 0\n":
            wrong = wrong or ("a group after the last", out)
        held("%s, version %s, %s: a range from any row near a page's edges, of any length" % (codec, version, "dictionaries" if dictionary else "plain"),
             wrong is None, wrong)
    # the chunk says it has 150 values and its pages have 200: a range that passes over the first page still finds the second
    # is one too many
    pq.write_table(pa.table({"n": pa.array(range(200), pa.int64())}), path, compression="none", use_dictionary=False, data_page_size=1, write_batch_size=100,
                   row_group_size=200)
    b = open(path, "rb").read()
    tail = len(b) - 8 - struct.unpack("<I", b[-8:-4])[0]
    # the column's values, 200, after its codec, none: the file's rows are 200 too, before them
    at = b.index(b"\x15\x00\x16\x90\x03", tail) + 2
    with open(path, "wb") as f:
        f.write(b[:at] + b"\x16\xac\x02" + b[at + 3:])
    code, out, err = run(tool, [path, "0", "120", "30"])
    held("a range after a page that has more values than its chunk is refused", out == b"parquet.damaged-page\n", out[-80:])


def bared(prog, d):
    """What `reader.open_bare` gives (tests/bare.cho, built beside pq2csv as `bare`): every column of the table of every type
    asked for bare, and every column of text or bytes asked for its dictionary indexes, in every encoding. A signed integer, an
    unsigned one of fewer than 64 bits and a decimal stored as an integer are their integers (the unscaled value of a decimal),
    and every other column is the text pq2csv prints. An index is -1 for a null and for a file with no dictionaries; with them,
    in each row group one text has one index and two texts two."""
    tool = os.path.join(os.path.dirname(prog), "bare")
    path = os.path.join(d, "b.parquet")
    rng = random.Random(8)
    t = made(rng, 500, 0.15).drop(["pair"])

    def bare_kind(f):
        ty = f.type
        if pa.types.is_signed_integer(ty) or (pa.types.is_unsigned_integer(ty) and ty.bit_width < 64):
            return True
        return pa.types.is_decimal(ty) and ty.precision <= 18

    def integer(v, ty):
        if pa.types.is_decimal(ty):
            return int(v.scaleb(ty.scale))
        return int(v)

    # the last: a dictionary of 200 bytes at most, after which PyArrow writes the rest of the chunk plain: those cells have no index
    for codec, version, dictionary, most in (("none", "1.0", True, None), ("snappy", "2.0", True, None), ("gzip", "1.0", False, None), ("snappy", "2.0", False, None),
                                             ("none", "1.0", True, 200)):
        pq.write_table(t, path, compression=codec, data_page_version=version, use_dictionary=dictionary, store_decimal_as_integer=True,
                       data_page_size=4096 if most is None else 100, row_group_size=200, **({} if most is None else {"dictionary_pagesize_limit": most, "write_batch_size": 10}))
        plain_after = 0
        whole = parsed(run(prog, [path])[1])[1:]
        code, out, err = run(tool, [path])
        lines = out.split(b"\n")
        groups = [int(l.split(b" ")[1]) for l in lines if l.startswith(b"group ")]
        lines = [l for l in lines if not l.startswith(b"group ")]
        group_of = []
        for l in out.split(b"\n"):
            if l.startswith(b"group "):
                g = int(l.split(b" ")[1])
            elif l and not l.startswith(b"status") and not l.startswith(b"parquet."):
                group_of.append(g)
        indexed = [pa.types.is_string(f.type) or pa.types.is_binary(f.type) for f in t.schema]
        seen = {}
        wrong = None
        if groups != sorted(groups):
            wrong = ("the groups", groups[:20])
        if lines[-2:] != [b"status 0", b""] or len(lines) - 2 != t.num_rows:
            wrong = ("the rows", len(lines), out[-80:])
        for r in range(t.num_rows if wrong is None else 0):
            got = lines[r].split(b",")
            for i, f in enumerate(t.schema):
                if indexed[i]:
                    got[i], _, k = got[i].partition(b"#")
                    k = int(k)
                    valid = t.column(i)[r].is_valid
                    if not valid or not dictionary:
                        if k != -1 and wrong is None:
                            wrong = (f.name, r, "an index where there is no word", k)
                    else:
                        text = got[i]
                        if k == -1 and most is not None:
                            plain_after += 1
                            continue
                        by_k = seen.setdefault((i, group_of[r], "k"), {})
                        by_text = seen.setdefault((i, group_of[r], "text"), {})
                        if (k < 0 or by_k.setdefault(k, text) != text or by_text.setdefault(text, k) != k) and wrong is None:
                            wrong = (f.name, r, "an index that is not its word's", k)
                # (as_py only of a bare column: PyArrow refuses some times in nanoseconds)
                if not t.column(i)[r].is_valid:
                    want = b"null"
                elif bare_kind(f):
                    want = b"=%d" % integer(t.column(i)[r].as_py(), f.type)
                else:
                    want = whole[r][i].hex().encode()
                if got[i] != want and wrong is None:
                    wrong = (f.name, r, got[i][:60], want[:60])
        if most is not None and plain_after == 0 and wrong is None:
            wrong = "no chunk was written plain after its dictionary: the case is not made"
        held("%s, version %s, %s: a bare column is its integers, any other its text, a text its index" % (codec, version, "dictionaries" if dictionary else "plain")
             + ("" if most is None else ", and none after the dictionary is full"), wrong is None, wrong)
        # `open_bare_groups`: the rows of some row groups alone are those of the whole read, from the first of the first group on
        ngroups = pq.ParquetFile(path).num_row_groups
        # (a `group` line begins each batch, and a row group may be read in several)
        tagged = []
        for l in out.split(b"\n"):
            if l.startswith(b"group "):
                g = int(l.split(b" ")[1])
            if l and not l.startswith(b"status") and not l.startswith(b"parquet."):
                tagged.append((g, l))
        apart = None
        for first, to in ((0, 1), (1, 2), (0, ngroups), (1, ngroups - 1), (ngroups - 1, ngroups), (ngroups - 1, ngroups + 5), (2, 2), (ngroups, ngroups + 1)):
            code2, out2, _ = run(tool, [path, str(first), str(to)])
            want = [l for g, l in tagged if first <= g < to]
            if code2 != 0 or out2.split(b"\n") != want + [b"status 0", b""]:
                apart = apart or (first, to, code2, out2[:80])
        held("%s, version %s, %s: the row groups from one to another alone are what the whole read gives of them" % (codec, version, "dictionaries" if dictionary else "plain"),
             apart is None, apart)


def stated(prog, d):
    """What `meta.chunk` says of a column chunk's statistics, and `reader.longest` (tests/stats.cho, built beside pq2csv as
    `stats`): a column of INT32 or INT64 that is not an unsigned one of 64 bits has its least and its most value as
    `reader.open_bare` gives them, counted here from the table itself, and its nulls, whenever its writer wrote statistics, and
    none when it did not; and a column of text or bytes is never longer than `longest` says, which is said for a column whose
    every data page is of its dictionary."""
    tool = os.path.join(os.path.dirname(prog), "stats")
    path = os.path.join(d, "s.parquet")
    rng = random.Random(9)
    t = made(rng, 600, 0.15).drop(["pair"])
    t = t.append_column("none", pa.array([None] * 600, pa.int64()))
    # one value in every row: a dictionary of one value, whose page is that value and its length, and no more
    t = t.append_column("same", pa.array(["y" * 50] * 600))
    epoch = dt.date(1970, 1, 1)

    def integer(v, ty):
        if pa.types.is_decimal(ty):
            return int(v.scaleb(ty.scale))
        if pa.types.is_date(ty):
            return (v - epoch).days
        if pa.types.is_time(ty) or pa.types.is_timestamp(ty):
            return None
        return int(v)

    for codec, version, dictionary, stats, most in (("none", "1.0", True, True, None), ("snappy", "2.0", True, True, None), ("gzip", "1.0", False, True, None),
                                                   ("snappy", "2.0", True, False, None), ("none", "1.0", True, True, 200)):
        pq.write_table(t, path, compression=codec, data_page_version=version, use_dictionary=dictionary, store_decimal_as_integer=True, write_statistics=stats,
                       data_page_size=4096 if most is None else 100, row_group_size=200, **({} if most is None else {"dictionary_pagesize_limit": most, "write_batch_size": 10}))
        md = pq.ParquetFile(path).metadata
        code, out, err = run(tool, [path])
        lines = out.split(b"\n")
        wrong = None if lines[-2:] == [b"status 0", b""] and len(lines) - 2 == md.num_row_groups * md.num_columns else ("the lines", len(lines), out[-80:])
        known = bounded_text = 0
        for line in lines[:-2] if wrong is None else []:
            g, c, k, least, most_v, nulls, longest = [int(x) for x in line.split(b" ")]
            meta = md.row_group(g).column(c)
            f = t.schema.field(meta.path_in_schema)
            cells = t.column(meta.path_in_schema).slice(g * 200, 200)
            present = [v for v in cells.to_pylist() if v is not None] if not (pa.types.is_time(f.type) or pa.types.is_timestamp(f.type)) else None
            if pa.types.is_time(f.type) or pa.types.is_timestamp(f.type):
                ints = [v for v in cells.cast(pa.int64() if f.type.bit_width == 64 else pa.int32()).to_pylist() if v is not None]
            else:
                ints = None
            integral = meta.physical_type in ("INT32", "INT64") and not (pa.types.is_unsigned_integer(f.type) and f.type.bit_width == 64)
            if stats and integral and cells.null_count < len(cells):
                values = ints if ints is not None else [integer(v, f.type) for v in present]
                if (k, least, most_v) != (1, min(values), max(values)) and wrong is None:
                    wrong = (meta.path_in_schema, g, "least and most", (k, least, most_v), (min(values), max(values)))
                known += 1
            elif k != 0 and not (stats and integral) and wrong is None:
                wrong = (meta.path_in_schema, g, "a least and most where none is known", k)
            if stats and nulls != cells.null_count and wrong is None:
                wrong = (meta.path_in_schema, g, "nulls", nulls, cells.null_count)
            if not stats and nulls != -1 and wrong is None:
                wrong = (meta.path_in_schema, g, "nulls not written", nulls)
            if longest < -1 and wrong is None:
                wrong = (meta.path_in_schema, g, "a longest that is no length", longest)
            if meta.physical_type == "BYTE_ARRAY" and longest >= 0:
                bounded_text += 1
                size = max([len(v.encode() if isinstance(v, str) else v) for v in present] or [0])
                if size > longest and wrong is None:
                    wrong = (meta.path_in_schema, g, "a value longer than said", size, longest)
            if meta.physical_type != "BYTE_ARRAY" and longest != -1 and wrong is None:
                wrong = (meta.path_in_schema, g, "a longest of a column not of text", longest)
        if wrong is None and stats and known == 0:
            wrong = "no column's least and most was checked"
        if wrong is None and dictionary and most is None and bounded_text == 0:
            wrong = "no column of text was given its longest"
        held("%s, version %s, %s%s%s: the statistics of a chunk are its cells', and no value is longer than `longest` says" % (
            codec, version, "dictionaries" if dictionary else "plain", "" if stats else ", no statistics written", "" if most is None else ", a dictionary given up"),
            wrong is None, wrong)


def generated(prog, d):
    rng = random.Random(1)
    path = os.path.join(d, "t.parquet")
    for codec in ("none", "snappy", "gzip", "zstd"):
        for version in ("1.0", "2.0"):
            for dictionary in (True, False):
                wrong = None
                for nulls, rows, page, group in ((0.2, 3000, 2000, 1100), (0.0, 2500, 2 ** 20, 10 ** 6), (1.0, 50, 100, 20), (0.5, 0, 100, 20), (0.9, 1024, 64, 1024)):
                    t = made(rng, rows, nulls)
                    pq.write_table(t, path, compression=codec, data_page_version=version, use_dictionary=dictionary, data_page_size=page,
                                   row_group_size=group, write_page_checksum=rows % 2 == 0, store_schema=rows != 2500,
                                   dictionary_pagesize_limit=rng.choice([600, 2 ** 20]), write_batch_size=7 if rows == 3000 else 1024)
                    wrong = wrong or differs(prog, path)
                held("PyArrow, %s, pages of version %s, %s: every type, with and without nulls" % (codec, version, "dictionaries" if dictionary else "plain"),
                     wrong is None, wrong)
    t = made(rng, 800, 0.0)
    strict = pa.schema([pa.field(f.name, f.type, nullable=False) for f in t.schema if f.name != "pair"])
    pq.write_table(t.select(strict.names).cast(strict), path)
    held("columns that cannot be null, which have no levels", differs(prog, path) is None, differs(prog, path))
    for label, extra in (("as integers", dict(store_decimal_as_integer=True)), ("as Spark wrote timestamps (INT96)", dict(use_deprecated_int96_timestamps=True))):
        t = made(rng, 900, 0.1)
        if "INT96" in label:
            names = [n for n in t.column_names if n.startswith("stamp") and "utc" not in n]
            t = pa.table({n: pa.array([None if v is None else v // 3 for v in t[n].cast(pa.int64()).to_pylist()], pa.int64()).cast(t[n].type).cast(pa.timestamp("ns"), safe=False)
                          for n in names if "ns" in n})
        pq.write_table(t, path, store_schema=False, **extra)
        held("decimals and timestamps " + label, differs(prog, path) is None, differs(prog, path))
    pq.write_table(made(rng, 700, 0.3), path)
    held("three columns of a file, not in the file's order", in_order(prog, path, ["text", "int64", "pair.a"]))

    # DuckDB's own writer
    query = """select i as id, i % 7 as small, case when i % 5 = 0 then null else 'name ' || (i % 100) end as name, i / 8 as ratio,
        (i / 8)::float as ratio4, i % 3 = 0 as flag, date '2000-01-01' + (i % 9000)::int as day, timestamp '2001-02-03 04:05:06.789' + to_seconds(i * 977) as at,
        ((i * 12345) % 99999999 / 100)::decimal(10, 2) as price, ((i * 12345) % 99999999)::decimal(30, 5) as wide, md5(i::varchar) as hash, md5(i::varchar)::uuid as tag,
        (i * 1000003)::ubigint as big from range(%d) t(i)"""
    for codec in ("uncompressed", "snappy", "gzip", "zstd"):
        duck("copy (%s) to '%s' (format parquet, codec '%s', row_group_size 20000)" % (query.replace("%d", "50000"), path, codec))
        held("DuckDB, %s: 50,000 rows of thirteen types" % codec, differs(prog, path) is None, differs(prog, path))


def in_order(prog, path, names):
    code, out, err = run(prog, ["--columns", ",".join(names), path])
    t = pq.read_table(path)
    where = dict(leaves(t.schema))
    want = list(zip(*[cells(take(t, where[n])) for n in names]))
    return code == 0 and [tuple(r) for r in parsed(out)[1:]] == want


def refused(prog, d):
    path = os.path.join(d, "bad.parquet")
    t = pa.table({"n": pa.array(range(3000)), "s": pa.array([str(i % 50) for i in range(3000)])})

    def no(what, tag, args=None, column=None, rows=False):
        code, out, err = run(prog, (args or []) + [path])
        held(what + ": " + tag, code == 3 and err.startswith(tag + ": " + path) and err.count("\n") == 1 and (rows or not out)
             and (column is None or ", column %s: " % column in err), (code, out[:60], err))

    for codec in ("brotli", "lz4"):
        pq.write_table(t, path, compression=codec)
        no("a file of " + codec, "parquet.unsupported-codec", column="n")
    pq.write_table(t, path, compression={"n": "snappy", "s": "brotli"})
    code, out, err = run(prog, ["--columns", "n", path])
    held("and a column of that file that is Snappy is read", code == 0 and out.count(b"\n") == 3001, err)
    for e in ("DELTA_BINARY_PACKED", "BYTE_STREAM_SPLIT"):
        pq.write_table(t, path, use_dictionary=False, column_encoding={"n": e, "s": "PLAIN"})
        no("a column of " + e, "parquet.unsupported-encoding", column="n", rows=True)
    nested = pa.table({"n": [1, 2], "l": [[1, 2], []], "m": pa.array([[("a", 1)], []], pa.map_(pa.string(), pa.int64()))})
    pq.write_table(nested, path)
    no("a list", "parquet.nested-column", ["--columns", "l.list.element"], "l.list.element")
    code, out, err = run(prog, ["--columns", "n", path])
    held("and the column beside it is read", (code, out) == (0, b"n\n1\n2\n"), (code, out, err))
    code, out, err = run(prog, ["--schema", path])
    held("--schema says which can be read", code == 0 and out.decode().split("\n")[1:3] == ["n,integer,true,yes", "l.list.element,integer,true,parquet.nested-column"], out)
    pq.write_table(pa.table({"n": pa.array([1, 2], pa.int64()), "x": pa.array([None, None])}), path)
    code, out, err = run(prog, ["--schema", path])
    held("--schema tells a column of nulls alone from an integer", code == 0 and out.decode().split("\n")[1:3] == ["n,integer,true,yes", "x,null,true,yes"], out)
    pq.write_table(pa.table({"h": pa.array([1.5], pa.float16()) if hasattr(pa, "float16") else []}), path)
    no("a float of 16 bits", "parquet.unsupported-type", column="h")

    pq.write_table(t, path, write_page_checksum=True, compression="none")
    good = open(path, "rb").read()

    def keep(data):
        with open(path, "wb") as f:
            f.write(data)

    keep(good[:200] + bytes([good[200] ^ 1]) + good[201:])
    no("one bit changed, in a file with checksums", "parquet.checksum", rows=True)
    keep(good[:-100])
    no("a file cut at its end", "parquet.not-parquet")
    keep(b"")
    no("an empty file", "parquet.not-parquet")
    keep(b"a,b\n1,2\n3,4\n")
    no("a CSV", "parquet.not-parquet")
    keep(good[:-4] + b"PARE")
    no("an encrypted file's mark", "parquet.encrypted")
    keep(good[:-8] + struct.pack("<I", 2 ** 31) + b"PAR1")
    no("a footer longer than the file", "parquet.damaged-footer")
    keep(good[:-8] + struct.pack("<I", 40) + b"PAR1")
    no("a footer that begins in its middle", "parquet.damaged-footer")
    os.remove(path)
    no("a file that is not there", "parquet.read-failed")
    keep(good)
    for args in ([], ["--columns", "n"], ["--what", "x"], ["a", "b"], ["--threads", "0", path], ["--threads", "65", path], ["--threads", "x", path],
                 ["--threads", "2", "--threads", "2", path], ["--schema", "--threads", "2", path], ["--threads", "2", "--schema", path]):
        code, out, err = run(prog, args)
        held("called as %r: status 2 and how it is called" % args, code == 2 and not out and err.startswith("pq2csv [--columns"), (code, err))
    code, out, err = run(prog, ["--threads", "64", "--columns", "n", path])
    held("64 threads, and --columns after --threads", code == 0 and out == run(prog, ["--columns", "n", path])[1], (code, err))
    code, out, err = run(prog, ["--columns", "n,zz", path])
    held("a column the file has not: status 2 and its name", code == 2 and not out and "no column zz in " in err, (code, err))
    with open(os.devnull) as shut:
        p = subprocess.run([prog, path], stdout=shut, stderr=subprocess.PIPE)
    held("rows that cannot be written are status 1", p.returncode == 1 and b"could not all" in p.stderr, p)


def varint(n):
    out = b""
    while n > 127:
        out += bytes([n & 127 | 128])
        n >>= 7
    return out + bytes([n])


def number(n):
    return varint(n << 1 if n >= 0 else (-n << 1) - 1)


def thrift(*fields):
    """A struct of Thrift's compact protocol: (id, value) in order; an i64, bytes, a bool, a struct already made, or a list of them."""
    out, last = b"", 0
    for id, v in fields:
        kind, body = {bool: lambda: (1 if v else 2, b""), int: lambda: (6, number(v)), bytes: lambda: (8, varint(len(v)) + v),
                      bytearray: lambda: (12, bytes(v)), list: lambda: (9, bytes([min(len(v), 15) << 4 | 12]) + (varint(len(v)) if len(v) > 14 else b"") + b"".join(v))}[type(v)]()
        out += bytes([id - last << 4 | kind]) + body
        last = id
    return bytearray(out + b"\0")


def small(*fields):
    """The same, its ints i32."""
    out, last = b"", 0
    for id, v in fields:
        if type(v) is int:
            out += bytes([id - last << 4 | 5]) + number(v)
        else:
            out += bytes(thrift((id - last, v)))[:-1]
        last = id
    return bytearray(out + b"\0")


def by_hand(page, header, values, physical=1, said=None, optional=1, version=None, codec=0):
    """A file of one column `c` and one page, written here byte by byte."""
    start = 4
    body = bytes(header) + page
    column = [(1, physical)] + [(3, optional), (4, b"c")] + ([(6, said)] if said is not None else [])
    chunk = bytearray(bytes(small((1, physical)))[:-1] + bytes([4 - 1 << 4 | 5]) + number(codec) + bytes(thrift((1, values), (3, len(body)), (5, start)))[:-1] + b"\0")
    foot = bytes(small((1, 1)))[:-1] if version is None else version
    foot += bytes(thrift((1, [small((4, b"root"), (5, 1)), small(*column)]), (2, values),
                         (3, [thrift((1, [thrift((3, chunk))]), (3, values))])))
    data = b"PAR1" + body + foot
    return data + struct.pack("<I", len(foot)) + b"PAR1"


def exact(prog, d):
    """Files written by hand, each of them wrong in one place."""
    path = os.path.join(d, "hand.parquet")

    def page(levels, values, n, encoding=0):
        data = (struct.pack("<I", len(levels)) + levels if levels is not None else b"") + values
        return data, small((1, 0), (2, len(data)), (3, len(data)), (5, small((1, n), (2, encoding), (3, 3), (4, 3))))

    def gives(what, file, code, text):
        with open(path, "wb") as f:
            f.write(file)
        got = run(prog, [path])
        held("by hand, " + what, got[0] == code and (got[1].decode() == text if code == 0 else got[2].startswith(text + ": ")), got)

    three = struct.pack("<3i", 7, -8, 9)
    good = by_hand(*page(b"\x06\x01", three, 3), 3)
    gives("three values", good, 0, "c\n7\n-8\n9\n")
    gives("a null among them, its levels packed", by_hand(*page(b"\x03\x05", three[:8], 3), 3), 0, "c\n7\n\n-8\n")
    gives("an unsigned byte kept with its sign", by_hand(*page(None, struct.pack("<i", -1), 1), 1, said=11, optional=0), 0, "c\n255\n")
    v2 = b"\xaa\xbb" + b"\x06\x01" + three
    gives("a version 2 page with repetition levels before the others",
          by_hand(v2, small((1, 3), (2, len(v2)), (3, len(v2)), (8, small((1, 3), (2, 0), (3, 3), (4, 0), (5, 2), (6, 2)))), 3), 0, "c\n7\n-8\n9\n")
    gives("no levels where three are due", by_hand(*page(b"", three, 3), 3), 3, "parquet.damaged-data")
    gives("a packed run without its byte", by_hand(*page(b"\x03", three, 3), 3), 3, "parquet.damaged-data")
    gives("a repeated run without its value", by_hand(*page(b"\x06", b"\x01" + three, 3), 3), 3, "parquet.damaged-data")
    gives("a text two bytes longer than the page", by_hand(*page(None, struct.pack("<I", 5) + b"abc", 1), 1, physical=6, optional=0), 3, "parquet.damaged-data")
    gives("a page of more values than its column", by_hand(*page(b"\x06\x01", three, 3), 2), 3, "parquet.damaged-page")
    # a dictionary of three numbers and a page of their indexes (RLE_DICTIONARY, two bits each), read as text and as integers
    # (tests/bare.cho): a stream of indexes one short, an index past the dictionary and a level past the column's are each damage
    tool = os.path.join(os.path.dirname(prog), "bare")

    def by_index(runs, levels=b"\x06\x01"):
        data = struct.pack("<I", len(levels)) + levels + b"\x02" + runs
        head = small((1, 0), (2, len(data)), (3, len(data)), (5, small((1, 3), (2, 8), (3, 3), (4, 3))))
        rest = three + bytes(head) + data
        return by_hand(rest, small((1, 2), (2, len(three)), (3, len(three)), (7, small((1, 3), (2, 0)))), 3)

    def both(what, file, code, text, status):
        gives(what, file, code, text)
        got = run(tool, [path])
        held("by hand, as integers, " + what, got[1].decode().strip().split("\n")[-1] == status, got)

    both("three indexes of a dictionary", by_index(b"\x06\x01"), 0, "c\n-8\n-8\n-8\n", "status 0")
    both("indexes of a dictionary one short", by_index(b"\x04\x01"), 3, "parquet.damaged-data", "parquet.damaged-data")
    both("an index past its dictionary", by_index(b"\x06\x03"), 3, "parquet.damaged-data", "parquet.damaged-data")
    both("a level past the column's", by_hand(*page(b"\x06\x02", three, 3), 3), 3, "parquet.damaged-data", "parquet.damaged-data")
    both("three numbers in the bytes of two", by_hand(*page(b"\x06\x01", three[:8], 3), 3), 3, "parquet.damaged-data", "parquet.damaged-data")
    # Zstandard pages made here: one raw block of three numbers, its frame's content size one byte (RFC 8878)
    def zstd_page(frame):
        values = struct.pack("<3i", 7, -8, 9)
        return by_hand(frame, small((1, 0), (2, len(values)), (3, len(frame)), (5, small((1, 3), (2, 0), (3, 3), (4, 3)))), 3, optional=0, codec=6)
    block = struct.pack("<3i", 7, -8, 9)
    raw = b"\x28\xb5\x2f\xfd" + bytes([0x20, len(block)]) + struct.pack("<I", 1 | len(block) << 3)[:3] + block
    gives("a page of Zstandard", zstd_page(raw), 0, "c\n7\n-8\n9\n")
    summed = b"\x28\xb5\x2f\xfd" + bytes([0x24, len(block)]) + struct.pack("<I", 1 | len(block) << 3)[:3] + block + b"\0\0\0\0"
    gives("a page of Zstandard whose checksum is not its content's", zstd_page(summed), 3, "parquet.damaged-data")
    gives("a page of Zstandard with bytes after its frame", zstd_page(raw + b"\x01"), 3, "parquet.damaged-data")
    gives("a number of eleven bytes in the footer", by_hand(*page(b"\x06\x01", three, 3), 3, version=b"\x15" + b"\x80" * 10 + b"\x00"), 3, "parquet.damaged-footer")
    gives("a footer as long as the file", good[:-8] + struct.pack("<I", len(good)) + b"PAR1", 3, "parquet.damaged-footer")


def weighed(prog, args):
    """The status, the output's bytes and their hash, what was said, and the most memory it had, in MB."""
    said = tempfile.TemporaryFile()
    p = subprocess.Popen([prog] + args, stdout=subprocess.PIPE, stderr=said)
    n, seen = 0, hashlib.sha256()
    while True:
        part = p.stdout.read(1 << 20)
        if not part:
            break
        n += len(part)
        seen.update(part)
    _, status, used = os.wait4(p.pid, 0)
    p.returncode = os.waitstatus_to_exitcode(status)
    p.stdout.close()
    said.seek(0)
    return p.returncode, n, seen.hexdigest(), said.read().decode(), used.ru_maxrss / (1 << 20 if sys.platform == "darwin" else 1 << 10)


def bounded(prog, d):
    """Small files that say a lot."""
    path = os.path.join(d, "small.parquet")

    def long(size, rows):
        words = pa.array(["x" * size, "", "y"])
        which = pa.array([0 if i % 7 else 1 + i % 2 for i in range(rows)], pa.int32())
        pq.write_table(pa.table({"n": pa.array(range(rows)), "a": pa.DictionaryArray.from_arrays(which, words)}), path, write_statistics=False, dictionary_pagesize_limit=10**9)
        want = hashlib.sha256(b"n,a\n")
        for i in range(rows):
            want.update(b"%d," % i + (b"x" * size if i % 7 else b'""' if i % 2 == 0 else b"y") + b"\n")
        return want.hexdigest()

    want = long(2_000_000, 1500)
    code, n, seen, said, most = weighed(prog, [path])
    held("a text of 2 MB on 1,286 rows of 1,500, from a file of %d KB: every byte, in under 400 MB" % (os.path.getsize(path) >> 10),
         (code, seen) == (0, want) and most < 400, (code, n, said, most))
    want = long(90_000_000, 3)
    code, n, seen, said, most = weighed(prog, [path])
    held("a row longer than a batch's text", (code, seen) == (0, want), (code, n, said, most))
    many = (1 << 28) // 4
    page = gzip.compress(struct.pack("<i", -2147483648) * many, 6)
    with open(path, "wb") as f:
        f.write(by_hand(page, small((1, 2), (2, 1 << 28), (3, len(page)), (7, small((1, many), (2, 0)))), 1, optional=0, codec=2))
    code, n, seen, said, most = weighed(prog, [path])
    held("a dictionary of 67 million numbers, in a file of %d KB" % (os.path.getsize(path) >> 10), code == 3 and said.startswith("parquet.too-large: "), (code, said, most))
    for what, name in (("a path through ..", os.path.join("..", "small.parquet")), ("two dots inside a name", "a..b.parquet")):
        got = run(prog, [os.path.join(d, name)])
        held(what, got[0] == 2 and got[1] in ("", b"") and "two dots" in got[2], got)


def damaged(prog, d, tries):
    """Bytes changed at random: the program answers, it never traps and never hangs."""
    rng = random.Random(2)
    path = os.path.join(d, "hurt.parquet")
    wrong, codes = None, {}
    for codec in ("none", "snappy", "gzip", "zstd"):
        for version in ("1.0", "2.0"):
            pq.write_table(made(rng, 60, 0.3), path, compression=codec, data_page_version=version, data_page_size=200)
            good = open(path, "rb").read()
            footer = len(good) - 8 - struct.unpack("<I", good[-8:-4])[0]
            for i in range(tries):
                b = bytearray(good)
                # half of them in the footer, where one byte is an offset or a length
                for _ in range(rng.choice([1, 1, 2, 5])):
                    at = rng.randrange(footer, len(b) - 8) if i % 2 else rng.randrange(4, footer)
                    b[at] = rng.choice([0, 1, 127, 128, 255, rng.randrange(256), b[at] ^ 1 << rng.randrange(8)])
                with open(path, "wb") as f:
                    f.write(b)
                try:
                    p = subprocess.run([prog, path], stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
                    code = p.returncode
                    # with threads: the same status and line, and rows that are the same as far as both go
                    t = subprocess.run([prog, "--threads", "3", path], stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
                    if (t.returncode, t.stderr) != (code, p.stderr) or not (t.stdout.startswith(p.stdout) or p.stdout.startswith(t.stdout)):
                        code = "other with threads"
                except subprocess.TimeoutExpired:
                    code = "hang"
                codes[code] = codes.get(code, 0) + 1
                if code not in (0, 3) or code == 3 and not p.stderr.startswith(b"parquet."):
                    if wrong is None:
                        keep = os.path.join(tempfile.gettempdir(), "pq2csv-hurt.parquet")
                        with open(keep, "wb") as f:
                            f.write(b)
                        wrong = (code, keep, p.stderr[-200:])
    held("%d damaged files: each is read or refused, none traps or hangs" % (6 * tries), wrong is None, (wrong, codes))
    held("and most of them were refused", codes.get(3, 0) > 3 * tries // 2, codes)


def main():
    prog = os.path.abspath(sys.argv[1])
    given = sys.argv[2:]
    if given:
        for path in given:
            d = differs(prog, path)
            held(path, d is None, d)
    else:
        with tempfile.TemporaryDirectory() as d:
            # first: on Linux a program's most memory begins at what this one held when it started it, and the tables
            # the others make are hundreds of MB
            bounded(prog, d)
            generated(prog, d)
            threaded(prog, d)
            ranges(prog, d)
            bared(prog, d)
            stated(prog, d)
            refused(prog, d)
            exact(prog, d)
            damaged(prog, d, int(os.environ.get("TRIES", "300")))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
