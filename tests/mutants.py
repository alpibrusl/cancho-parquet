#!/usr/bin/env python3
"""Whether tests/judge.py can fail: the reader broken one way at a time, each of which the judge must notice.

    python3 tests/mutants.py            every mutant built and judged
    python3 tests/mutants.py --check    only that each one's text is in the source exactly once

Run it when the reader or the judge changes; CI does the second.
"""
import glob
import os
import shutil
import subprocess
import sys
import tempfile

MUTANTS = [
    # bare values (reader.open_bare): each is noticed by the judge's `bared`, or by every other check for `open`
    ("reader", "return open_bare(heap, m, which, which[0..0]);", "return open_bare(heap, m, which, which);"),
    # (not mutated: the general loop's integer of a dictionary index (`cells_of`), which only a batch that is not `sure` reaches: every such batch of a
    # column read bare ends at a fault, which drops its cells; the direct loop's own are held by the mutants below)
    ("column", "    if t[4] == meta.unsigned() && t[5] < 64 {\n        v = v & (1 << t[5]) - 1;", "    if false {\n        v = v & (1 << t[5]) - 1;"),
    ("column", "    if t[0] == 1 {\n        v = le32_signed(src, from);\n    } else {\n        v = load_le64(src, from);\n    }\n    if t[4]", "    if t[0] == 99 {\n        v = le32_signed(src, from);\n    } else {\n        v = load_le64(src, from);\n    }\n    if t[4]"),
    ("column", "    return kind == meta.signed() || kind == meta.decimal();", "    return kind == meta.signed();"),
    ("column", "        return meta.of(m, c, 7) < 64;", "        return true;"),
    # a batch's levels and indexes read in one pass (runs.take): each is noticed by every check of a column with nulls or a dictionary, or by the damaged files
    ("runs", "                while i < stop {\n                    out[i] = v;", "                while i < stop {\n                    out[i] = 0;"),
    ("runs", "            if m > n - got {\n                m = n - got;", "            if m > n - got + 1 {\n                m = n - got;"),
    ("runs", "                if bits > 0 && bit + m * bits > last {", "                if false {"),
    ("runs", "                    if from <= whole {", "                    if from <= whole + 1 {"),
    ("runs", "                    out[i] = word >> (bit & 7) & mask;", "                    out[i] = word >> (bit & 6) & mask;"),
    ("runs", "                st[5] = bit;\n                st[3] = st[3] - fit;", "                st[3] = st[3] - fit;"),
    ("column", "            while j < have_levels && lv[j] >= 0 && lv[j] <= present {\n                if lv[j] == present {", "            while j < have_levels && lv[j] >= 0 && lv[j] <= present {\n                if lv[j] >= 0 {"),
    ("column", "                    if i < have_levels {\n                        level = lv[i];", "                    if i < n {\n                        level = lv[i];"),
    ("column", "                    if used < have_keys {\n                        k = ks[used];", "                    if used < present_rows {\n                        k = ks[used];"),
    # integers of a batch with nothing at fault (`sure`): each is noticed by the judge's `bared`, or by the damaged files
    ("column", "                sure = lv[j] >= 0 && lv[j] <= present;", "                sure = true;"),
    ("column", "                sure = have_keys == present_rows;", "                sure = true;"),
    ("column", "                    sure = ks[j] >= 0 && ks[j] < known;", "                    sure = true;"),
    ("column", "                sure = sure && each * present_rows <= end - from;", "                sure = sure;"),
    ("column", "                    if present > 0 && lv[i] != present {\n                        cells[cell + 2] = 1;", "                    if false {\n                        cells[cell + 2] = 1;"),
    ("column", "                            v = load_le64(words, 8 * ks[used]);\n                            used = used + 1;", "                            v = load_le64(words, 8 * ks[used]);"),
    ("column", "                            if physical == 1 {\n                                v = le32_signed(src, from);", "                            if physical == 99 {\n                                v = le32_signed(src, from);"),
    ("column", "                            if narrow {\n                                v = v & mask;", "                            if false {\n                                v = v & mask;"),
    ("column", "                            from = from + each;\n                            if narrow {", "                            if narrow {"),
    # row groups alone (reader.open_bare_groups): each is noticed by the judge's `bared`
    ("reader", "last: to, skip: 0, limit: 0 - 1", "last: to + 1, skip: 0, limit: 0 - 1"),
    ("reader", "group: from - 1, left: 0, stride: stride, weight: weight, fault_in: fault_in, last: to", "group: from, left: 0, stride: stride, weight: weight, fault_in: fault_in, last: to"),
    # statistics (meta.wide(), [4] to [9]) and reader.longest: each is noticed by the judge's `stated`
    ("meta", "    if size == 4 && v >= 2147483648 {", "    if false {"),
    ("meta", "    if kind == unsigned() {\n        v = v & (1 << bits) - 1;", "    if false {\n        v = v & (1 << bits) - 1;"),
    ("meta", "            if ok && what == 6 {", "            if ok && what == 5 {"),
    ("meta", "            o[7] = thrift.number(src, p);", "            o[7] = thrift.number(src, p) + 1;"),
    ("meta", "        if (page == 0 || page == 3) && encoding != 2 && encoding != 8 {", "        if (page == 0 || page == 3) && encoding != 2 && encoding != 8 && encoding != 0 {"),
    # (not mutated: `has == 3`, a least without a most, and `h[0] == 2`, a dictionary's offset at a page not of a dictionary: no writer the judge has writes them)
    ("column", "                most = h[1] - 4;", "                most = h[1] - 40;"),
    ("column", "    if meta.of(m, c, 2) != 6 || meta.chunk(m, g, c, 9) != 1 || at < 0 {", "    if meta.chunk(m, g, c, 9) != 1 || at < 0 {"),
    # dictionary indexes (reader.open_bare, 2): each is noticed by the judge's `bared`
    ("column", "                        if indexed {\n                            values[cell / 3] = k;", "                        if false {\n                            values[cell / 3] = k;"),
    ("column", "                    values[cell / 3] = k;", "                    values[cell / 3] = 0;"),
    ("column", "                if indexed {\n                    values[cell / 3] = 0 - 1;", "                if false {\n                    values[cell / 3] = 0 - 1;"),
    ("reader", "bare[i] == 2 && column.index_kind(m, which[i])", "bare[i] == 3 && column.index_kind(m, which[i])"),
    ("column", "if made > most && why == 0 {", "if false {"),
    ("column", "if why == 0 && made + 8 * i > most {", "if false {"),
    ("column", "        st[i] = st[size() + i];", "        st[i] = st[i];"),
    ("reader", "            most = column.most_page();", "            most = most_text();"),
    ("reader", "                if has < rows {", "                if false {"),
    ("snappy", "if back >= n {", "if back + 1 >= n {"),
    ("snappy", "if n >= 60 {", "if n >= 61 {"),
    ("snappy", "back == 0 || back > made", "back == 0"),
    ("thrift", "while shift < 64 {", "while shift < 71 {"),
    ("runs", "if bit + bits > st[1] * 8 {", "if bit + bits > st[1] * 8 + 64 {"),
    ("runs", "if n > end - at {", "if n > end - at + 1 {"),
    ("column", "if level < 0 || level > present {", "if level > present {"),
    ("column", "if k < 0 || k >= known {", "if k < 0 {"),
    ("column", "crc.crc32_of(src) != h[3]", "crc.crc32_of(src) < 0"),
    ("column", "if n > end - from - 4 {", "if n > end - from {"),
    ("column", "src[h[8]..bare]", "src[0..h[7]]"),
    ("column", "            v = v & (1 << t[5]) - 1;", "            v = v & 0xffffffff;"),
    ("column", "let k = written(src, from, to, t, out);\n                        if k < 0 {", "let k = written(src, from, to, t, out);\n                        if k < 0 - 1 {"),
    ("column", "if h[4] > st[c_left()] {", "if h[4] > st[c_left()] + 1000000 {"),
    ("text", "part = part + per;", "part = part + per - 1;"),
    ("text", "nanos % 1000 == 0", "nanos % 100 == 0"),
    ("text", "if k < 0 - 4 || k >= 16 {", "if k < 0 - 5 || k >= 16 {"),
    ("text", "if k < 0 - 4 || k >= 16 {", "if k < 0 - 4 || k >= 17 {"),
    ("text", "w[7] = w[7] + 1;", "w[7] = w[7] + 0;"),
    ("text", "if have <= scale {", "if have < scale {"),
    ("text", "julian - 2440588", "julian - 2440587"),
    ("meta", "e[7] = one;", "e[7] = 1;"),
    ("meta", "            e[5] = 0;\n            e[7] = 1;", "            e[5] = 0;"),
    ("meta", "dictionary > 0 && dictionary < first", "dictionary > first"),
    ("meta", "if n > file - 12 {", "if n > file + 12 {"),
    ("reader", "codec < 0 || codec > 2 && codec != 6", "codec < 0 || codec > 9"),
    ("reader", "codec < 0 || codec > 2 && codec != 6", "codec < 0 || codec > 2"),
    ("column", "            if status != 0 || buffer.size(d) != wanted {\n                why = fault.data();\n            } else {\n                b = buffer.append(heap, b, buffer.bytes(d));\n            }\n        }\n        buffer.drop(heap, data);\n    } else {", "            if buffer.size(d) != wanted {\n                why = fault.data();\n            } else {\n                b = buffer.append(heap, b, buffer.bytes(d));\n            }\n        }\n        buffer.drop(heap, data);\n    } else {"),
    ("reader", "return fault.repeated();", "return 0;"),
    # a range that begins inside a row group, and the threads (tools/pq2csv.cho). Not here, because they change no row: a
    # range as long as its row group's rest, and the rows to pass over kept after they were passed (a range is in one group), and
    # `open_at`'s group past the last kept (vec.get gives 0 rows past the end).
    ("column", "h[4] >= 0 && h[4] <= left && h[4] <= rest", "h[4] >= 0 && h[4] <= left + 1 && h[4] <= rest"),
    ("column", "st[c_left()] = rest - h[4];", "st[c_left()] = rest;"),
    ("column", "                if k > has {\n                    k = has;", "                if false {\n                    k = has;"),
    ("reader", "            rows = rows - k;", "            rows = rows;"),
    ("reader", "if cap >= 0 && rows > cap {", "if false {"),
    ("reader", "while rows == 0 && g + 1 < last {", "while rows == 0 && g + 1 < meta.group_count(m) {"),
    ("tools/pq2csv", "if used + size > room {", "if used + size > room + 100 {"),
    ("tools/pq2csv", "first = kfirst + done;", "first = kfirst;"),
    ("tools/pq2csv", "if done == 0 {", "if false {"),
    ("tools/pq2csv", "plans[whole] = 0;", "plans[whole] = 1;"),
    ("tools/pq2csv", "let j = n - 1 - k;", "let j = k;"),
    ("tools/pq2csv", "if n < 1 || n > 64 {", "if n < 1 || n > 65 {"),
    ("tools/pq2csv", "first = first + count;", "first = first + count - 1;"),
]

def main():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    cancho = os.environ.get("CANCHO", "cancho")
    bad = 0
    for module, old, new in MUTANTS:
        path = os.path.join(root, module + ".cho") if "/" in module else os.path.join(root, "src", module + ".cho")
        text = open(path).read()
        if text.count(old) != 1:
            print("FAILS  %s: %r is there %d times" % (module, old, text.count(old)))
            bad += 1
            continue
        if sys.argv[1:] == ["--check"]:
            continue
        with tempfile.TemporaryDirectory() as d:
            for f in glob.glob(os.path.join(root, "src", "*.cho")):
                shutil.copy(f, d)
            shutil.copy(os.path.join(root, "tools", "pq2csv.cho"), os.path.join(d, "pq2csv.cho.tool"))
            with open(os.path.join(d, os.path.basename(module) + (".cho.tool" if "/" in module else ".cho")), "w") as f:
                f.write(text.replace(old, new))
            prog = os.path.join(d, "pq2csv")
            os.makedirs(os.path.join(d, "tool"))
            os.rename(os.path.join(d, "pq2csv.cho.tool"), os.path.join(d, "tool", "pq2csv.cho"))
            b = subprocess.run([cancho, "build"] + sorted(glob.glob(d + "/*.cho")) + [os.path.join(d, "tool", "pq2csv.cho"), "--std", "-o", prog], capture_output=True, text=True)
            if not b.returncode:
                b = subprocess.run([cancho, "build"] + sorted(glob.glob(d + "/*.cho")) + [os.path.join(root, "tests", "range.cho"), "--std", "-o", os.path.join(d, "range")], capture_output=True, text=True)
            if not b.returncode:
                b = subprocess.run([cancho, "build"] + sorted(glob.glob(d + "/*.cho")) + [os.path.join(root, "tests", "bare.cho"), "--std", "-o", os.path.join(d, "bare")], capture_output=True, text=True)
            if not b.returncode:
                b = subprocess.run([cancho, "build"] + sorted(glob.glob(d + "/*.cho")) + [os.path.join(root, "tests", "stats.cho"), "--std", "-o", os.path.join(d, "stats")], capture_output=True, text=True)
            if b.returncode:
                print("FAILS  %s: %r does not build: %s" % (module, new, (b.stdout + b.stderr)[:300]))
                bad += 1
                continue
            j = subprocess.run([sys.executable, os.path.join(root, "tests", "judge.py"), prog], capture_output=True, text=True, env=dict(os.environ, TRIES="200"))
            noticed = j.returncode != 0
            print("%s %s: %r -> %r" % ("ok     noticed " if noticed else "FAILS  survived", module, old[:60], new[:60]), flush=True)
            bad += not noticed
    if sys.argv[1:] == ["--check"] and not bad:
        print("%d mutants apply" % len(MUTANTS))
    return 1 if bad else 0


sys.exit(main())
