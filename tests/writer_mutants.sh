#!/bin/sh
# Whether the writer's tests can fail: csv2pq broken one way at a time, each of which they must notice.
#
#     sh tests/writer_mutants.sh            every mutant built and tested; needs what tests/written.py needs
#     sh tests/writer_mutants.sh --check    only that each one's text is in the source exactly once
#
# A mutant is a line: the file, the text, what is put in its place, with a tab between them.
set -u
cd "$(dirname "$0")/.."
CANCHO="${CANCHO:-cancho}"
PYTHON="${PYTHON:-python3}"
d="$(mktemp -d)"
trap 'rm -rf "$d"' EXIT
tab="$(printf '\t')"
failed=0
n=0
while IFS="$tab" read -r file old new; do
    [ -n "$file" ] || continue
    n=$((n + 1))
    rm -rf "$d/m"
    mkdir "$d/m"
    cp -R src tools tests "$d/m"
    if ! OLD="$old" NEW="$new" awk '
        { at = index($0, ENVIRON["OLD"])
          if (at) { seen++; $0 = substr($0, 1, at - 1) ENVIRON["NEW"] substr($0, at + length(ENVIRON["OLD"])); if (index(substr($0, at + length(ENVIRON["NEW"])), ENVIRON["OLD"])) seen++ }
          print }
        END { exit seen != 1 }' "$file" > "$d/m/$file"; then
        echo "FAILS  $n $file: not there exactly once: $old"
        failed=1
        continue
    fi
    [ "${1:-}" = --check ] && continue
    if ! (cd "$d/m" && "$CANCHO" build src/*.cho tools/csv2pq.cho --std -o csv2pq) > "$d/log" 2>&1; then
        echo "FAILS  $n $file: does not build: $new"
        head -5 "$d/log"
        failed=1
        continue
    fi
    if ! (cd "$d/m" && "$CANCHO" test tests/writer_test.cho src/*.cho --std) > "$d/log" 2>&1; then by=writer_test
    elif ! (cd "$d/m" && "$CANCHO" test tests/smaller_test.cho src/*.cho --std) > "$d/log" 2>&1; then by=smaller_test
    elif ! sh tests/csv2pq.sh "$d/m/csv2pq" build/pq2csv > "$d/log" 2>&1; then by=csv2pq.sh
    elif ! "$PYTHON" tests/written.py "$d/m/csv2pq" build/pq2csv > "$d/log" 2>&1; then by=written.py
    else by=; fi
    if [ -n "$by" ]; then echo "ok     $n noticed by $by: $new"; else echo "FAILS  $n survived, $file: $old -> $new"; failed=1; fi
done <<'MUTANTS'
src/values.cho	v < least / 10	v < least / 10 - 1
src/values.cho	if v < least + (c - '0') {	if false {
src/values.cho	if v == least {	if false {
src/values.cho	if one == 32 && (v > 2147483647	if one == 32 && (v > 2147483648
src/values.cho	if c != '0' {	if false {
src/values.cho	while after < scale {	while after < scale - 1 {
src/values.cho	(y % 100 != 0 || y % 400 == 0)	(y % 100 != 0)
src/values.cho	if d > most {	if d > 31 {
src/values.cho	if unit == 1 && d != 0 {	if false {
src/values.cho	m * 60 + s - ahead	m * 60 + s + ahead
src/values.cho	if precision < 1 || precision > 18	if precision < 1 || precision > 19
src/values.cho	if x > 1.7976931348623157e308 ||	if false ||
src/values.cho	return (bits_of(0.0 - 1.0 / 0.0), true);	return (bits_of(1.0 / 0.0), true);
src/emit.cho	while rest < 0 || rest > 127 {	while rest > 127 {
src/emit.cho	if n < 15 {	if n < 16 {
src/emit.cho	v << 1 ^ v >> 63	v << 1
src/writer.cho	sum = sum - 4294967296;	sum = sum - 4294967295;
src/writer.cho	if nulls == 0 {	if nulls < 2 {
src/writer.cho	let groups = (n + 7) / 8;	let groups = n / 8;
src/writer.cho	if have > 0 {	if have > 1 {
src/writer.cho	if have == 8 {	if have == 7 {
src/writer.cho	return (bits(heap, b, cells, ends, width, first * width + i, n), upto, n - nulls);	return (bits(heap, b, cells, ends, width, i, n), upto, n - nulls);
src/writer.cho	b = levels(heap, b, ends, width, first * width + i, n, nulls);	b = levels(heap, b, ends, width, i, n, nulls);
src/writer.cho	nulls = nulls + (ends[at] & 1);	nulls = 0;
src/writer.cho	going = weight + ends[one] / 2	going = ends[one] / 2
src/writer.cho	places = vec.push(heap, places, before + start);	places = vec.push(heap, places, start);
src/writer.cho	return (buffer.append(heap, with, raw), size + len(raw));	return (buffer.append(heap, with, raw), len(raw));
src/writer.cho	full = mark / 2 + 8 * vec.size(m) >= most_group();	full = false;
src/writer.cho	m.used = 0;	m.used = m.used;
src/writer.cho	if vec.get(c, at + 5) == 0 {	if false {
src/writer.cho	} else if vec.get(c, at + 3) == 1 && !values.is_text(text) {	} else if false {
src/writer.cho	if len(text) > most_cell() {	if false {
src/writer.cho	b = emit.field(heap, b, 0, 1, 2 - two);	b = emit.field(heap, b, 0, 1, 1);
src/writer.cho	b = emit.i32(heap, b, 0, 1, one);	b = emit.i32(heap, b, 0, 1, two);
src/writer.cho	b = emit.i32(heap, out, 0, 1, shape);	b = emit.i32(heap, out, 0, 1, 2);
src/writer.cho	b = emit.i32(heap, b, 1, 3, optional);	b = emit.i32(heap, b, 1, 3, 1);
src/writer.cho	rows = rows + vec.get(w.groups, g);	rows = vec.get(w.groups, g);
src/writer.cho	if w.finished || kind == 0 || vec.size(w.ends) > 0	if w.finished || kind == 0
src/writer.cho	if bytes.equal(name(w, i), called) {	if false {
src/writer.cho	} else if g.next != 0 {	} else if false {
src/writer.cho	return (made, head + len(raw));	return (made, len(raw));
src/writer.cho	known = 0;	known = 2;
src/writer.cho	if bytes.equal(name, "snappy") {	if false {
src/writer.cho	bare = n;	bare = 0;
src/writer.cho	first = buffer.size(r) - start;	first = 0;
src/writer.cho	encoding = 8;	encoding = 0;
src/writer.cho	there = there + some;	there = there + upto;
src/writer.cho	if shape != 0 {	if true {
src/writer.cho	b = buffer.push(heap, b, byte_of(dictionary.bits(d)));	b = buffer.push(heap, b, byte_of(1));
src/writer.cho	b = emit.i32(heap, b, 0, 1, kind);	b = emit.i32(heap, b, 0, 1, 0);
src/writer.cho	b = emit.field(heap, b, 4, 5 + kind, 12);	b = emit.field(heap, b, 4, 5, 12);
src/writer.cho	b = emit.i64(heap, b, 7, 9, start + first);	b = emit.i64(heap, b, 7, 9, start);
src/writer.cho	b = emit.i64(heap, b, 9, 11, start);	b = emit.i64(heap, b, 9, 11, start + first);
src/writer.cho	b = emit.zigzag(heap, emit.list(heap, b, 1, 2, 3, 5), 8);	b = emit.zigzag(heap, emit.list(heap, b, 1, 2, 3, 5), 2);
src/writer.cho	w.codec, vec.get(w.groups, g)	0, vec.get(w.groups, g)
src/writer.cho	    if codec < 0 || codec > 2 && codec != 6 {	    if codec < 0 || codec > 2 {
src/writer.cho	        return 6;	        return 0 - 1;
src/writer.cho	        small = zstd.compress(heap, raw);	        small = flate.gzip(heap, raw);
src/dictionary.cho	while 1 << bits < n {	while 1 << bits <= n {
src/dictionary.cho	var bits = 1;	var bits = 0;
src/dictionary.cho	if to - from == 8 {	if to - from >= 8 {
src/dictionary.cho	if size > most() {	if size >= most() {
src/dictionary.cho	if ends[at] & 1 == 0 {	if true {
src/dictionary.cho	good = tries < most_tries();	good = true;
src/dictionary.cho	width(made) / 8 + 32 < whole;	width(made) / 8 < whole;
src/dictionary.cho	good = good && size + used	good = good && used
src/dictionary.cho	h = h ^ load_le64(cells, to - 8);	h = h ^ 0;
src/dictionary.cho	while slots < rows * 2 && slots < most() / 2 {	while slots < rows * 2 && slots < most() / 16 {
src/runs.cho	while to < len(values) && to < k + 8 && values[to] == values[k] {	while to < len(values) && to < k + 7 && values[to] == values[k] {
src/runs.cho	return to == k + 8;	return to >= k + 1;
src/runs.cho	if eight_same(values, k) {	if false {
src/runs.cho	while to < len(values) && !eight_same(values, to) {	while to < len(values) {
src/runs.cho	(to - k) / 8 << 1 | 1	(to - k) / 8 << 1
src/runs.cho	i = i + 8;	i = i + 32;
src/runs.cho	if k < len(values) {	if k + 1 < len(values) {
src/snappy.cho	return n + trailing_zeros(differ) / 8;	return n + trailing_zeros(differ) / 8 + 1;
src/snappy.cho	if n < 60 {	if n < 61 {
src/snappy.cho	out[at] = byte_of(58 + to - at << 2);	out[at] = byte_of(59 + to - at << 2);
src/snappy.cho	if left < 68 {	if left < 60 {
src/snappy.cho	if size < 12 && back < 2048 {	if size < 13 && back < 2048 {
src/snappy.cho	if size < 12 && back < 2048 {	if size < 12 && back < 2049 {
src/snappy.cho	back >> 8 << 5	0
src/snappy.cho	at - back < 65536 &&	at - back < 65537 &&
src/snappy.cho	at - back < 65536 &&	at - back < 65535 &&
src/snappy.cho	&& four(src, back) == v {	{
src/snappy.cho	>> 18 & slots - 1;	>> 18 & 0;
tools/csv2pq.cho	if codec > 0 && writer.codec_of(arg(args, codec)) < 0 {	if false {
tools/csv2pq.cho	if len(text) == 0 && !quoted {	if len(text) == 0 {
tools/csv2pq.cho	if first && at.row {	if false {
tools/csv2pq.cho	} else if writer.place(g) != 0 {	} else if false {
tools/csv2pq.cho	if end && (state != 0 || row) {	if end && state != 0 {
tools/csv2pq.cho	if state == 2 && end {	if false {
tools/csv2pq.cho	from = 3;	from = 0;
tools/csv2pq.cho	if i == writer.count(w) {	if false {
src/writer.cho	all = vec.push(heap, all, base + given_chunks[i]);	all = vec.push(heap, all, given_chunks[i]);
src/writer.cho	if i % chunk_size() == 0 {	if false {
src/writer.cho	base = before + buffer.size(o);	base = before;
tools/csv2pq.cho	if i >= until && !end {	if i > until && !end {
tools/csv2pq.cho	place = place + from + at.used;	place = place + at.used;
tools/csv2pq.cho	p[j * 4 + 2] = place + (k + j + 1) * range_bytes() - 1;	p[j * 4 + 2] = place + (k + j + 1) * range_bytes() - 2;
tools/csv2pq.cho	place + (k + 1) * range_bytes() - 1)	place + (k + 1) * range_bytes() - 2)
tools/csv2pq.cho	if took[0] == 1 && p[4] == took[1] {	if took[0] == 1 {
tools/csv2pq.cho	took[2] = took[2] + p[6];	took[2] = took[2];
tools/csv2pq.cho	took[1] = p[5];	took[1] = p[4];
tools/csv2pq.cho	took[4] = took[4] + 1;	took[4] = took[4] + 2;
tools/csv2pq.cho	} else if len(data) > room {	} else if false {
tools/csv2pq.cho	} else if p[7] == 10 {	} else if false {
tools/csv2pq.cho	if (p[7] == 0 || p[7] == 10) && p[9] > took[6] {	if p[7] == 0 && p[9] > took[6] {
tools/csv2pq.cho	line = line + lines;	line = line;
tools/csv2pq.cho	if n < 1 || n > 64 {	if n < 1 || n > 65 {
tools/csv2pq.cho	base = base + lines;	base = base;
MUTANTS
# Not here, because they change how fast or how small and not what is read: the length a copy is found to have counted a
# byte at a time where the words differ, a step longer or never longer through what does not repeat, and a dictionary's
# lengths compared before its bytes (a value of eight bytes is never another of four in one column). And with threads: a
# range that begins a byte early or late, which is never taken and is read again in the next wave; csv2pq with one thread where
# more were asked; and the checks of a range of more row groups than a thread hands back, and of the file's end, without
# which it would not end. A range whose groups are more than its thread's slot and which is read again here and not in the next
# wave, and the codec's first slot: both are only slower. And what changes only memory: the room a range's rows are given
# ahead, which written.py's ceilings notice on Linux (`return given;` in `expected` takes four threads from 151 MB to 186),
# and a slot's size, which takes sixteen threads from 1.25 GB to 0.86 GB on macOS and from 585 MB to 637 MB on Linux.
[ "${1:-}" = --check ] && [ $failed = 0 ] && echo "$n mutants apply"
exit $failed
