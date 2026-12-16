#!/bin/sh
# A column read on its own (`column.ints`, `column.ints_at`) gives what `reader.open_bare` gives, over files csv2pq writes: three
# row groups, integer and text columns written with and without a dictionary, with and without nulls, in each codec.
#
#     sh tests/columns.sh build/csv2pq build/columns
set -u
to="$1"
tool="$2"
d="$(mktemp -d)"
trap 'rm -rf "$d"' EXIT
failed=0

held() { # <what> <0 if it holds>
    if [ "$2" = 0 ]; then echo "ok    $1"; else echo "FAILS $1"; failed=1; fi
}

# a: few integers in long runs; b: integers all different (written plain); t: few words; u: words all different (plain);
# n: few integers, a null one row in seven; s: few words, a null one row in five
awk 'BEGIN { srand(3); print "a,b,t,u,n,s"
    for (i = 0; i < 2500000; i++) {
        n = (i % 7 == 0) ? "" : int(rand() * 5); s = (i % 5 == 0) ? "" : "w" int(rand() * 9)
        printf "%d,%d,k%d,u%d,%s,%s\n", int(i / 1000) % 9, int(rand() * 1e9), int(rand() * 40), i, n, s } }' > "$d/in.csv"
for codec in none snappy gzip zstd; do
    "$to" --types a=int64!,b=int64!,t=text!,u=text,n=int32,s=text --codec "$codec" "$d/in.csv" > "$d/t.parquet"
    "$tool" "$d/t.parquet" > "$d/said"
    held "$codec: every column the same both ways" $?
    # each way is taken: a column's rows read by `ints_at` and by `ints`, and `whole()` for a page written plain and for a null
    grep -q '^ok a rows 2500000 whole 0 at [1-9][0-9]* whole_at 0$' "$d/said"
    held "$codec: a column of integers in runs is read both ways" $?
    grep -q '^ok t rows 2500000 whole 0 at [1-9][0-9]* whole_at 0$' "$d/said"
    held "$codec: a column of words is read both ways" $?
    grep -q '^ok u rows 0 whole [1-9]' "$d/said"
    held "$codec: words written plain are read whole" $?
    grep -q '^ok n rows 2500000 whole 0 at 0 whole_at [1-9]' "$d/said"
    held "$codec: integers with nulls are read whole by ints_at" $?
    grep -q '^ok s rows 2500000 whole 0 at 0 whole_at [1-9]' "$d/said"
    held "$codec: words with nulls are read whole by ints_at" $?
done
# more than one row group, each with its own dictionaries
grep -q '^groups [2-9]$' "$d/said"
held "the file has several row groups" $?
exit $failed
