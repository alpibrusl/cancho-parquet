#!/bin/sh
# What csv2pq says and answers, and that pq2csv gives back the CSV it was given.
#
#     sh tests/csv2pq.sh build/csv2pq build/pq2csv
set -u
to="$1"
from="$2"
d="$(mktemp -d)"
trap 'rm -rf "$d"' EXIT
failed=0

held() { # <what> <0 if it holds>
    if [ "$2" = 0 ]; then echo "ok    $1"; else echo "FAILS $1"; failed=1; fi
}

# <what> <types> <csv, for printf> [<what comes back, if not the same>]
same() {
    printf "$3" > "$d/in.csv"
    printf "${4-$3}" > "$d/want.csv"
    "$to" ${2:+--types "$2"} "$d/in.csv" > "$d/t.parquet" 2> "$d/said" && "$from" "$d/t.parquet" > "$d/out.csv" 2>> "$d/said" && cmp -s "$d/out.csv" "$d/want.csv" && [ ! -s "$d/said" ]
    held "$1" $?
}

# <what> <status> <what standard error says> <types> <csv, for printf>
no() {
    printf "$5" > "$d/in.csv"
    "$to" ${4:+--types "$4"} "$d/in.csv" > "$d/t.parquet" 2> "$d/said"
    got=$?
    grep -qF -- "$3" "$d/said"
    said=$?
    "$from" "$d/t.parquet" > /dev/null 2>&1
    read=$?
    [ "$got" = "$2" ] && [ "$said" = 0 ] && [ "$read" = 3 ] && [ "$(wc -l < "$d/said")" -eq 1 ]
    held "$1: $2, $3" $?
}

same "text, a null and an empty text" "" 'a,b\n1,x\n,\n"",y\n'
same "quotes, commas and lines inside a cell" "" 'a,"b,""c"""\n"x\ny\r\nz","say ""hi"""\n'
same "a value of every type" 'i=int32,n=int64!,x=double,p=decimal(9,2),t=text,b=bytes,d=date,at=timestamp,l=datetime,o=boolean' \
    'i,n,x,p,t,b,d,at,l,o\n-1,9,0.1,1.50,\303\261,\377,2024-02-29,2026-01-02T03:04:05.678Z,2026-01-02T03:04:05,true\n,9,,,,,,,,\n'
same "lines that end in \\r\\n, and the last in nothing" "" 'a,b\r\n1,2\r\n3,4' 'a,b\n1,2\n3,4\n'
same "a last cell that is empty, at the file's end" "" 'a,b\n1,' 'a,b\n1,\n'
same "one column, with an empty line for a null" "" 'a\nx\n\ny\n'
same "a mark of UTF-8 before the first line" "" '\357\273\277a,b\n1,2\n' 'a,b\n1,2\n'
same "only the first line" "n=int64" 'n,b\n'
same "a name with = in it" "a=b=int64" 'a=b\n7\n'

no "a word for a number" 3 ", line 3, column n: a cell is not a value of its column's type" "n=int64" 'n,t\n1,a\ntwo,b\n'
no "its line, after a cell of two lines" 3 "parquet.bad-cell: $d/in.csv, line 4, column n" "n=int64" 't,n\n"a\nb",1\nc,x\n'
no "an empty text for a number" 3 "parquet.bad-cell: " "n=int64" 'n,t\n"",a\n'
no "a null where there is none" 3 "parquet.null-cell: " "n=int64!" 'n,t\n,a\n'
no "text that is not UTF-8" 3 "parquet.bad-cell: " "" 'a\n\377\n'
no "a row too long" 3 "line 3: a row of more cells than" "" 'a,b\n1,2\n1,2,3\n'
no "a row too short" 3 "line 2: a row of fewer cells than" "" 'a,b\n1\n'
no "a last row too short" 3 "line 3: a row of fewer cells than" "" 'a,b\n1,2\n3'
no "two columns of a name" 3 "parquet.bad-column: " "" 'a,b,a\n1,2,3\n'
no "a column with no name" 3 "parquet.bad-column: " "" 'a,\n1,2\n'
no "an empty file" 3 "no first line" "" ''
no "a quote that is not closed" 3 "line 2: a quote that is not closed" "" 'a\n"x\ny\n'
no "a quote in the middle of a cell" 3 "line 2: a quote inside a cell" "" 'a\nx"y"\n'
no "something after the closing quote" 3 "line 2: a quote inside a cell" "" 'a\n"x"y\n'
no "a \\r by itself" 3 "line 2: a \\r with no \\n" "" 'a\nx\ry\n'
no "a type of a column there is not" 2 "column m: --types names" "m=int64" 'n\n1\n'
no "a type there is not" 2 "csv2pq [--types" "n=integer" 'n\n1\n'
no "types with no =" 2 "csv2pq [--types" "n" 'n\n1\n'

printf 'a\n1\n' > "$d/in.csv"
for codec in gzip zstd snappy none; do
    "$to" --codec $codec "$d/in.csv" > "$d/t.parquet" 2> "$d/said" && "$from" "$d/t.parquet" | cmp -s - "$d/in.csv" && [ ! -s "$d/said" ]
    held "--codec $codec" $?
done
for args in "" "--codec zip $d/in.csv" "--what x $d/in.csv" "$d/in.csv $d/in.csv" "--codec none" "--codec none --codec none $d/in.csv" \
    "--threads 0 $d/in.csv" "--threads 65 $d/in.csv" "--threads x $d/in.csv" "--threads 2 --threads 2 $d/in.csv" "--threads 2"; do
    "$to" $args > "$d/out" 2> "$d/said"
    [ $? = 2 ] && [ ! -s "$d/out" ] && grep -q '^csv2pq \[--types' "$d/said"
    # the status before the name is made, which is a command of its own
    got=$?
    held "called with '$(echo "$args" | sed "s#$d/##g")': how it is called" $got
done
"$to" --threads 64 --codec none "$d/in.csv" > "$d/t64.parquet" && "$to" --codec none "$d/in.csv" | cmp -s - "$d/t64.parquet"
held "64 threads write what one does" $?
"$to" "$d/none.csv" > "$d/out" 2> "$d/said"
[ $? = 3 ] && grep -q '^parquet.read-failed: ' "$d/said"
held "a file that is not there" $?
"$to" "$d/a..b.csv" > "$d/out" 2> "$d/said"
[ $? = 2 ] && grep -q 'two dots' "$d/said"
held "a path with two dots together" $?
"$to" "$d/in.csv" 2> "$d/said" < /dev/null 1< /dev/null
[ $? = 1 ] && grep -q 'could not all be written' "$d/said"
held "a file that cannot be written" $?
exit $failed
