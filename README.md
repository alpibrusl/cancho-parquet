# cancho-parquet

A Parquet reader and writer in [cancho](https://github.com/alpibrusl/cancho), for programs that want a table's cells or have
them: no C, no foreign code, and only `std` beneath it.

```sh
cancho build
build/pq2csv --schema sales.parquet              # its columns, their types, and which can be read
build/pq2csv --columns day,total sales.parquet   # those columns as CSV; no --columns is all of them
build/csv2pq --types 'day=date,total=decimal(12,2)' sales.csv > sales.parquet   # and back
```

## What it reads

| | |
|---|---|
| columns | one value a row, null or not, inside structs too (`address.city`); a list or a map beside them does not stop the others |
| encodings | plain, dictionary, run-length |
| compression | Snappy, gzip, Zstandard, none |
| pages | versions 1 and 2, their checksums verified when they have them |
| types | booleans; integers of 8 to 64 bits, signed or not; floats and doubles; decimals to 76 digits; text and bytes; dates; times; timestamps in milli-, micro- and nanoseconds, and Spark's INT96; UUIDs |

That is what PyArrow, pandas and DuckDB write unless told otherwise. Anything else is refused by name
(`parquet.unsupported-codec: sales.parquet, column total: ...`), never guessed at.

Values are exact: integers and decimals digit for digit, a float as the shortest decimal that reads back to the same bits, a
timestamp in RFC 3339 with the digits it has. In CSV a null is an empty cell and an empty string is `""`.

Only the bytes of the columns asked for are read, a page at a time. On an Apple M-series Mac, a 94 MB file of 5 million rows and
seven columns becomes 412 MB of CSV in 1.9 s, in 8 MB of memory; two of its columns take 0.22 s.

`pq2csv --threads N` reads with N threads, up to 64, each a range of rows, and writes the same CSV. On the same
Mac, 20 million rows of seven columns (1,040 MB of CSV) from a file DuckDB wrote take 4.1 s with one thread and 0.84 s with
sixteen; from PyArrow's file, whose row groups are a million rows, 3.9 s and 0.89 s. DuckDB 1.5.6 reads them in 0.46 s and
0.66 s with sixteen threads.

## What it writes

| | |
|---|---|
| types | `boolean`, `int32`, `int64`, `double`, `decimal(p,s)` to 18 digits, `text`, `bytes`, `date`, `timestamp` (an instant, in UTC), `datetime` (with no zone); times to the microsecond |
| nulls | in any column, unless its type ends in `!`: `id=int64!` |
| compression | gzip, Zstandard with `--codec zstd`, Snappy with `--codec snappy`, or none with `--codec none` |
| encodings | a dictionary for a column whose values repeat, where that is smaller, and plain values for the others |
| form | version 1 pages of at most 1 MB of values, each with its checksum, in a row group for each 16 MB of CSV |

PyArrow, DuckDB and Spark read it with those types. A column `--types` does not name is text. In the CSV an empty cell is a
null and `""` an empty text, which is how `pq2csv` writes them.

A cell that is not exactly a value of its column's type is refused with its line and column
(`parquet.bad-cell: sales.csv, line 3, column total: ...`): no number is rounded, no text cut. What was written by then has
no footer, so nothing takes it for a Parquet file.

Spark 3 asks what calendar a file it did not write used for dates before 1582 and instants before 1900: read those with
`spark.sql.parquet.datetimeRebaseModeInRead=CORRECTED`.

`csv2pq --threads N` makes the row groups in N threads, up to 64, and writes the same file as one thread. On the same
machine, 260 MB of CSV, 5 million rows of seven columns, becomes 86 MB of Parquet with Snappy in 2.6 s with one thread and
0.26 s with sixteen, or 60 MB with gzip in 4.7 s and 0.46 s. DuckDB 1.5.6 writes 104 MB in 1.4 s and 0.22 s, or 63 MB in
7.9 s and 0.81 s. One thread takes about 70 MB of memory, and sixteen 1.0 GB, as DuckDB does.

## As a library

`src/writer.cho` takes a file's columns and then its cells, each text, and gives the bytes to write; it opens and writes
nothing. `src/reader.cho` gives a file's rows up to 1,024 at a time, each cell text, to a program that opened the file itself; the
library opens nothing; `reader.open_at` gives the rows of a range of one row group, and passes over the pages before it by their
headers. `reader.open_bare` gives the integer columns a program names as their integers, with no text: a signed integer, an
unsigned one of fewer than 64 bits, and a decimal stored as an integer (its unscaled value); a DOUBLE as its 64 bits, but a NaN or
an infinity as its text; and a column of text with, beside each cell's text, the index of its word in its row group's dictionary; `reader.open_bare_groups` gives the same of some row
groups alone, for a program that reads row groups on threads of its own. `column.ints` gives one column of a row group on its
own as integers or dictionary indexes, and `column.ints_at` only the rows at the places it is given, for a program that reads a
condition's column first and the others at the rows the condition kept. `meta.chunk` gives what a writer wrote of each column
of each row group: its least and its most integer, its nulls, and whether every page is of its dictionary, and `reader.longest`
the longest value of text it can hold; a program can pass over a row group with them. `docs/design.md` says how it is made,
what it refuses and the most memory it takes.

It is published as a store a module in `.cancho-vcs`, which a project depends on by commit:

```toml
[dependencies.reader]
git = "https://github.com/alpibrusl/cancho-parquet"
rev = "<commit>"
path = ".cancho-vcs/parquet.reader"   # or parquet.writer
```

After a change to `src`, `sh scripts/publish.sh` writes the stores again; CI runs it with `--check`.

## Tests

`python3 tests/judge.py build/pq2csv` has PyArrow and DuckDB write files of every type, encoding and codec above and holds each
cell to what PyArrow reads, then files that must be refused and files damaged at random, which must never stop the program
with a trap. `tests/mutants.py` breaks the reader on purpose to see that the judge notices.

The writer's are `cancho test tests/writer_test.cho src/*.cho --std` for what is a value of each type, the same with
`tests/smaller_test.cho` for Snappy, runs and dictionaries,
`sh tests/csv2pq.sh build/csv2pq build/pq2csv` for what the program answers, and `python3 tests/written.py build/csv2pq
build/pq2csv` for what PyArrow and DuckDB read in its files. `sh tests/writer_mutants.sh` breaks it on purpose.

Licence: EUPL-1.2 (`LICENSE`).
