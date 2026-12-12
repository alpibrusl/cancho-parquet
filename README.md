# cancho-parquet

A Parquet reader written in [cancho](https://github.com/alpibrusl/cancho), for programs that want a table's cells: no C, no
foreign code, and only `std` beneath it.

```sh
cancho build
build/pq2csv --schema sales.parquet              # its columns, their types, and which can be read
build/pq2csv --columns day,total sales.parquet   # those columns as CSV; no --columns is all of them
```

## What it reads

| | |
|---|---|
| columns | one value a row, null or not, inside structs too (`address.city`); a list or a map beside them does not stop the others |
| encodings | plain, dictionary, run-length |
| compression | Snappy, gzip, none |
| pages | versions 1 and 2, their checksums verified when they have them |
| types | booleans; integers of 8 to 64 bits, signed or not; floats and doubles; decimals to 76 digits; text and bytes; dates; times; timestamps in milli-, micro- and nanoseconds, and Spark's INT96; UUIDs |

That is what PyArrow, pandas and DuckDB write unless told otherwise. Anything else is refused by name
(`parquet.unsupported-codec: sales.parquet, column total: ...`), never guessed at.

Values are exact: integers and decimals digit for digit, a float as the shortest decimal that reads back to the same bits, a
timestamp in RFC 3339 with the digits it has. In CSV a null is an empty cell and an empty string is `""`.

Only the bytes of the columns asked for are read, a page at a time. On an Apple M-series Mac, a 94 MB file of 5 million rows and
seven columns becomes 412 MB of CSV in 1.9 s, in 8 MB of memory; two of its columns take 0.22 s.

## As a library

`src/reader.cho` gives a file's rows up to 1,024 at a time, each cell text, to a program that opened the file itself; the
library opens nothing. `docs/design.md` says how it is made, what it refuses and the most memory it takes.

It is published as a store a module in `.cancho-vcs`, which a project depends on by commit:

```toml
[dependencies.reader]
git = "https://github.com/alpibrusl/cancho-parquet"
rev = "<commit>"
path = ".cancho-vcs/parquet.reader"
```

After a change to `src`, `sh scripts/publish.sh` writes the stores again; CI runs it with `--check`.

## Tests

`python3 tests/judge.py build/pq2csv` has PyArrow and DuckDB write files of every type, encoding and codec above and holds each
cell to what PyArrow reads, then files that must be refused and files damaged at random, which must never stop the program
with a trap. `tests/mutants.py` breaks the reader on purpose to see that the judge notices.

Licence: EUPL-1.2 (`LICENSE`).
