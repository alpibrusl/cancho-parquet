# The reader's design

## 1. The modules

Each imports only the ones above it, and all but the last two are pure: bytes in, values out, no capability.

| module | what it does |
|---|---|
| `parquet.fault` | why something could not be read: a number, a tag for a program, a sentence for a person |
| `parquet.snappy` | Snappy's block format, decoded into room of the size the page says |
| `parquet.thrift` | Thrift's compact protocol, read only: the footer and the page headers |
| `parquet.runs` | the run-length and bit-packed hybrid: definition levels, dictionary indices, booleans |
| `parquet.text` | a value as text |
| `parquet.meta` | the footer as three tables of ints and one of names |
| `parquet.column` | one column, a page at a time, from an open file |
| `parquet.reader` | several columns as rows, 1,024 at a time |

`column` and `reader` borrow a file that is open and read it where the footer says (`file_read`); they cannot open one.
gzip is `std.flate`, CRC-32 is `std.crc`.

## 2. Decisions

- **A cell is text.** The first user is a tool whose engine takes a record's bytes and where each field is
  (cancho-table, `docs/readers.md`). `reader` gives that: one run of bytes for the batch, and three ints a cell.
- **A dictionary's values become text once**, when its page is read; a row then copies them.
- **Memory has a bound that the file cannot move.** A page is at most 256 MB and a footer 64 MB, as their own headers say it,
  refused before room is made for them. The pages and dictionaries of all the columns together are at most 1 GB, a
  dictionary counted as the text it becomes. A batch is at most 64 MB of text: it is made again with half the rows until it
  is, and a single row is at most 256 MB. The process can have more than twice that for a moment, when a buffer grows (2.3 GB
  is the most the judge has made it take, with a file of 254 KB made for it); a usual file takes a few MB. So a batch is never of two pages of a column. (Without the last bound a 938 KB
  file, one long value that every row points at, took 44 GB.)
- **Nothing in a file can trap the program.** Every length and offset is compared with what is left before it is used or added
  to anything. The judge changes bytes at random to try it.
- **A file is judged as it is read.** The footer is whole before a row is given; a damaged page is found when its turn comes,
  so `pq2csv` may have written rows by then, and its status says they are not all.

## 3. What is refused

| tag | when |
|---|---|
| `parquet.not-parquet` | it does not end in `PAR1` |
| `parquet.encrypted` | an encrypted footer or column |
| `parquet.damaged-footer` | the footer does not parse, or places a column outside the file |
| `parquet.other-file` | a column whose data is in another file |
| `parquet.nested-column` | a column inside a list or a map: it has not one value a row |
| `parquet.unsupported-type` | half floats, intervals, BSON, fixed-length bytes that are neither a decimal nor a UUID |
| `parquet.unsupported-codec` | zstd, Brotli, LZ4, LZO |
| `parquet.unsupported-encoding` | the delta encodings, byte-stream split, bit-packed levels |
| `parquet.damaged-page` `parquet.damaged-data` `parquet.checksum` | a page that does not parse, decode, or match its CRC |
| `parquet.too-large` | past a limit of section 2 |
| `parquet.bad-value` | a time past the end of its day |
| `parquet.read-failed` | the system could not read the file |

A refusal about a column stops only a read that asks for that column.

## 4. How values are written

- A float or a double is the shortest decimal that reads back to its bits: `0.1`, `100.0`, between 1e-4 and 1e16 without an
  exponent and past them as `1e16`; `NaN`, `inf`, `-inf`.
- A timestamp is `2026-01-02T03:04:05`, with 3, 6 or 9 digits of a second when they are not zero, and a `Z` if the file says it
  is adjusted to UTC. An INT96 has no such mark in the format, so it has no `Z`.
- Bytes with no type of their own are written as they are, as old writers leave text unmarked.
- A null struct's members are nulls, as a null member is: CSV has no way to tell them apart.
