# The design

## 1. The modules

Each imports only the ones above it, and all but `column` and `reader` are pure: bytes in, values out, no capability.

| module | what it does |
|---|---|
| `parquet.fault` | why something could not be read: a number, a tag for a program, a sentence for a person |
| `parquet.snappy` | Snappy's block format, decoded into room of the size the page says, and encoded |
| `parquet.thrift` | Thrift's compact protocol, read only: the footer and the page headers |
| `parquet.emit` | Thrift's compact protocol, written |
| `parquet.runs` | the run-length and bit-packed hybrid: definition levels, dictionary indices, booleans |
| `parquet.text` | a value as text |
| `parquet.meta` | the footer as three tables of ints and one of names |
| `parquet.column` | one column, a page at a time, from an open file: as cells for `reader`, or on its own as integers |
| `parquet.reader` | several columns as rows, 1,024 at a time |
| `parquet.values` | text as a value of a type, or refused: `parquet.text` the other way |
| `parquet.dictionary` | a column's distinct values, and which of them each cell is, for the writer |
| `parquet.writer` | rows as a file's bytes (section 5) |

`column` and `reader` borrow a file that is open and read it where the footer says (`file_read`); they cannot open one.
gzip is `std.flate`, Zstandard `std.zstd` (cancho 0.1.3), CRC-32 is `std.crc`.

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

## 5. The writer

- **It writes forms that every reader has.** A reader must take what any writer does; a writer chooses. Version 1 pages, plain
  values or a dictionary, run-length levels, and Snappy, gzip, Zstandard or nothing. It writes no statistics: they would make a query
  faster and change no value.
- **A column has a dictionary in a row group where that is smaller**, and the choice is made with the whole group at hand: its
  distinct values, at most 1 MB of them, and the bits of each cell's place among them, against its plain values. So a chunk
  is all one or all the other, and no page is written twice. Booleans never have one. Compression is not part of the
  comparison, so a compressed column can now and then be larger for its dictionary.
- **Nobody can make the dictionary slow.** Its hash has no secret, so a CSV can be made of values that share one. A value that is
  not found in 1,000 steps ends the dictionary, and the column is plain.
- **Snappy finds what one pass finds**: the last place where each four bytes were, up to 64 KB back, with longer steps through
  what does not repeat. Any Snappy reader takes it.
- **It gives bytes and writes nothing.** `bytes` is what is to be written by now, and `taken` says it was. So the module needs no
  capability but the heap, and the same code fills a file, a socket or a test.
- **A cell is text, as it is for the reader, and is judged when it is given**, not when its page is made: the caller still knows
  the row. One that is refused was not added.
- **Nothing is rounded.** Digits past a decimal's scale or a time's microsecond are refused unless they are zeros, a number
  past its type's range is refused, and a double is the one nearest to its decimal, refused if that is infinite.
- **A row group is the rows of 16 MB of CSV** (`csv2pq`): those that end in the next 16 MB after the last group's. So it is
  the same with one thread or many, and a thread can make one. Within one, a row group is also written once its cells, and 8
  bytes for each, are 64 MB; a cell is at most 64 MB. The rows are held as plain values, one row after another, and gathered
  a column at a time. A range's rows held after 1, 2, 4 and 8 MB of it say how much room the whole range wants, and the
  writer makes that room then, an eighth more (`writer.expect`): the buffers would otherwise double as they grow, to the power
  of two over what they hold. One thread takes about 55 MB, and more only for a row that is long by itself.
- **The file has no footer until `finish`.** A program that stops half way has written something no reader accepts.
- A page is at most 1 MB of values unless one value is longer. A null and a boolean count as a byte, which bounds a page's rows
  at a million.
- An instant has the old annotation too (`TIMESTAMP_MICROS`), for old readers; a time with no zone has only the new one,
  because the old says it is an instant.

What a writer's caller can be told: `parquet.bad-column`, `parquet.bad-cell`, `parquet.null-cell`, `parquet.short-row` and
`parquet.too-large` (`src/fault.cho`).

## 6. Threads

### Writing

`csv2pq --threads N` reads the first line itself, then gives N ranges of the CSV at a time to N threads, each of which makes
its range's row groups, compressed, in a slot of its own; the program puts them in the file in order, moving their places
by where they land (`writer.part`, `writer.adopt`), and writes the footer.

- **A range is the rows that end in 16 MB of the file**, counted from the first line's end: the rows from where the last
  range ended to the first row end at or after the next 16 MB. A thread does not know where the last ended, so it begins
  after the first end of a line it finds, and the program takes its groups only if that is where the range before ended. A
  line end inside quotes is not: the thread's range is then read again, from the right place, in the next wave. So the
  file is the same for any N, one included.
- **A fault is said as one thread says it.** A thread does not write: it gives its complaint as data, with its line counted
  from its own start, and the program adds the lines of the ranges before. The first range that was taken and complains
  is the first fault in the file.
- **A slot is a quarter more than the most bytes a range's row groups have had so far**, and before any, 8 MB compressed and
  24 MB not. A range whose groups are more than its slot is read again in the next wave, in slots that fit it. A slot is at
  most 32 MB, twice a range, because values that are not compressed can be more than their CSV; a range whose groups are
  more than that, or are more than four, is made by the program itself. With Snappy a thread's slot is about 4 MB for
  16 MB of CSV, where it was 32 MB. That matters on macOS, whose `malloc` writes zeros into a block it hands out again:
  sixteen threads take 0.86 GB there where they took 1.25 GB. Linux's maps a large block afresh, so a slot nothing was
  written in took nothing, and a small one is reused: there they take 637 MB, where they took 585. Most of a thread's memory
  is its range's rows, held as plain values.

### Reading

`pq2csv --threads N` cuts the rows into ranges, each inside one row group, and gives N of them at a time to N threads. A
thread has its own heap and its own handle of the file, reads the footer for itself, and makes its range's CSV into a slot
of its own; the program writes the slots in the order of the ranges. The language gives a thread one reference and takes
one int back (`docs/parallelism.md` in cancho), so a thread cannot hand back a buffer it grew: it writes into the slot it was
lent, 16 MB, and says how much it wrote.

- **A range is about 8 MB of CSV**, measured on the longest rows of the ranges before it; the first ones are 65,536 rows. A
  range whose rows do not fit says how many did, and the next wave begins there. Ranges after it in the same wave are read
  again. A single row longer than a slot is written by the program itself, as one thread would.
- **A range that begins inside a row group** (`reader.open_at`) reads its columns' dictionaries, passes over every page whose
  rows are all before it by its header alone, and reads the one page it begins in without making text of the rows before.
  So many threads can share a row group of a million rows, which is PyArrow's.
- **A bare column** (`reader.open_bare`) is decoded as it is for text, but a value is the integer of its 4 or 8 bytes
  and makes no text: its cell is marked 2 and the integer is in `values`, at the cell's place over 3. A dictionary of such a
  column holds 8 bytes a word. A program that only adds or compares integers, as `table` does for a group, is spared writing
  them as digits and reading them back. A null is a null as before.
- **A double as its bits** (`reader.open_bare`, 3; `reader.bits_kind`, a DOUBLE) is a bare column whose integer is the
  double's 64 bits, for a program that adds doubles exactly from their bits. A NaN and an infinity of either sign are cells of
  text as before, as a program that refuses them reads them from their text. judge.py holds it through tests/bare.cho, which
  writes each double given so as the text `text.put_double` makes, the text it has when it is read as text.
- **A column with its indexes** (`reader.open_bare`, 2; a column of text or bytes) is made text as before, and each cell's
  place in `values` is the index of its word in the dictionary of its row group, or -1 for a null and for a page written
  plain (a writer may stop using a dictionary that grew too large). A batch is in one row group, so a program can count
  by index within a batch and look the text up once an index.
- **Some row groups alone** (`reader.open_bare_groups`) is `open_bare` with its first and last row group moved: each
  thread of a program can read row groups of its own with a `File` of its own, and a group past the file's last has no rows.
- **A column on its own** (`column.ints`, `column.ints_at`) is for a program that reads some columns before others: one
  that keeps the rows a condition holds of reads the condition's column first and the others at the rows it kept. It is
  put at a row group with `column.start` and at each page with `column.turn`, as `reader` puts it, and gives integers, no
  cells and no text: a bare column's values, or with `as_index` and for a column of text always, the index of each value's
  word in the row group's dictionary, which `column.word` and `column.word_int` look up; a null is `column.null_mark()`.
  A page with no nulls is one run of levels, passed over (`runs.skip_same`). `ints_at` passes over a page's rows and reads
  only those at the places it is given, each at its own bits in a packed run (`runs.gather`). What cannot be given so (a
  page of text written plain, an index of a page with no dictionary, `ints_at` of a page with a null) answers
  `column.whole()` before it reads anything, and the program reads that row group as cells. `tests/columns.sh` holds both
  to `open_bare`, column by column, over files of several row groups in each codec, and `smaller_test` holds `gather` and
  `skip_same` to `take`.
- **What a writer says of a row group** (`meta.chunk`, fields 4 to 9) is read from the footer and from nothing else: the
  least and the most value of an integer column (a signed one, an unsigned one of fewer than 64 bits, a decimal or date or
  time or timestamp stored as an integer) as `open_bare` gives them, when the writer wrote both, from the statistics or from
  the older fields an unsigned column cannot use; its nulls, or -1; its dictionary's offset; and 1 when the writer says every
  data page is of the dictionary. An unsigned column of 64 bits, a float and text have no least and most here: their order
  is not an integer's. `reader.longest` reads one page header, the dictionary's, and says no value of the chunk is longer than
  that page's data less 4 bytes; it says nothing (-1) of a column with a page written plain. The judge's `stated` checks both
  against PyArrow's tables, written with and without statistics.
- **The threads run in waves**, and the slots are written as each thread is joined: the deepest call of the recursion
  that starts them is the first range. A wave waits for its slowest thread; there is no queue between threads in the
  language, so nothing steals work.
- **The CSV is the same.** For a file with a damaged page the status and the line on standard error are the same as with
  one thread, but the rows before it may be fewer or more: a thread reads the pages of its range, not those before.
- **Memory** is the slots, 16 MB a thread, and each thread's reader. With one thread nothing of this runs.
