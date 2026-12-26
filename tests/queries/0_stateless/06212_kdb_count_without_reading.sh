#!/usr/bin/env bash

# `count()` over a whole table of kdb+ reads no column: the file of the first column of the table tells the number
# of the rows, in every partition, and it is the number that a query that reads the table takes for its rows.
# A query that takes no column in another way reads the column of the partitions, which is no file, if the table has it.
# What a query reads is seen with `max_rows_to_read` and `max_bytes_to_read`: the query fails if it reads more.
# The test runner gives `optimize_trivial_count_query` a random value, so every query that counts the rows sets it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# A table in one file, as kdb+ serializes it: a column `x` of 3000 numbers.
python3 - "$DIR" <<'EOF'
import os
import struct
import sys

rows = 3000
column = bytes([7, 0]) + struct.pack('<i', rows) + struct.pack('<%dq' % rows, *range(rows))
names = b'\x0b\x00' + struct.pack('<i', 1) + b'x\0'
columns = b'\x00\x00' + struct.pack('<i', 1) + column
with open(os.path.join(sys.argv[1], 'flat'), 'wb') as f:
    f.write(b'\xff\x01' + b'\x62\x00\x63' + names + columns)
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    -- The column ex is a char of kdb+: its type is smaller than the type of the column of the partitions.
    CREATE TABLE quote (date Date32, sym LowCardinality(String), bid Float64, ex FixedString(1)) ENGINE = KDB('$DIR/db', 'quote') PARTITION BY date;
    INSERT INTO quote SELECT toDate32('2024-01-02') + number % 3, 'S' || toString(number % 7), number, 'N' FROM numbers(30000);
    INSERT INTO FUNCTION kdb('$DIR/splayed') SELECT number AS id, toString(number) AS s FROM numbers(20000);
    INSERT INTO FUNCTION kdb('$DIR/compressed', SETTINGS compression_method = 'lz4') SELECT number AS id, toString(number) AS s FROM numbers(20000);
    CREATE TABLE splayed (id Int64, s String) ENGINE = KDB('$DIR/splayed');
    CREATE TABLE no_files (id Int64) ENGINE = KDB('$DIR/no_files');

    SELECT '--- A partitioned table: the rows are counted without being read';
    SELECT count() FROM quote SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;
    SELECT count(*) FROM quote SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;
    SELECT count(1) FROM quote SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;
    SELECT count() FROM kdb('$DIR/db', 'quote') SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;

    SELECT '--- The same number is counted by the queries that read the rows';
    SELECT count() FROM quote SETTINGS optimize_trivial_count_query = 0;
    SELECT count() FROM quote SETTINGS optimize_trivial_count_query = 0, max_rows_to_read = 1; -- { serverError TOO_MANY_ROWS }
    SELECT count() FROM quote WHERE NOT ignore(ex) SETTINGS optimize_trivial_count_query = 1;
    SELECT count() FROM quote WHERE NOT ignore(ex) SETTINGS optimize_trivial_count_query = 1, max_bytes_to_read = 1; -- { serverError TOO_MANY_BYTES }

    SELECT '--- The column of the partitions is not a file: the rows of the partitions are counted without a file of a column';
    SELECT date, count() FROM quote GROUP BY date ORDER BY date SETTINGS max_bytes_to_read = 1;
    SELECT count() FROM quote WHERE date > '2024-01-02' SETTINGS max_bytes_to_read = 1;

    SELECT '--- A query that takes no column reads the column of the partitions to count the rows';
    SELECT count() FROM quote SETTINGS optimize_trivial_count_query = 0, max_bytes_to_read = 1;
    SELECT count() FROM kdb('$DIR/db', 'quote') SETTINGS optimize_trivial_count_query = 0, max_bytes_to_read = 1;
    -- The sizes that choose the column are not the sizes of the columns of the table.
    SELECT name, data_compressed_bytes, data_uncompressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = 'quote' ORDER BY name;

    SELECT '--- The rows of the next inserts are counted';
    INSERT INTO quote VALUES ('2024-01-02', 'S0', 1, 'N'), ('2024-02-01', 'S0', 2, 'N');
    SELECT count() FROM quote SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;
    SELECT count() FROM quote SETTINGS optimize_trivial_count_query = 0;

    SELECT '--- A table in one directory, a compressed table, a table that has no files yet';
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;
    SELECT count() FROM kdb('$DIR/splayed') SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 0, max_rows_to_read = 1; -- { serverError TOO_MANY_ROWS }
    -- Such a table has no column that is not a file: a query that takes no column reads one of them.
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 0, max_bytes_to_read = 1; -- { serverError TOO_MANY_BYTES }
    SELECT count() FROM kdb('$DIR/compressed') SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;
    -- The rows of a table that has no files yet are not counted, as they are not read.
    SELECT count() FROM no_files SETTINGS optimize_trivial_count_query = 1; -- { serverError FILE_DOESNT_EXIST }
    SELECT count() FROM no_files SETTINGS optimize_trivial_count_query = 0; -- { serverError FILE_DOESNT_EXIST }

    SELECT '--- A table in one file is loaded to count its rows';
    SELECT count() FROM kdb('$DIR/flat') SETTINGS optimize_trivial_count_query = 1;
    SELECT count() FROM kdb('$DIR/flat') SETTINGS optimize_trivial_count_query = 0;
    SELECT count() FROM kdb('$DIR/flat') SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1; -- { serverError TOO_MANY_ROWS }

    SELECT '--- The filter of a row policy is calculated for the rows, so they are read';
    CREATE ROW POLICY even ON splayed USING id % 2 = 0 TO ALL;
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 1;
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1; -- { serverError TOO_MANY_ROWS }
    DROP ROW POLICY even ON splayed;
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;
"

# The files of `ex` are removed: it is the column of the smallest type, which was read to count the rows,
# and a query that reads it fails now.
rm "$DIR"/db/*/quote/ex

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The rows are counted without the files of the column that was read for it';
    SELECT count() FROM quote SETTINGS optimize_trivial_count_query = 1;
    SELECT count() FROM quote SETTINGS optimize_trivial_count_query = 0;
    SELECT count(), 'constant' FROM quote WHERE rand() >= 0 SETTINGS optimize_trivial_count_query = 1;
    SELECT count() FROM quote WHERE NOT ignore(ex); -- { serverError FILE_DOESNT_EXIST }
"

# The first column gets the rows of an `INSERT` last. With its file as it was before the `INSERT`, the other column
# has more rows: it is what an `INSERT` that was stopped in the middle leaves.
cp "$DIR/splayed/id" "$DIR/id_before"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "INSERT INTO splayed SELECT number, 'new' FROM numbers(5)"
cp "$DIR/id_before" "$DIR/splayed/id"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A column after the first one has more rows: the first column tells the number of the rows';
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 1, max_rows_to_read = 1;
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 0;
    SELECT count() FROM splayed WHERE NOT ignore(s) SETTINGS optimize_trivial_count_query = 1;
"

rm "$DIR/splayed/id"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Without the file of the first column the rows are not counted, read or not';
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 1; -- { serverError FILE_DOESNT_EXIST }
    SELECT count() FROM splayed SETTINGS optimize_trivial_count_query = 0; -- { serverError FILE_DOESNT_EXIST }
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE no_files;
    DROP TABLE quote;
    DROP TABLE splayed;
"

rm -rf "$DIR"
