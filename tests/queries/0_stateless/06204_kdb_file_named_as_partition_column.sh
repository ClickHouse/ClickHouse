#!/usr/bin/env bash

# The column of the partitions of a partitioned kdb+ table (`date`, `month`, `year`, `int`) is not a file: its values
# are the names of the directories. If the directory of the table in a partition lists a column with this name,
# that column is not a column of the table: the queries do not read its file, it does not tell the number of the rows,
# and its order is not used to skip rows. An `INSERT` into such a partition is refused, because it would not write
# to this file; a new partition is written without it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date
    SELECT toDate32('2024-01-01') + number % 2 AS date, number::Int64 AS x FROM numbers(6);

    -- A table with the column 'date' first: one row, another date, and the attribute of a sorted column on it.
    CREATE TABLE template (date Date32, x Int64) ENGINE = KDB('$DIR/template') ORDER BY date;
    INSERT INTO template VALUES ('1999-01-01', 0);
    -- And a table with nothing but this column.
    INSERT INTO FUNCTION kdb('$DIR/only') SELECT toDate32('1999-01-01') AS date;
"

# The latest partition gets the file and the list of the columns with it. The file of 'x' stays: it has three rows.
cp "$DIR/template/.d" "$DIR/db/2024.01.02/t/.d"
cp "$DIR/template/date" "$DIR/db/2024.01.02/t/date"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The file is not a column of the table';
    DESCRIBE kdb('$DIR/db', 't') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT count(), sum(x) FROM kdb('$DIR/db', 't');
    SELECT * FROM kdb('$DIR/db', 't') ORDER BY date, x;

    SELECT '--- The conditions are on the names of the directories';
    SELECT count(), sum(x) FROM kdb('$DIR/db', 't') WHERE date = '2024-01-02';
    SELECT count() FROM kdb('$DIR/db', 't') WHERE date = '1999-01-01';
    SELECT count(), sum(x) FROM kdb('$DIR/db', 't') WHERE date > '2024-01-01' AND x > 1;
    SELECT count(), sum(x) FROM kdb('$DIR/db', 't') PREWHERE date = '2024-01-02' WHERE x != 3;

    SELECT '--- A table with a list of columns';
    CREATE TABLE t (date Date32, x Int64) ENGINE = KDB('$DIR/db', 't');
    SELECT count(), sum(x) FROM t;
    SELECT date, count() FROM t GROUP BY date ORDER BY date;

    SELECT '--- The partition as a table of its own has the file';
    SELECT * FROM kdb('$DIR/db/2024.01.02/t');

    SELECT '--- An INSERT';
    INSERT INTO t VALUES ('2024-01-02', 100); -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date SELECT toDate32('2024-01-02') AS date, 100::Int64 AS x; -- { serverError BAD_ARGUMENTS }
    -- Another partition, and a new one.
    INSERT INTO t VALUES ('2024-01-01', 6), ('2024-01-03', 7);
    SELECT date, count(), sum(x) FROM t GROUP BY date ORDER BY date;
    DESCRIBE kdb('$DIR/db/2024.01.03/t') SETTINGS describe_compact_output = 1 FORMAT TSV;
"
# The message is printed up to its last words: what follows them depends on the way of the insert
# (an asynchronous insert adds the name of the step that waited for it).
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "INSERT INTO t VALUES ('2024-01-02', 100)" 2>&1 \
    | grep -o -m 1 "it has a file of the column .* than the other columns of the table"

# A partition whose table lists nothing but this column.
mkdir -p "$DIR/db/2024.01.04/t"
cp "$DIR/only/date" "$DIR/db/2024.01.04/t/date"
cp "$DIR/only/.d" "$DIR/db/2024.01.04/t/.d"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table in a partition with nothing but this column';
    SELECT count() FROM t; -- { serverError INCORRECT_DATA }
    SELECT x FROM t WHERE date = '2024-01-04'; -- { serverError INCORRECT_DATA }
    SELECT count(), sum(x) FROM t WHERE date < '2024-01-04';
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE t;
    DROP TABLE template;
"

rm -rf "$DIR"
