#!/usr/bin/env bash

# A splayed table in a database whose directory has the name of a partition is read with the lists of symbols of that database,
# a column of lists whose many first rows are empty is read with the kind that the later rows tell,
# and a `CREATE TABLE` with `PARTITION BY` is refused if the type of the column of the partitions cannot be inserted
# or the table has no columns besides it, if the table does not exist yet.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

echo "--- A database with the name of a partition"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/2024', 't') SELECT CAST('a', 'LowCardinality(String)') AS sym;
    SELECT sym FROM kdb('$DIR/2024/t');
    SELECT sym FROM kdb('$DIR/2024', 't');
"

echo "--- A table of a partitioned database by the path of its partition"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 'p') PARTITION BY date
    SELECT toDate32('2024-01-01') AS date, CAST('b', 'LowCardinality(String)') AS sym;
    SELECT sym FROM kdb('$DIR/db/2024.01.01/p');
"

echo "--- Empty lists in the first rows"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/lists', 't')
    SELECT if(number < 1000, emptyArrayInt64(), [toInt64(number)]) AS a, if(number < 1000, [emptyArrayInt64()], [[toInt64(number)]]) AS b
    FROM numbers(1001);
    SELECT count(), sum(length(a)), arrayStringConcat(groupArray(toString(a)), '') FROM kdb('$DIR/lists', 't') WHERE notEmpty(a);
    SELECT toTypeName(a), toTypeName(b) FROM kdb('$DIR/lists', 't') LIMIT 1;
    SELECT b FROM kdb('$DIR/lists', 't') WHERE notEmpty(b[1]);
"

echo "--- PARTITION BY that no INSERT can write"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE bad_type (date String, x Int64) ENGINE = KDB('$DIR/new', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad_year (year Float64, x Int64) ENGINE = KDB('$DIR/new', 't') PARTITION BY year; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE only_partition (date Date32) ENGINE = KDB('$DIR/new', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE only_partition_and_alias (date Date32, d Date32 ALIAS date) ENGINE = KDB('$DIR/new', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE good (date Date, x Int64) ENGINE = KDB('$DIR/new', 't') PARTITION BY date;
    INSERT INTO good VALUES ('2024-01-01', 1);
    SELECT date, x FROM good;
    -- A table that exists can be read with any type of the column of its partitions, and with only this column.
    CREATE TABLE read_as_string (date String, x Int64) ENGINE = KDB('$DIR/new', 't') PARTITION BY date;
    SELECT date, x FROM read_as_string;
    CREATE TABLE read_only_partition (date Date32) ENGINE = KDB('$DIR/new', 't') PARTITION BY date;
    SELECT date FROM read_only_partition;
    SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;
"

rm -rf "$DIR"
