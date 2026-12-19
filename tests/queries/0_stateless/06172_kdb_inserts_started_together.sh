#!/usr/bin/env bash

# Two inserts that start before either of them has written anything: what one of them writes is seen by the other one,
# so the second one is checked against the table and the database as they are when it writes, not as they were when it started.
# The inserts here are the two materialized views of one INSERT: both are prepared before the first row is written.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The first partitions of one table with different columns';
    CREATE TABLE full_table (date Date32, x Int64, y Int64) ENGINE = KDB('$DIR/columns', 't') PARTITION BY date;
    CREATE TABLE partial_table (date Date32, x Int64) ENGINE = KDB('$DIR/columns', 't') PARTITION BY date;
    CREATE TABLE source_of_columns (x Int64) ENGINE = Null;
    CREATE MATERIALIZED VIEW to_full TO full_table AS SELECT toDate32('2024-01-01') AS date, x, x * 10 AS y FROM source_of_columns;
    CREATE MATERIALIZED VIEW to_partial TO partial_table AS SELECT toDate32('2024-01-02') AS date, x FROM source_of_columns;

    -- One of the two is refused, whichever writes second.
    INSERT INTO source_of_columns SELECT 1 SETTINGS parallel_view_processing = 0; -- { serverError BAD_ARGUMENTS }
    -- The table has the rows of the other one and can be read.
    SELECT count(), sum(x) FROM kdb('$DIR/columns', 't');

    DROP VIEW to_full;
    DROP VIEW to_partial;
    DROP TABLE source_of_columns;
    DROP TABLE full_table;
    DROP TABLE partial_table;

    SELECT '--- The first tables of one database with different kinds of partitions';
    CREATE TABLE by_date (date Date32, x Int64) ENGINE = KDB('$DIR/kinds', 'by_date') PARTITION BY date;
    CREATE TABLE by_number (int Int64, x Int64) ENGINE = KDB('$DIR/kinds', 'by_number') PARTITION BY int;
    CREATE TABLE source_of_kinds (x Int64) ENGINE = Null;
    CREATE MATERIALIZED VIEW to_date TO by_date AS SELECT toDate32('2024-01-01') AS date, x FROM source_of_kinds;
    CREATE MATERIALIZED VIEW to_number TO by_number AS SELECT 5 AS int, x FROM source_of_kinds;

    INSERT INTO source_of_kinds SELECT 1 SETTINGS parallel_view_processing = 0; -- { serverError BAD_ARGUMENTS }

    DROP VIEW to_date;
    DROP VIEW to_number;
    DROP TABLE source_of_kinds;
    DROP TABLE by_date;
    DROP TABLE by_number;
"

# One partition of one of the tables, and nothing of the other one.
echo "Partitions in the database: $(($(ls -A "$DIR/kinds" | wc -l)))"
echo "Tables in the partition: $(($(ls -A "$DIR"/kinds/* | wc -l)))"

rm -rf "$DIR"
