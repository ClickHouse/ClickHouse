#!/usr/bin/env bash

# A `CREATE TABLE` query with the `KDB` engine and `PARTITION BY` is refused if no query could insert into the table,
# and the columns with expressions (`DEFAULT`, `MATERIALIZED`) are stored in the files as the other columns are.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

function list_files()
{
    (cd "$1" && find . -mindepth 1 | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/')
}

echo "--- PARTITION BY that the table cannot have"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    -- A partitioned table is a table of a database: the directory of the database and the name of the table.
    CREATE TABLE no_name (date Date32, x Int64) ENGINE = KDB('$DIR/alone') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    -- The column of the partitions is a column that the table stores.
    CREATE TABLE no_column (x Int64, y Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE other_column (month Date32, x Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE alias_column (d Date32, x Int64, date Date32 ALIAS d) ENGINE = KDB('$DIR/db', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    SELECT count() FROM system.tables WHERE database = currentDatabase();
"
list_files "$DIR"

echo "--- Columns with expressions in a partitioned table"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE trades
    (
        time DateTime('UTC'),
        x Int64,
        d Int64 DEFAULT 7,
        twice Int64 MATERIALIZED x * 2,
        plus Int64 ALIAS x + 1,
        date Date32 MATERIALIZED toDate32(time)
    ) ENGINE = KDB('$DIR/db', 'trades') PARTITION BY date;

    INSERT INTO trades (time, x) VALUES ('2024-01-01 10:00:00', 1), ('2024-01-02 11:00:00', 2);
    INSERT INTO trades (time, x, d) VALUES ('2024-01-02 12:00:00', 3, 8), ('2024-01-03 13:00:00', 4, 9);
    SELECT date, time, x, d, twice, plus FROM trades ORDER BY x;
    SELECT count(), sum(twice) FROM trades WHERE date = '2024-01-02';

    -- The files have the columns that are stored: this is what kdb+ reads.
    DESCRIBE kdb('$DIR/db', 'trades') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT date, x, d, twice FROM kdb('$DIR/db', 'trades') ORDER BY x;
"
list_files "$DIR/db"

echo "--- Columns with expressions in a splayed table"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE splayed (x Int64, twice Int64 MATERIALIZED x * 2, plus Int64 ALIAS x + 1) ENGINE = KDB('$DIR/splayed');
    INSERT INTO splayed VALUES (1), (2);
    INSERT INTO splayed VALUES (3);
    SELECT x, twice, plus FROM splayed ORDER BY x;
    SELECT x, twice FROM kdb('$DIR/splayed') ORDER BY x;
"
list_files "$DIR/splayed"

echo "--- Tables over a table that exists"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    -- The columns are found in the files, with the column of the partitions.
    CREATE TABLE found ENGINE = KDB('$DIR/db', 'trades') PARTITION BY date;
    SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'found' ORDER BY position LIMIT 1;
    SELECT count(), sum(x) FROM found;
    -- The partitions that are found are not the ones that the query tells.
    CREATE TABLE other_kind ENGINE = KDB('$DIR/db', 'trades') PARTITION BY month; -- { serverError BAD_ARGUMENTS }
    -- Without PARTITION BY, a table can list any columns of the table: it is for reading.
    CREATE TABLE subset (x Int64) ENGINE = KDB('$DIR/db', 'trades');
    SELECT count(), sum(x) FROM subset;

    SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;
    DROP TABLE trades;
    DROP TABLE splayed;
    DROP TABLE found;
    DROP TABLE subset;
"

rm -rf "$DIR"
