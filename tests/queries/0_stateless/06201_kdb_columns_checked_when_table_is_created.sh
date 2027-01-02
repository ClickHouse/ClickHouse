#!/usr/bin/env bash

# A `KDB` table over a kdb+ table that exists is created with columns that the kdb+ table has, or with a part of them:
# a table with another column is not created. Only the names are compared. A table that is created before the kdb+ table
# has files, and a table that is attached, are not checked: their queries tell what is wrong.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR/db"

# The tables in one file, as kdb+ serializes them: a table, and a keyed table, which is a dictionary of two tables.
python3 - "$DIR/db" <<'EOF'
import os
import struct
import sys

root = sys.argv[1]

def longs(items):
    return b'\x07\x00' + struct.pack('<i', len(items)) + b''.join(struct.pack('<q', x) for x in items)

def symbols(names):
    return b'\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

def table(names, columns):
    return b'\x62\x00\x63' + symbols(names) + b'\x00\x00' + struct.pack('<i', len(columns)) + b''.join(columns)

def write(name, obj):
    with open(os.path.join(root, name), 'wb') as f:
        f.write(b'\xff\x01' + obj)

write('flat', table(['a', 'b'], [longs([1, 2]), longs([3, 4])]))
write('keyed', b'\x63' + table(['k'], [longs([1, 2])]) + table(['v'], [longs([5, 6])]))
EOF

# What the message tells about the column and about the columns that the kdb+ table has.
function message_of()
{
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "$1" 2>&1 | grep -o -m 1 'does not have the column.*' | sed "s/ *(NO_SUCH_COLUMN_IN_TABLE).*//"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A splayed table';
    INSERT INTO FUNCTION kdb('$DIR/db/t') SELECT number::Int64 AS x, toString(number) AS s FROM numbers(3);

    CREATE TABLE bad (y Int64) ENGINE = KDB('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    CREATE TABLE bad (x Int64, s String, y Int64) ENGINE = KDB('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    -- A column with a default or a materialized expression is a file as any other.
    CREATE TABLE bad (x Int64, y Int64 DEFAULT 1) ENGINE = KDB('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    CREATE TABLE bad (x Int64, y Int64 MATERIALIZED x + 1) ENGINE = KDB('$DIR/db/t'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    EXISTS TABLE bad;

    -- A part of the columns, in another order and with other types. A column with ALIAS is not a file.
    CREATE TABLE part (s String) ENGINE = KDB('$DIR/db/t');
    CREATE TABLE reordered (s Nullable(String), x Int32, y Int64 ALIAS x + 10) ENGINE = KDB('$DIR/db/t');
    SELECT * FROM part ORDER BY s;
    SELECT *, y FROM reordered ORDER BY x;
"
message_of "CREATE TABLE bad (x Int64, y Int64) ENGINE = KDB('$DIR/db/t')"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A partitioned table';
    CREATE TABLE p (date Date, x Int64, s LowCardinality(String)) ENGINE = KDB('$DIR/hdb', 'p') PARTITION BY date;
    INSERT INTO p VALUES ('2024-01-01', 1, 'a'), ('2024-01-02', 2, 'b');

    CREATE TABLE p_bad (date Date, y Int64) ENGINE = KDB('$DIR/hdb', 'p'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    -- The partitions of this table are dates.
    CREATE TABLE p_bad (month Date, x Int64) ENGINE = KDB('$DIR/hdb', 'p'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }

    -- The column of the partitions is not a file, and it is a column of the table.
    CREATE TABLE p_dates (date Date) ENGINE = KDB('$DIR/hdb', 'p');
    CREATE TABLE p_part (s String, date Date) ENGINE = KDB('$DIR/hdb', 'p');
    SELECT * FROM p_dates ORDER BY date;
    SELECT * FROM p_part ORDER BY date;
"
message_of "CREATE TABLE p_bad (date Date, x Int64, y Int64) ENGINE = KDB('$DIR/hdb', 'p')"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The latest partition tells the columns';
    -- A partition with other columns than the ones before it have.
    INSERT INTO FUNCTION kdb('$DIR/hdb/2024.01.03/p') SELECT 3::Int64 AS x, 30::Int64 AS extra;

    CREATE TABLE p_old (date Date, s String) ENGINE = KDB('$DIR/hdb', 'p'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    CREATE TABLE p_latest (date Date, x Int64, extra Int64) ENGINE = KDB('$DIR/hdb', 'p');
    SELECT date, x FROM p_latest ORDER BY date;
    SELECT extra FROM p_latest WHERE date = '2024-01-03';
    -- The partitions before it do not have the column, and it is found when they are read.
    SELECT sum(extra) FROM p_latest; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
"
message_of "CREATE TABLE p_old (date Date, s String) ENGINE = KDB('$DIR/hdb', 'p')"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table in one file';
    CREATE TABLE flat_bad (a Int64, c Int64) ENGINE = KDB('$DIR/db/flat'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    CREATE TABLE flat_part (b Int32) ENGINE = KDB('$DIR/db/flat');
    SELECT * FROM flat_part ORDER BY b;
    -- The columns of a keyed table are the columns of its keys and of its values.
    CREATE TABLE keyed_bad (k Int64, a Int64) ENGINE = KDB('$DIR/db/keyed'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    CREATE TABLE keyed (v Int64, k Int64) ENGINE = KDB('$DIR/db/keyed');
    SELECT * FROM keyed ORDER BY k;
"
message_of "CREATE TABLE keyed_bad (k Int64, a Int64) ENGINE = KDB('$DIR/db/keyed')"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table that is created before the files, and a table that is attached';
    CREATE TABLE later (x Int64, y Int64) ENGINE = KDB('$DIR/db/later');
    INSERT INTO FUNCTION kdb('$DIR/db/later') SELECT 1::Int64 AS x;
    SELECT x FROM later;
    SELECT y FROM later; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    DETACH TABLE later;
    ATTACH TABLE later;
    SELECT x FROM later;
    SELECT * FROM later; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE flat_part;
    DROP TABLE keyed;
    DROP TABLE later;
    DROP TABLE p;
    DROP TABLE p_dates;
    DROP TABLE p_latest;
    DROP TABLE p_part;
    DROP TABLE part;
    DROP TABLE reordered;
"

rm -rf "$DIR"
