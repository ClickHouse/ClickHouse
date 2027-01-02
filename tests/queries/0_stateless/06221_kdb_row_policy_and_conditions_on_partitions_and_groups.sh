#!/usr/bin/env bash

# The conditions of a query are not calculated for the rows that a row policy hides. A partition of a kdb+ table, and a group
# of a column with the attribute `p#`, can have only such rows, and the partitions and the groups are chosen by the conditions
# of the query before the rows are read. With a row policy they are chosen by the analysis of the conditions, as for a `MergeTree`
# table, and not by calculating the conditions for their values: a condition that fails for a value, as `throwIf` does,
# would tell that the table has rows with this value.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# A table whose first column has two groups of 20000 rows with the attribute p# (3): the values 11 and 42.
# The rows of the first group are visible, and the rows of the second one are not.
python3 - "$DIR" <<'PYEOF'
import os
import struct
import sys

root = sys.argv[1]
ROWS = 20000

def write(path, data):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(data)

def longs(items):
    return struct.pack('<%dq' % len(items), *items)

def names_of_columns(names):
    return b'\xff\x01\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

# A file of a column of longs: the type, the attribute and the number of rows in 16 bytes, then the values.
def column(items, attribute=0):
    return b'\xfe\x20' + bytes([7, attribute]) + b'\0\0\0\0' + struct.pack('<q', len(items)) + longs(items)

# What kdb+ writes after the values of a column with the attribute p#: the values of the groups as a list with the attribute u#,
# the hash table of that list, and, at the end of the file, a list of longs: the first row of every group and the number of the rows.
def parted_index(values, starts):
    return bytes([0, 0, 7, 2, 0, 0, 0, 0]) + struct.pack('<q', len(values)) + longs(values) \
        + b'\x5a' * 96 \
        + bytes([0, 0, 7, 0, 0, 0, 0, 0]) + struct.pack('<q', len(starts)) + longs(starts)

for table in ('groups', 'open_groups'):
    write(table + '/.d', names_of_columns(['k', 'visible', 'x']))
    write(table + '/k', column([11] * ROWS + [42] * ROWS, attribute=3) + parted_index([11, 42], [0, ROWS, 2 * ROWS]))
    write(table + '/visible', column([1] * ROWS + [0] * ROWS))
    write(table + '/x', column(list(range(2 * ROWS))))
PYEOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Partitions';
    CREATE TABLE days (date Date32, visible UInt8, x Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY date;
    INSERT INTO days SELECT toDate32('2024-01-01') + intDiv(number, 20000), number < 20000, number FROM numbers(40000);
    CREATE ROW POLICY visible ON days USING visible = 1 TO ALL;
    SELECT count() FROM days;
    SELECT count() FROM days WHERE throwIf(date = '2024-01-02') = 0;
    SELECT count() FROM days PREWHERE throwIf(date = '2024-01-02') = 0;
    SELECT count() FROM days WHERE intDiv(1, toInt32(date) - toInt32(toDate32('2024-01-02'))) != 7;
    SELECT count() FROM days WHERE date = '2024-01-02';
    -- The partitions are still chosen by the conditions: the rows of the other one are not read.
    SELECT count(), sum(x) FROM days WHERE date = '2024-01-01' SETTINGS max_rows_to_read = 20000;
    SELECT count() FROM days WHERE date IN ('2024-01-01', '2023-01-01') AND x >= 19990 SETTINGS max_rows_to_read = 20000;
    SELECT count() FROM days WHERE toYear(date) = 2023 SETTINGS max_rows_to_read = 1;
    -- A condition that fails for a row that is visible fails.
    SELECT count() FROM days WHERE throwIf(date = '2024-01-01') = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

    SELECT '--- Groups of p#';
    CREATE TABLE groups (k Int64, visible UInt8, x Int64) ENGINE = KDB('$DIR/groups');
    CREATE ROW POLICY visible ON groups USING visible = 1 TO ALL;
    SELECT count() FROM groups;
    SELECT count() FROM groups WHERE throwIf(k = 42) = 0 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM groups WHERE throwIf(k = 42) = 0 SETTINGS use_kdb_sort_order = 0;
    SELECT count() FROM groups PREWHERE throwIf(k = 42) = 0 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM groups PREWHERE throwIf(k = 42) = 0 SETTINGS use_kdb_sort_order = 0;
    SELECT count() FROM groups WHERE intDiv(1, k - 42) != 7 SETTINGS use_kdb_sort_order = 1;
    SELECT count() FROM groups WHERE k = 42;
    -- The groups are still chosen by the conditions: the rows of the other one are not read.
    SELECT count(), sum(x) FROM groups WHERE k = 11 SETTINGS max_rows_to_read = 20000;
    SELECT count() FROM groups WHERE k IN (11, 12) AND x >= 19990 SETTINGS max_rows_to_read = 20000;
    SELECT count() FROM groups WHERE k > 42 SETTINGS max_rows_to_read = 1;
    SELECT count() FROM groups WHERE throwIf(k = 11) = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

    SELECT '--- Without a row policy the conditions are calculated for the values of the groups';
    CREATE TABLE open_groups (k Int64, visible UInt8, x Int64) ENGINE = KDB('$DIR/open_groups');
    SELECT count() FROM open_groups WHERE throwIf(k = 42) = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
    SELECT count(), sum(x) FROM open_groups WHERE k = 11 SETTINGS max_rows_to_read = 20000;
    SELECT count() FROM open_groups WHERE k % 2 = 1 SETTINGS max_rows_to_read = 20000;

    DROP ROW POLICY visible ON days;
    DROP ROW POLICY visible ON groups;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE days;
    DROP TABLE groups;
    DROP TABLE open_groups;
"

rm -rf "$DIR"
