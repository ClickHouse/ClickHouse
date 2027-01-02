#!/usr/bin/env bash

# The values of the partitions by number (`int`) of a kdb+ table are of the type `long` of kdb+, so the name of a partition
# is any number of `Int64` that is not negative, also one that does not fit into 32 bits. The queries read such partitions
# and choose them by the conditions, and an `INSERT` creates them and appends to them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

echo "--- A partition with a number that does not fit into 32 bits is read"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE t (int Int64, x Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY int;
    INSERT INTO t VALUES (5, 1);
"
mv "$DIR/db/5" "$DIR/db/100000000000"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT int, x, toTypeName(int) FROM kdb('$DIR/db', 't');
    SELECT count() FROM t;
"

echo "--- An INSERT creates such partitions and appends to them"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY int
        SELECT arrayJoin([7, 2147483647, 2147483648, 4294967301, 100000000000, 9223372036854775807]) AS int, 10::Int64 AS x;
    INSERT INTO t VALUES (100000000000, 100), (9223372036854775807, 1000);
    SELECT int, count(), sum(x) FROM t GROUP BY int ORDER BY int;
"
ls "$DIR/db" | LC_ALL=C sort

# The partition `7` cannot be read, so a query succeeds only if it does not read this partition.
echo -n "garbage" > "$DIR/db/7/t/x"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The conditions choose the partitions';
    SELECT int, sum(x) FROM t WHERE int = 100000000000 GROUP BY int;
    SELECT count(), sum(x) FROM t WHERE int > 2147483647;
    SELECT int, sum(x) FROM t WHERE int IN (2147483648, 4294967301, 9223372036854775807) GROUP BY int ORDER BY int;
    SELECT count() FROM t WHERE int = 5;
    SELECT sum(x) FROM t WHERE int < 100000000000; -- { serverError INCORRECT_DATA }

    SELECT '--- A number that is not a partition is not inserted';
    INSERT INTO t VALUES (-1, 1); -- { serverError BAD_ARGUMENTS }
    INSERT INTO t VALUES (-9223372036854775808, 1); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE unsigned (int UInt64, x Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY int;
    INSERT INTO unsigned VALUES (9223372036854775808, 1); -- { serverError CANNOT_CONVERT_TYPE }
    SELECT max(int), toTypeName(max(int)), count() FROM unsigned WHERE int != 7;
"

echo "--- A name of digits that is not a number of the partitions is not a partition"
# The first one is above the largest number, the second one is longer than any number, and the third one has a leading zero.
mkdir -p "$DIR/db/9223372036854775808/t" "$DIR/db/99999999999999999999/t" "$DIR/db/0100000000000/t"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT count(), uniqExact(int), max(int) FROM t WHERE int != 7;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE t;
    DROP TABLE unsigned;
"

rm -rf "$DIR"
