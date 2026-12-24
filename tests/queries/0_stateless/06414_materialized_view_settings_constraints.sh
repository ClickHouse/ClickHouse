#!/usr/bin/env bash

# The `SETTINGS` of a materialized view cannot get around the settings constraints of the user the view runs as.
# A value out of bounds is clamped, and the `INSERT` is not rejected because of it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER_MIN="user_min_${CLICKHOUSE_TEST_UNIQUE_NAME}"
USER_CONST="user_const_${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $USER_MIN, $USER_CONST;
    CREATE USER $USER_MIN SETTINGS max_partitions_per_insert_block = 100 MIN 4;
    CREATE USER $USER_CONST SETTINGS max_partitions_per_insert_block = 100 CONST;
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO $USER_MIN, $USER_CONST;
    CREATE TABLE src (x UInt64, p UInt8) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dst (x UInt64, p UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY x;
"

function insert_as()
{
    $CLICKHOUSE_CLIENT --user "$1" -q "INSERT INTO src SELECT number, number % 5 FROM numbers(10)" 2>&1 | grep -o -m1 "more than [0-9]*"
}

$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW mv TO dst AS SELECT x, p FROM src SETTINGS max_partitions_per_insert_block = 2"
echo "a minimum of 4"
insert_as "$USER_MIN"
echo "a constant"
insert_as "$USER_CONST"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM dst; DROP TABLE mv"

echo "a view that runs as its definer uses the constraints of the definer"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW mv TO dst DEFINER = $USER_MIN SQL SECURITY DEFINER AS SELECT x, p FROM src SETTINGS max_partitions_per_insert_block = 2"
insert_as "$USER_CONST"

# `SYNC`: a user cannot be dropped while a view still has it as the definer.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE mv SYNC;
    DROP TABLE src;
    DROP TABLE dst;
    DROP USER $USER_MIN, $USER_CONST;
"
