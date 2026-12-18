#!/usr/bin/env bash
# Tags: atomic-database

# A streaming read of a `Memory` table applies the row policy before it converts the other columns of a stored block
# to the types at the start of the query: after `ALTER TABLE ... MODIFY COLUMN`, the conversion of a value of a row that
# the policy hides fails, and its exception must not disclose the value.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

user="user_${CLICKHOUSE_DATABASE}"
policy="policy_${CLICKHOUSE_DATABASE}"

for compress in 0 1
do
    echo "--- compress = $compress"
    $STREAMING_CLIENT -q "
        DROP TABLE IF EXISTS m;
        CREATE TABLE m (k UInt64, v String) ENGINE = Memory SETTINGS compress = $compress;
        INSERT INTO m VALUES (1, '1');
        INSERT INTO m VALUES (2, 'secret');
        INSERT INTO m VALUES (1, '3'), (2, 'hidden');
        ALTER TABLE m MODIFY COLUMN v UInt64;
    "

    # Without the policy, the conversion fails.
    $STREAMING_CLIENT -q "SELECT k, v FROM m STREAM BOUNDED" 2>&1 | grep -o -m1 'CANNOT_PARSE_TEXT'

    $STREAMING_CLIENT -q "
        DROP USER IF EXISTS $user;
        CREATE USER $user;
        GRANT SELECT ON ${CLICKHOUSE_DATABASE}.m TO $user;
        CREATE ROW POLICY $policy ON ${CLICKHOUSE_DATABASE}.m USING k = 1 TO $user;
    "

    $STREAMING_CLIENT --user "$user" -q "SELECT k, v FROM ${CLICKHOUSE_DATABASE}.m STREAM BOUNDED ORDER BY v"
    $STREAMING_CLIENT --user "$user" -q "SELECT v FROM ${CLICKHOUSE_DATABASE}.m STREAM BOUNDED ORDER BY v"
    $STREAMING_CLIENT --user "$user" -q "SELECT k, v FROM ${CLICKHOUSE_DATABASE}.m STREAM BOUNDED PREWHERE v > 0 ORDER BY v"
    $STREAMING_CLIENT --user "$user" -q "SELECT count() FROM ${CLICKHOUSE_DATABASE}.m STREAM BOUNDED"
    # An unbounded stream finishes after the rows that `LIMIT` needs; the block with only hidden rows is skipped.
    $STREAMING_CLIENT --user "$user" -q "SELECT k, v FROM ${CLICKHOUSE_DATABASE}.m STREAM LIMIT 2"

    $STREAMING_CLIENT -q "DROP ROW POLICY $policy ON ${CLICKHOUSE_DATABASE}.m; DROP USER $user; DROP TABLE m"
done
