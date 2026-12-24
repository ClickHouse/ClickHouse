#!/usr/bin/env bash
# An asynchronous insert into a `Merge` table that writes into an `Alias` (or into an `Alias` directly)
# must be refused before it is queued when the user has no `INSERT` grant on the target of the alias,
# even if they can see the target. Otherwise the insert reports success and the background flush drops the data.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER_NAME="u_06050_$CLICKHOUSE_DATABASE"

$CLICKHOUSE_CLIENT --multiquery -q "
    CREATE TABLE dst (a UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE alias_dst ENGINE = Alias(currentDatabase(), 'dst');
    CREATE TABLE merge_dst (a UInt64) ENGINE = Merge(currentDatabase(), '^alias_dst$', alias_dst);
    DROP USER IF EXISTS $USER_NAME;
    CREATE USER $USER_NAME IDENTIFIED WITH plaintext_password BY 'pw';
    GRANT INSERT ON $CLICKHOUSE_DATABASE.merge_dst TO $USER_NAME;
    GRANT INSERT ON $CLICKHOUSE_DATABASE.alias_dst TO $USER_NAME;
    GRANT SELECT ON $CLICKHOUSE_DATABASE.dst TO $USER_NAME;
"

USER_CLIENT="$CLICKHOUSE_CLIENT --user $USER_NAME --password pw --async_insert 1 --wait_for_async_insert 0"
# The successful inserts wait for their flush: `SYSTEM FLUSH ASYNC INSERT QUEUE` for a list of tables does not wait
# for a batch that a background flush has already taken from the queue.
USER_CLIENT_WAIT="$CLICKHOUSE_CLIENT --user $USER_NAME --password pw --async_insert 1 --wait_for_async_insert 1"

echo "--- no grant on the target of the alias"
$USER_CLIENT -q "INSERT INTO merge_dst VALUES (1)" 2>&1 | grep -c -m1 "ACCESS_DENIED"
$USER_CLIENT -q "INSERT INTO alias_dst VALUES (2)" 2>&1 | grep -c -m1 "ACCESS_DENIED"

echo "--- with the grant on the target of the alias"
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON $CLICKHOUSE_DATABASE.dst TO $USER_NAME"
$USER_CLIENT_WAIT -q "INSERT INTO merge_dst VALUES (3)"
$USER_CLIENT_WAIT -q "INSERT INTO alias_dst VALUES (4)"

$CLICKHOUSE_CLIENT -q "SELECT a FROM dst ORDER BY a"

$CLICKHOUSE_CLIENT -q "DROP USER $USER_NAME"
