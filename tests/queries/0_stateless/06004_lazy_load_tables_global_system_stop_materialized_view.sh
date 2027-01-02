#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
# no-shared-merge-tree: the table engine is replaced.

# A global `SYSTEM STOP MERGES` by a user who has `SYSTEM MERGES` only on a materialized view must stop the merges
# of its inner table, which is deferred in a database with `lazy_load_tables`, until `SYSTEM START MERGES`.
# The global commands are run by a user who holds `SYSTEM MERGES` only on the view in the test database,
# so the test does not stop the merges of concurrently running tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
USER="user_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS \`$DB\` SYNC;
    DROP USER IF EXISTS \`$USER\`;
    CREATE USER \`$USER\` IDENTIFIED WITH no_password;
    CREATE DATABASE \`$DB\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`$DB\`.src (x UInt64) ENGINE = Null;
    CREATE MATERIALIZED VIEW \`$DB\`.mv ENGINE = MergeTree ORDER BY x SETTINGS merge_selector_algorithm = 'Manual' AS SELECT x FROM \`$DB\`.src;
    GRANT SYSTEM MERGES ON \`$DB\`.mv TO \`$USER\`;
    INSERT INTO \`$DB\`.src VALUES (1);
    INSERT INTO \`$DB\`.src VALUES (2);
    DETACH DATABASE \`$DB\` SYNC;
    ATTACH DATABASE \`$DB\`;
"

function parts()
{
    $CLICKHOUSE_CLIENT -q "SELECT '$1', count() FROM system.parts WHERE database = '$DB' AND active"
}

$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP MERGES"

# The inner table is loaded after the stop: the merges are stopped.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.mv FINAL" 2>&1 | grep -o -m1 'ABORTED'
parts stopped

$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM START MERGES"

$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.mv FINAL"
parts started

$CLICKHOUSE_CLIENT -q "DROP DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "DROP USER \`$USER\`"
