#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
# no-shared-merge-tree: the table engine is replaced.

# A global `SYSTEM STOP MERGES` does not load the tables of a database with `lazy_load_tables`, but the merges
# of such a table must stay stopped when it is loaded later, until `SYSTEM START MERGES`.
# The global commands are run by a user who holds `SYSTEM MERGES` only on the test database: the tables of
# other databases are skipped, so the test does not stop the merges of concurrently running tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
USER="user_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS \`$DB\` SYNC;
    DROP USER IF EXISTS \`$USER\`;
    CREATE USER \`$USER\` IDENTIFIED WITH no_password;
    GRANT SYSTEM MERGES ON \`$DB\`.* TO \`$USER\`;
    CREATE DATABASE \`$DB\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`$DB\`.t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS merge_selector_algorithm = 'Manual';
    CREATE TABLE \`$DB\`.u (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS merge_selector_algorithm = 'Manual';
    INSERT INTO \`$DB\`.t VALUES (1);
    INSERT INTO \`$DB\`.t VALUES (2);
    INSERT INTO \`$DB\`.u VALUES (1);
    INSERT INTO \`$DB\`.u VALUES (2);
    DETACH DATABASE \`$DB\` SYNC;
    ATTACH DATABASE \`$DB\`;
"

function is_loaded()
{
    $CLICKHOUSE_CLIENT -q "SELECT '$1', name, is_loaded FROM system.tables WHERE database = '$DB' ORDER BY name"
}

function parts()
{
    $CLICKHOUSE_CLIENT -q "SELECT 'parts', table, count() FROM system.parts WHERE database = '$DB' AND active GROUP BY table ORDER BY table"
}

$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP MERGES"
is_loaded stopped

# Loaded after the stop: the merges are stopped.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.t FINAL" 2>&1 | grep -o -m1 'ABORTED'
parts

$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM START MERGES"
is_loaded started

# One loaded while stopped and one not loaded at all: both merge after the start.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.t FINAL"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.u FINAL"
parts

$CLICKHOUSE_CLIENT -q "DROP DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "DROP USER \`$USER\`"
