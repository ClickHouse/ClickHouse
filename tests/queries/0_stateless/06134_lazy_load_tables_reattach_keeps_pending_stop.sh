#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting, and tables of `Replicated` databases are not reattached.
# no-shared-merge-tree: the table engine is replaced.

# A global `SYSTEM STOP MERGES` does not load the tables of a database with `lazy_load_tables`: such a table keeps
# the stopped action itself. `reattach_tables_before_query_execution_probability` must skip it like a table with
# an action lock, otherwise the reattached table would lose the stop and merge.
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
    INSERT INTO \`$DB\`.t VALUES (1);
    INSERT INTO \`$DB\`.t VALUES (2);
    DETACH DATABASE \`$DB\` SYNC;
    ATTACH DATABASE \`$DB\`;
"

$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP MERGES"
$CLICKHOUSE_CLIENT -q "SELECT 'stopped', name, is_loaded FROM system.tables WHERE database = '$DB' ORDER BY name"

$CLICKHOUSE_CLIENT -q "USE \`$DB\`; SELECT 1 SETTINGS reattach_tables_before_query_execution_probability = 1"

# The merges stay stopped.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.t FINAL" 2>&1 | grep -o -m1 'ABORTED'
$CLICKHOUSE_CLIENT -q "SELECT 'parts', count() FROM system.parts WHERE database = '$DB' AND table = 't' AND active"

$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM START MERGES"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.t FINAL"
$CLICKHOUSE_CLIENT -q "SELECT 'parts', count() FROM system.parts WHERE database = '$DB' AND table = 't' AND active"

$CLICKHOUSE_CLIENT -q "DROP DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "DROP USER \`$USER\`"
