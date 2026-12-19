#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
# no-shared-merge-tree: the table engine is replaced.

# A global `SYSTEM STOP MERGES` reaches the target of an `Alias` through the alias, loaded or not. A user who holds
# `SYSTEM MERGES` on the alias but not on its target must not stop the merges of the target this way, as with
# `SYSTEM STOP MERGES` addressed to the alias. With the right on the target, the merges are stopped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
USER="user_${CLICKHOUSE_DATABASE}"

cleanup() {
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS \`$DB\` SYNC" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS \`$USER\`" 2>/dev/null
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -m -q "
    CREATE DATABASE \`$DB\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`$DB\`.t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS merge_selector_algorithm = 'Manual';
    CREATE TABLE \`$DB\`.a ENGINE = Alias(\`$DB\`, t);
    INSERT INTO \`$DB\`.t VALUES (1);
    INSERT INTO \`$DB\`.t VALUES (2);
    CREATE USER \`$USER\` IDENTIFIED WITH no_password;
    GRANT SYSTEM MERGES ON \`$DB\`.a TO \`$USER\`;
    DETACH DATABASE \`$DB\` SYNC;
    ATTACH DATABASE \`$DB\`;
"

function parts()
{
    $CLICKHOUSE_CLIENT -q "SELECT '$1', count() FROM system.parts WHERE database = '$DB' AND table = 't' AND active"
}

echo "without the right on the target"
$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP MERGES"
$CLICKHOUSE_CLIENT -q "SELECT name, is_loaded FROM system.tables WHERE database = '$DB' AND name = 't'"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.t FINAL"
parts merged
$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM START MERGES"

echo "with the right on the target"
$CLICKHOUSE_CLIENT -q "INSERT INTO \`$DB\`.t VALUES (3)"
$CLICKHOUSE_CLIENT -q "GRANT SYSTEM MERGES ON \`$DB\`.t TO \`$USER\`"
$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP MERGES"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.t FINAL" 2>&1 | grep -o -m1 'ABORTED'
parts stopped
$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM START MERGES"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.t FINAL"
parts started
