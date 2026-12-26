#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# `SYSTEM STOP MERGES` on an `Alias` loads the deferred target of the alias to take the lock from it. A user with
# the right on the alias but not on its target must get `ACCESS_DENIED` before the target is loaded, and also
# when the target is already loaded.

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
    CREATE TABLE \`$DB\`.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE \`$DB\`.a ENGINE = Alias(\`$DB\`, t);
    CREATE USER \`$USER\` IDENTIFIED WITH no_password;
    GRANT SYSTEM MERGES ON \`$DB\`.a TO \`$USER\`;
"

$CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE \`$DB\`"

echo "without the right on the target"
$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP MERGES \`$DB\`.a" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$CLICKHOUSE_CLIENT -q "SELECT name, is_loaded FROM system.tables WHERE database = '$DB' AND name = 't'"

echo "with the right on the target"
$CLICKHOUSE_CLIENT -q "GRANT SYSTEM MERGES ON \`$DB\`.t TO \`$USER\`"
$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP MERGES \`$DB\`.a"
$CLICKHOUSE_CLIENT -q "SELECT name, is_loaded FROM system.tables WHERE database = '$DB' AND name = 't'"
$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM START MERGES \`$DB\`.a"

echo "loaded target without the right on it"
$CLICKHOUSE_CLIENT -q "REVOKE SYSTEM MERGES ON \`$DB\`.t FROM \`$USER\`"
$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP MERGES \`$DB\`.a" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM START MERGES \`$DB\`.a" 2>&1 | grep -o -m1 'ACCESS_DENIED'
