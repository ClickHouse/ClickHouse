#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# An `Alias` asks the tables of its chain for engine facts and metadata before its read or write checks the rights on
# each of them. A user who may not access every table of the chain must get `ACCESS_DENIED` before the last table of
# the chain is loaded, and before an error about a missing table of a broken chain.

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

# `a` is created before `b` exists, so `a -> b -> t` is a chain of two aliases.
$CLICKHOUSE_CLIENT -m -q "
    CREATE DATABASE \`$DB\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`$DB\`.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO \`$DB\`.t VALUES (1);
    CREATE TABLE \`$DB\`.a ENGINE = Alias(\`$DB\`, b);
    CREATE TABLE \`$DB\`.b ENGINE = Alias(\`$DB\`, t);
    CREATE TABLE \`$DB\`.broken ENGINE = Alias(\`$DB\`, missing);
    CREATE USER \`$USER\` IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT ON \`$DB\`.a TO \`$USER\`;
    GRANT SELECT, INSERT ON \`$DB\`.t TO \`$USER\`;
    GRANT SELECT, INSERT ON \`$DB\`.broken TO \`$USER\`;
"

$CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE \`$DB\`"

function run_as_user()
{
    # The database name is not printed: it differs between runs.
    echo "${1//\`$DB\`/db}: $($CLICKHOUSE_CLIENT --user "$USER" -q "$1" < /dev/null 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|UNKNOWN_TABLE')"
}

echo "without the right on the intermediate alias"
run_as_user "SELECT * FROM \`$DB\`.a"
run_as_user "EXPLAIN QUERY TREE SELECT * FROM \`$DB\`.a"
run_as_user "INSERT INTO \`$DB\`.a VALUES (2)"
$CLICKHOUSE_CLIENT -q "SELECT name, is_loaded FROM system.tables WHERE database = '$DB' AND name = 't'"

echo "a broken chain"
run_as_user "SELECT * FROM \`$DB\`.broken"
run_as_user "EXPLAIN QUERY TREE SELECT * FROM \`$DB\`.broken"
run_as_user "INSERT INTO \`$DB\`.broken VALUES (2)"

echo "with the right on every table of the chain"
$CLICKHOUSE_CLIENT -q "GRANT SELECT, INSERT ON \`$DB\`.b TO \`$USER\`"
$CLICKHOUSE_CLIENT --user "$USER" -q "INSERT INTO \`$DB\`.a VALUES (2)"
$CLICKHOUSE_CLIENT --user "$USER" -q "SELECT * FROM \`$DB\`.a ORDER BY x"
$CLICKHOUSE_CLIENT -q "SELECT name, is_loaded FROM system.tables WHERE database = '$DB' AND name = 't'"

echo "a broken chain, with the right on the missing table"
$CLICKHOUSE_CLIENT -q "GRANT SELECT, INSERT ON \`$DB\`.missing TO \`$USER\`"
run_as_user "SELECT * FROM \`$DB\`.broken"
run_as_user "EXPLAIN QUERY TREE SELECT * FROM \`$DB\`.broken"
run_as_user "INSERT INTO \`$DB\`.broken VALUES (2)"
