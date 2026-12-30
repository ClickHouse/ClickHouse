#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# The check of `ALTER` before an unloaded table of a `lazy_load_tables` database is loaded must know that a column
# added by an earlier command of the statement is not read, as the check of a loaded table does:
# `ADD COLUMN a ..., ADD COLUMN b DEFAULT a` needs only `ALTER ADD COLUMN`, and not `SELECT(a)`.
# A default that reads an existing column still needs `SELECT` on it, and such an `ALTER` does not load the table.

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
    CREATE TABLE \`$DB\`.t (id UInt64, secret UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO \`$DB\`.t VALUES (1, 2);
    GRANT ALTER ADD COLUMN ON \`$DB\`.t TO \`$USER\`;
"

function reattach()
{
    $CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC"
    $CLICKHOUSE_CLIENT -q "ATTACH DATABASE \`$DB\`"
}

function is_loaded()
{
    $CLICKHOUSE_CLIENT -q "SELECT is_loaded FROM system.tables WHERE database = '$DB' AND name = 't'"
}

echo "default reads an existing column"
reattach
$CLICKHOUSE_CLIENT --user "$USER" -q "ALTER TABLE \`$DB\`.t ADD COLUMN c UInt64 DEFAULT secret" 2>&1 | grep -o -m1 "ACCESS_DENIED"
is_loaded

echo "default reads a column added by the statement"
reattach
$CLICKHOUSE_CLIENT --user "$USER" -q "ALTER TABLE \`$DB\`.t ADD COLUMN a UInt64 DEFAULT 1, ADD COLUMN b UInt64 DEFAULT a"
is_loaded
$CLICKHOUSE_CLIENT -q "SELECT id, a, b FROM \`$DB\`.t"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE \`$DB\` SYNC;
    DROP USER \`$USER\`;
"
