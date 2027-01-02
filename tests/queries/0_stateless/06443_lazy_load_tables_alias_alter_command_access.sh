#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# `ALTER TABLE` and `UPDATE` through an `Alias` need only the rights of the command on the alias (e.g. `ALTER ADD COLUMN`),
# and full `ALTER` on its target. Before an unloaded target of a `lazy_load_tables` database is loaded, the alias must
# not require full `ALTER` on itself, and a user without the rights of the command on the alias must not load the target.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
USER="user_${CLICKHOUSE_DATABASE}"
USER_NO_ALIAS="user_no_alias_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS \`$DB\` SYNC;
    DROP USER IF EXISTS \`$USER\`, \`$USER_NO_ALIAS\`;
    CREATE USER \`$USER\`, \`$USER_NO_ALIAS\` IDENTIFIED WITH no_password;
    CREATE DATABASE \`$DB\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`$DB\`.t (id UInt64) ENGINE = MergeTree ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO \`$DB\`.t VALUES (1);
    CREATE TABLE alias ENGINE = Alias(\`$DB\`, t) SETTINGS allow_experimental_alias_table_engine = 1;
    GRANT ALTER ADD COLUMN, ALTER UPDATE ON ${CLICKHOUSE_DATABASE}.alias TO \`$USER\`;
    GRANT ALTER ON \`$DB\`.* TO \`$USER\`, \`$USER_NO_ALIAS\`;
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

echo "ALTER without rights on the alias"
reattach
$CLICKHOUSE_CLIENT --user "$USER_NO_ALIAS" -q "ALTER TABLE alias ADD COLUMN c UInt8" 2>&1 | grep -o -m1 "ACCESS_DENIED"
is_loaded

echo "ALTER with the rights of the command"
reattach
$CLICKHOUSE_CLIENT --user "$USER" -q "ALTER TABLE alias ADD COLUMN c UInt8"
is_loaded

echo "UPDATE without rights on the alias"
reattach
$CLICKHOUSE_CLIENT --user "$USER_NO_ALIAS" -q "UPDATE alias SET c = 1 WHERE 1" 2>&1 | grep -o -m1 "ACCESS_DENIED"
is_loaded

echo "UPDATE with the rights of the command"
reattach
$CLICKHOUSE_CLIENT --user "$USER" -q "UPDATE alias SET c = 1 WHERE 1"
is_loaded
$CLICKHOUSE_CLIENT -q "SELECT id, c FROM \`$DB\`.t"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE alias;
    DROP DATABASE \`$DB\` SYNC;
    DROP USER \`$USER\`, \`$USER_NO_ALIAS\`;
"
