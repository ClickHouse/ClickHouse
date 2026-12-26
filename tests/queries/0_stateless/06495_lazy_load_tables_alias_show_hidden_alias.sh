#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# `SHOW COLUMNS` and `SHOW INDEXES` load an unloaded target of an `Alias` in a `lazy_load_tables` database only for a
# user who may see the alias itself: a grant on the target alone must not let the load disclose the alias and its target.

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
    CREATE TABLE \`$DB\`.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE alias ENGINE = Alias(\`$DB\`, t) SETTINGS allow_experimental_alias_table_engine = 1;
    GRANT SELECT ON \`$DB\`.t TO \`$USER\`;
    GRANT SELECT ON system.data_skipping_indices TO \`$USER\`;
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

echo "SHOW COLUMNS with rights on the target only"
reattach
$CLICKHOUSE_CLIENT --user "$USER" -q "SHOW COLUMNS FROM ${CLICKHOUSE_DATABASE}.alias"
is_loaded

echo "SHOW INDEXES with rights on the target only"
reattach
$CLICKHOUSE_CLIENT --user "$USER" -q "SHOW INDEXES FROM ${CLICKHOUSE_DATABASE}.alias"
is_loaded

echo "SHOW COLUMNS with rights on the alias"
$CLICKHOUSE_CLIENT -q "GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.alias TO \`$USER\`"
reattach
$CLICKHOUSE_CLIENT --user "$USER" -q "SHOW COLUMNS FROM ${CLICKHOUSE_DATABASE}.alias" | cut -f1,2
is_loaded

$CLICKHOUSE_CLIENT -q "
    DROP TABLE alias;
    DROP DATABASE \`$DB\` SYNC;
    DROP USER \`$USER\`;
"
