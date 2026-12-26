#!/usr/bin/env bash
# Tags: no-replicated-database, no-fasttest
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
# no-fasttest: `S3Queue` is not available in the fast test.

# Changing `after_processing` of an `S3Queue` requires `WRITE ON S3`, and not `WRITE ON AZURE`. The check done before
# an unloaded table of a `lazy_load_tables` database is loaded must use the engine of the table as well.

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
    CREATE TABLE \`$DB\`.q (id UInt64)
        ENGINE = S3Queue('http://127.0.0.1:19999/${CLICKHOUSE_DATABASE}/*.csv', 'NOSIGN', 'CSV')
        SETTINGS mode = 'unordered', after_processing = 'keep', keeper_path = '/clickhouse/test_${CLICKHOUSE_DATABASE}/q';
    GRANT ALTER SETTINGS, SELECT ON \`$DB\`.q TO \`$USER\`;
"

function reattach()
{
    $CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC"
    $CLICKHOUSE_CLIENT -q "ATTACH DATABASE \`$DB\`"
}

function is_loaded()
{
    $CLICKHOUSE_CLIENT -q "SELECT is_loaded FROM system.tables WHERE database = '$DB' AND name = 'q'"
}

echo "without WRITE ON S3"
reattach
$CLICKHOUSE_CLIENT --user "$USER" -q "ALTER TABLE \`$DB\`.q MODIFY SETTING after_processing = 'delete'" 2>&1 | grep -o -m1 "grant WRITE ON S3"
is_loaded

echo "with WRITE ON S3"
$CLICKHOUSE_CLIENT -q "GRANT WRITE ON S3 TO \`$USER\`"
reattach
$CLICKHOUSE_CLIENT --user "$USER" -q "ALTER TABLE \`$DB\`.q MODIFY SETTING after_processing = 'delete'"
is_loaded

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE \`$DB\` SYNC;
    DROP USER \`$USER\`;
"
