#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# Inserts into a `Merge` table follow the forwarding chain through `Alias` and `Merge` tables of a database with
# `lazy_load_tables` after it is re-attached: the grants on every table are checked before the columns are compared,
# and an asynchronous insert is not queued when a table further in the chain chooses the table to write.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_lazy"
user="user_06138_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password"

# Prints the error code of a query, or OK.
function result()
{
    local out
    if out=$($user_client --send_logs_level=none "$@" 2>&1); then
        echo "OK"
    else
        echo "$out" | grep -oE '\(([A-Z_]+)\)' | head -n1
    fi
}

function reattach()
{
    $CLICKHOUSE_CLIENT -q "DETACH DATABASE $db"
    $CLICKHOUSE_CLIENT -q "ATTACH DATABASE $db"
}

$CLICKHOUSE_CLIENT --multiline -q "
    DROP DATABASE IF EXISTS $db;
    DROP USER IF EXISTS $user;
    CREATE DATABASE $db ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
"

echo "--- the columns of the table behind a lazy Alias table are not compared before the grants on it are checked"
$CLICKHOUSE_CLIENT --multiline -q "
    CREATE TABLE $db.private_behind_alias (secret UInt64) ENGINE = Memory;
    CREATE TABLE $db.alias_to_private ENGINE = Alias('$db', 'private_behind_alias');
    CREATE TABLE $db.m_probe (probe UInt64) ENGINE = Merge('$db', '^alias_to_private\$', alias_to_private);
    CREATE TABLE $db.m_match (secret UInt64) ENGINE = Merge('$db', '^alias_to_private\$', alias_to_private);
    GRANT INSERT ON $db.alias_to_private TO $user;
    GRANT INSERT ON $db.m_probe TO $user;
    GRANT INSERT ON $db.m_match TO $user;
"
reattach
result -q "INSERT INTO $db.m_probe SETTINGS async_insert = 0 VALUES (1)"
reattach
result -q "INSERT INTO $db.m_match SETTINGS async_insert = 0 VALUES (1)"

echo "--- an asynchronous insert is not queued when a lazy Merge table further in the chain chooses the table to write"
$CLICKHOUSE_CLIENT --multiline -q "
    CREATE TABLE $db.dst_1 (a UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE $db.inner_auto (a UInt64) ENGINE = Merge('$db', '^dst_\\\\d+\$', auto);
    CREATE TABLE $db.outer (a UInt64) ENGINE = Merge('$db', '^inner_auto\$', inner_auto);
"
reattach
$CLICKHOUSE_CLIENT -q "INSERT INTO $db.outer SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_ms = 600000, async_insert_use_adaptive_busy_timeout = 0 VALUES (1)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE $db.dst_2 (a UInt64) ENGINE = MergeTree ORDER BY tuple()"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE $db.outer, $db.inner_auto, $db.dst_1, $db.dst_2"
$CLICKHOUSE_CLIENT -q "SELECT 'dst_1', count() FROM $db.dst_1"
$CLICKHOUSE_CLIENT -q "SELECT 'dst_2', count() FROM $db.dst_2"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP DATABASE $db;
    DROP USER $user;
"
