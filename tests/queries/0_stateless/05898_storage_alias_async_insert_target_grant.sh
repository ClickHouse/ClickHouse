#!/usr/bin/env bash
# An asynchronous insert into an `Alias` table checks the grant on the target table before the data is queued,
# instead of returning success and dropping the data in the background flush.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_05898_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password"
no_grant_user="user_05898_no_grant_${CLICKHOUSE_DATABASE}"
revoked_user="user_05898_revoked_${CLICKHOUSE_DATABASE}"
column_user="user_05898_column_${CLICKHOUSE_DATABASE}"
non_insertable_user="user_05898_non_insertable_${CLICKHOUSE_DATABASE}"
partial_user="user_05898_partial_${CLICKHOUSE_DATABASE}"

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

$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $user, $no_grant_user, $revoked_user, $column_user, $non_insertable_user, $partial_user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $no_grant_user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $revoked_user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $column_user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $non_insertable_user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $partial_user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE TABLE target (secret_column_05898 UInt32, alias_05898 UInt32 ALIAS secret_column_05898, materialized_05898 UInt32 MATERIALIZED secret_column_05898) ENGINE = MergeTree ORDER BY secret_column_05898;
    CREATE TABLE alias ENGINE = Alias(currentDatabase(), 'target');
    CREATE TABLE hidden_05898 (x UInt32, y UInt32) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE partial_alias ENGINE = Alias(currentDatabase(), 'hidden_05898');
    CREATE TABLE plain_05898 (x UInt32, y UInt32) ENGINE = MergeTree ORDER BY tuple();
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.alias TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.alias TO $revoked_user;
    REVOKE SHOW TABLES ON ${CLICKHOUSE_DATABASE}.alias FROM $revoked_user;
    GRANT INSERT(secret_column_05898) ON ${CLICKHOUSE_DATABASE}.alias TO $column_user;
    GRANT INSERT(alias_05898, materialized_05898) ON ${CLICKHOUSE_DATABASE}.alias TO $non_insertable_user;
    GRANT INSERT(x) ON ${CLICKHOUSE_DATABASE}.partial_alias TO $partial_user;
    GRANT INSERT(x) ON ${CLICKHOUSE_DATABASE}.plain_05898 TO $partial_user;
"

echo "--- no grant on the target table"
result -q "INSERT INTO alias SETTINGS async_insert = 0 VALUES (1)"
result -q "INSERT INTO alias SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (2)"
result -q "INSERT INTO alias SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (3)"

# The target column names are not shown by an error of the column expansion.
for async_insert in 0 1; do
    $user_client --send_logs_level=none -q "INSERT INTO alias (COLUMNS('.*') APPLY toString) SETTINGS async_insert = $async_insert, wait_for_async_insert = 0 VALUES ('1')" 2>&1 \
        | grep -oE '\(ACCESS_DENIED\)|secret_column_05898' | sort -u
done

echo "--- no grant on the alias table"
# Neither the target table nor its column names are shown to a user without any grant on the alias.
for async_insert in 0 1; do
    $CLICKHOUSE_CLIENT --user "$no_grant_user" --password password --send_logs_level=none \
        -q "INSERT INTO alias (COLUMNS('.*') APPLY toString) SETTINGS async_insert = $async_insert, wait_for_async_insert = 0 VALUES ('1')" 2>&1 \
        | grep -oE '\(ACCESS_DENIED\)|secret_column_05898|target' | sort -u
done

echo "--- grant on the alias table with SHOW TABLES revoked"
# The target column names are not shown to a user who can insert into the alias but cannot see it.
for async_insert in 0 1; do
    $CLICKHOUSE_CLIENT --user "$revoked_user" --password password --send_logs_level=none \
        -q "INSERT INTO alias (COLUMNS('.*') APPLY toString) SETTINGS async_insert = $async_insert, wait_for_async_insert = 0 VALUES ('1')" 2>&1 \
        | grep -oE '\(ACCESS_DENIED\)|secret_column_05898' | sort -u
done

echo "--- grant on a column of the alias table"
for async_insert in 0 1; do
    $CLICKHOUSE_CLIENT --user "$column_user" --password password --send_logs_level=none \
        -q "INSERT INTO alias (secret_column_05898) SETTINGS async_insert = $async_insert, wait_for_async_insert = 0 VALUES (100)" 2>&1 \
        | grep -oE '\([A-Z_]+\)' | head -n1
done
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.target TO $column_user"
for async_insert in 0 1; do
    $CLICKHOUSE_CLIENT --user "$column_user" --password password --send_logs_level=none \
        -q "INSERT INTO alias (secret_column_05898) SETTINGS async_insert = $async_insert, wait_for_async_insert = 1 VALUES ($((7 + async_insert)))" 2>&1 \
        && echo "OK"
done

echo "--- grant only on columns of the alias table that cannot be inserted into"
# A grant on an `ALIAS` or a `MATERIALIZED` column does not let the insert reach the target table, so it is not named.
for column in alias_05898 materialized_05898; do
    for async_insert in 0 1; do
        $CLICKHOUSE_CLIENT --user "$non_insertable_user" --password password --send_logs_level=none \
            -q "INSERT INTO alias ($column) SETTINGS async_insert = $async_insert, wait_for_async_insert = 0 VALUES (1)" 2>&1 \
            | grep -oE '\(ACCESS_DENIED\)|\.target\b' | sort -u
    done
done

echo "--- grant on some of the inserted columns of the alias table"
# The insert is denied on the alias table for the columns without the grant, and the target table is not named.
for async_insert in 0 1; do
    $CLICKHOUSE_CLIENT --user "$partial_user" --password password --send_logs_level=none \
        -q "INSERT INTO partial_alias (x, y) SETTINGS async_insert = $async_insert, wait_for_async_insert = 0 VALUES (1, 2)" 2>&1 \
        | grep -oE '\(ACCESS_DENIED\)|\.partial_alias\b|hidden_05898' | sort -u
done

echo "--- grant on some of the columns of the alias table, with a column transformer"
# A matcher is expanded over the columns of the target table, so the columns without the grant are not named either.
for async_insert in 0 1; do
    $CLICKHOUSE_CLIENT --user "$partial_user" --password password --send_logs_level=none \
        -q "INSERT INTO partial_alias (COLUMNS('^y$') APPLY toString) SETTINGS async_insert = $async_insert, wait_for_async_insert = 0 VALUES ('1')" 2>&1 \
        | grep -oE '\(ACCESS_DENIED\)|toString\(y\)|hidden_05898' | sort -u
done

echo "--- grant on some of the columns of an ordinary table, with a column matcher"
# An ordinary table hides nothing behind its columns, so a matcher within the granted columns is allowed.
for async_insert in 0 1; do
    $CLICKHOUSE_CLIENT --user "$partial_user" --password password --send_logs_level=none \
        -q "INSERT INTO plain_05898 (COLUMNS('^x$')) SETTINGS async_insert = $async_insert, wait_for_async_insert = 1 VALUES (1)" 2>&1 \
        && echo "OK"
done
$CLICKHOUSE_CLIENT -q "SELECT x, y FROM plain_05898 ORDER BY ALL"

echo "--- with the grant"
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.target TO $user"
result -q "INSERT INTO alias SETTINGS async_insert = 0 VALUES (4)"
result -q "INSERT INTO alias SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (5)"
result -q "INSERT INTO alias SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (6)"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE alias, target"
# The flush does not wait for a batch that a background flush has already taken from the queue.
while clickhouse_test_time_left; do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM target SETTINGS use_query_cache = 0")" -ge 5 ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SELECT * FROM target ORDER BY ALL"

$CLICKHOUSE_CLIENT -q "DROP USER $user, $no_grant_user, $revoked_user, $column_user, $non_insertable_user, $partial_user"
