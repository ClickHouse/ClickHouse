#!/usr/bin/env bash
# An asynchronous insert into an `Alias` table checks the grant on the target table before the data is queued,
# instead of returning success and dropping the data in the background flush.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_05898_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password"
no_grant_user="user_05898_no_grant_${CLICKHOUSE_DATABASE}"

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
    DROP USER IF EXISTS $user, $no_grant_user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $no_grant_user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE TABLE target (secret_column_05898 UInt32) ENGINE = MergeTree ORDER BY secret_column_05898;
    CREATE TABLE alias ENGINE = Alias(currentDatabase(), 'target');
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.alias TO $user;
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

echo "--- with the grant"
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.target TO $user"
result -q "INSERT INTO alias SETTINGS async_insert = 0 VALUES (4)"
result -q "INSERT INTO alias SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (5)"
result -q "INSERT INTO alias SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (6)"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE alias, target"
$CLICKHOUSE_CLIENT -q "SELECT * FROM target ORDER BY ALL"

$CLICKHOUSE_CLIENT -q "DROP USER $user, $no_grant_user"
