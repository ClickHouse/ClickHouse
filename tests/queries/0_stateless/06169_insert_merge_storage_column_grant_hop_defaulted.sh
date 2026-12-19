#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A column-level `INSERT` grant on a table further in a forwarding chain of `Merge` tables is checked for the columns
# forwarded to it by the previous table, which can add a column with a default.
user="user_06169_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE TABLE grant_dst (b UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE grant_mid2 (b UInt64) ENGINE = Merge(currentDatabase(), '^grant_dst\$', grant_dst);
    CREATE TABLE grant_mid1 (a UInt64, b UInt64 DEFAULT a + 1) ENGINE = Merge(currentDatabase(), '^grant_mid2\$', grant_mid2);
    CREATE TABLE grant_outer (a UInt64) ENGINE = Merge(currentDatabase(), '^grant_mid1\$', grant_mid1);
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.grant_outer TO $user;
    GRANT INSERT(a) ON ${CLICKHOUSE_DATABASE}.grant_mid1 TO $user;
    GRANT INSERT(b) ON ${CLICKHOUSE_DATABASE}.grant_mid2 TO $user;
    GRANT INSERT(b) ON ${CLICKHOUSE_DATABASE}.grant_dst TO $user;
"

function result()
{
    local out
    if out=$($user_client --send_logs_level=none -q "$1" 2>&1); then
        echo "OK"
    else
        echo "$out" | grep -oE '\(([A-Z_]+)\)' | head -n1
    fi
}

result "INSERT INTO grant_mid1 (a) VALUES (1)"
result "INSERT INTO grant_outer (a) VALUES (2)"

echo "--- without the grant on the second hop"
$CLICKHOUSE_CLIENT -q "REVOKE INSERT(b) ON ${CLICKHOUSE_DATABASE}.grant_mid2 FROM $user"
result "INSERT INTO grant_outer (a) VALUES (3)"

$CLICKHOUSE_CLIENT -q "SELECT groupArraySorted(10)(b) FROM grant_dst"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE grant_outer, grant_mid1, grant_mid2, grant_dst;
    DROP USER $user;
"
