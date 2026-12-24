#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A column-level `INSERT` grant on an intermediate `Merge` table of a forwarding chain is enough to insert through it,
# the same as for a direct insert into that table.
user="user_06156_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE TABLE col_dst (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE col_mid (a UInt64) ENGINE = Merge(currentDatabase(), '^col_dst\$', col_dst);
    CREATE TABLE col_outer (a UInt64) ENGINE = Merge(currentDatabase(), '^col_mid\$', col_mid);
    CREATE TABLE col_other (a UInt64) ENGINE = Merge(currentDatabase(), '^col_mid\$', col_mid);
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.col_outer TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.col_other TO $user;
    GRANT INSERT(a) ON ${CLICKHOUSE_DATABASE}.col_mid TO $user;
    GRANT INSERT(a) ON ${CLICKHOUSE_DATABASE}.col_dst TO $user;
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

result "INSERT INTO col_mid (a) VALUES (1)"
result "INSERT INTO col_outer (a) VALUES (2)"

echo "--- without the grant on the hop"
$CLICKHOUSE_CLIENT -q "REVOKE INSERT(a) ON ${CLICKHOUSE_DATABASE}.col_mid FROM $user"
result "INSERT INTO col_other (a) VALUES (3)"

$CLICKHOUSE_CLIENT -q "SELECT groupArraySorted(10)(a) FROM col_dst"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE col_outer, col_other, col_mid, col_dst;
    DROP USER $user;
"
