#!/usr/bin/env bash
# `SHOW TABLES` on an intermediate forwarding hop of a `Merge` table does not allow to see where it forwards the inserts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06139_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE TABLE secret (a UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE mid (a UInt64) ENGINE = Merge(currentDatabase(), '^secret$', secret);
    CREATE TABLE public_m (a UInt64) ENGINE = Merge(currentDatabase(), '^mid$', mid);
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.public_m TO $user;
    GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.mid TO $user;
"

# Prints the error code, and whether the message names the hidden table.
function result()
{
    local out
    if out=$($user_client --send_logs_level=none -q "$1" 2>&1); then
        echo "OK"
    else
        echo "$(echo "$out" | grep -oE '\(([A-Z_]+)\)' | head -n1) mentions secret: $(echo "$out" | grep -c '\.secret')"
    fi
}

result "SHOW CREATE TABLE mid"
result "INSERT INTO public_m VALUES (1)"

echo "--- with a column-level grant on the hop, its target is reported"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.mid TO $user"
result "INSERT INTO public_m VALUES (2)"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP TABLE public_m, mid, secret;
    DROP USER $user;
"
