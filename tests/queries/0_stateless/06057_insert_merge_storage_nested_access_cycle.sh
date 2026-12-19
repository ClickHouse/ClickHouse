#!/usr/bin/env bash
# Tags: no-parallel
#       ^^^^^^^^^^^ two `Merge` tables that read each other make a concurrent `SELECT FROM system.tables` fail with `TOO_DEEP_RECURSION`
# The forwarding chain of a `Merge` table is inspected only on the tables the user has grants on.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_06057_${CLICKHOUSE_DATABASE}"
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

echo "--- the forwarding of a table without grants is not inspected"
# secret_fwd forwards back to mid_fwd, but the user has no grants on it, so the cycle must not be reported.
$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE TABLE public_fwd (a UInt64) ENGINE = Merge(currentDatabase(), '^mid_fwd$', mid_fwd);
    CREATE TABLE mid_fwd (a UInt64) ENGINE = Merge(currentDatabase(), '^secret_fwd$', secret_fwd);
    CREATE TABLE secret_fwd (a UInt64) ENGINE = Merge(currentDatabase(), '^mid_fwd$', mid_fwd);
    CREATE TABLE secret_memory (a UInt64) ENGINE = Memory;
    CREATE TABLE mid_memory (a UInt64) ENGINE = Merge(currentDatabase(), '^secret_memory$', secret_memory);
    CREATE TABLE public_memory (a UInt64) ENGINE = Merge(currentDatabase(), '^mid_memory$', mid_memory);
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.public_fwd TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.mid_fwd TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.public_memory TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.mid_memory TO $user;
"
result -q "INSERT INTO public_fwd VALUES (11)"
result -q "INSERT INTO public_memory VALUES (11)"
echo "--- with a grant on it, the cycle is reported"
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.secret_fwd TO $user"
result -q "INSERT INTO public_fwd VALUES (12)"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP TABLE public_fwd, mid_fwd, secret_fwd;
    DROP USER $user;
"
