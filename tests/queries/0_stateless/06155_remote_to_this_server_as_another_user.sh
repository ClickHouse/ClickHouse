#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `remote('127.0.0.2', ...)` makes the server connect to itself as the user named in the query.
# Such a query is allowed only what both this user and the user who sent the query are allowed.

svc="svc_${CLICKHOUSE_DATABASE}"
bob="bob_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS ${svc}, ${bob};
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (1);
    CREATE USER ${svc} IDENTIFIED WITH no_password;
    CREATE USER ${bob} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.t TO ${svc};
    GRANT REMOTE ON *.*, CREATE TEMPORARY TABLE ON *.* TO ${svc}, ${bob};
"

function run()
{
    local user=$1
    local query=$2
    $CLICKHOUSE_CLIENT --user "$user" --query "$query" 2>&1 | grep -o -m1 -E '^[0-9]+$|ACCESS_DENIED'
}

as_svc="remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')"
as_svc_in_two_hops="remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', view(SELECT * FROM remote('127.0.0.3:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')), '${svc}', '')"
as_bob="remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${bob}', '')"

echo "The user of the connection is allowed, the user of the query is not"
run "$bob" "SELECT x FROM ${as_svc}"
run "$bob" "DESCRIBE ${as_svc}"
run "$bob" "INSERT INTO FUNCTION ${as_svc} VALUES (2)"
run "$bob" "SELECT x FROM ${as_svc_in_two_hops}"

echo "The user of the query is allowed to describe the table only"
$CLICKHOUSE_CLIENT --query "GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.t TO ${svc}, ${bob}"
run "$bob" "SELECT x FROM ${as_svc}"
run "$bob" "INSERT INTO FUNCTION ${as_svc} VALUES (2)"

echo "The user of the query is allowed to select"
$CLICKHOUSE_CLIENT --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${bob}"
run "$bob" "SELECT x FROM ${as_svc}"
run "$bob" "SELECT x FROM ${as_svc_in_two_hops}"
run "$bob" "INSERT INTO FUNCTION ${as_svc} VALUES (2)"

echo "The user of the query is allowed, the user of the connection is not"
$CLICKHOUSE_CLIENT --query "REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.t FROM ${bob}"
run "$svc" "SELECT x FROM ${as_bob}"

echo "The same user"
run "$svc" "SELECT x FROM ${as_svc}"
run "$svc" "INSERT INTO FUNCTION ${as_svc} VALUES (3)"
$CLICKHOUSE_CLIENT --query "SELECT x FROM t ORDER BY x"

$CLICKHOUSE_CLIENT --query "DROP USER ${svc}, ${bob}"
