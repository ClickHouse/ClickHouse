#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `remote('127.0.0.2', ...)` makes the server connect to itself. A connection of the server to itself is
# not checked against the allowed hosts of the user that it authenticates as, so the server refuses to send
# a query to itself as a user other than the user of the query.

svc="svc_${CLICKHOUSE_DATABASE}"
bob="bob_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS ${svc}, ${bob};
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (1);
    CREATE USER ${svc} IDENTIFIED WITH no_password;
    CREATE USER ${bob} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT, CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${svc};
    GRANT REMOTE ON *.*, CREATE TEMPORARY TABLE ON *.* TO ${svc}, ${bob};
"

function run()
{
    local user=$1
    local query=$2
    $CLICKHOUSE_CLIENT --user "$user" --query "$query" 2>&1 | grep -o -m1 -E '^[0-9]+$|ACCESS_DENIED'
}

as_svc="remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')"

echo "remote() to this server as another user"
run "$bob" "SELECT x FROM ${as_svc}"
run "$bob" "DESCRIBE ${as_svc}"
run "$bob" "INSERT INTO FUNCTION ${as_svc} VALUES (2)"
run "$bob" "SELECT x FROM remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', view(SELECT * FROM ${as_svc}), '${bob}', '')"

echo "remote() to this server as the same user"
run "$svc" "SELECT x FROM ${as_svc}"
run "$svc" "INSERT INTO FUNCTION ${as_svc} VALUES (3)"
run "$svc" "SELECT count() FROM remote('127.0.0.{2,3}:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')"

echo "Remote table engine"
$CLICKHOUSE_CLIENT --query "CREATE TABLE r_default (x UInt64) ENGINE = Remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')" 2>&1 | grep -o -m1 'ACCESS_DENIED'
run "$svc" "CREATE TABLE r_svc (x UInt64) ENGINE = Remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', ${CLICKHOUSE_DATABASE}, t, '${svc}', '')"
$CLICKHOUSE_CLIENT --query "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.r_svc TO ${bob}"
run "$bob" "SELECT x FROM r_svc"
run "$bob" "INSERT INTO r_svc SETTINGS distributed_foreground_insert = 0 VALUES (4)"
run "$bob" "INSERT INTO r_svc SETTINGS distributed_foreground_insert = 1 VALUES (4)"
run "$svc" "INSERT INTO r_svc SETTINGS distributed_foreground_insert = 1 VALUES (5)"
run "$svc" "SELECT count() FROM r_svc"

$CLICKHOUSE_CLIENT --query "SELECT x FROM t ORDER BY x"

$CLICKHOUSE_CLIENT --query "DROP TABLE r_svc; DROP USER ${svc}, ${bob}"
