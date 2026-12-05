#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the MySQL client is not built in the fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The host of a MySQL server is resolved as it is. Nothing in it is interpreted: neither a connection string
# (which could set a socket or TLS files in other MySQL clients), nor a list of hosts. Such a host is just a name
# which cannot be resolved. A host with a NUL byte is rejected before any connection attempt, because the resolver
# would end it there.

# Prints how the host was rejected, or "connection failed" for an ordinary connection failure.
function check()
{
    local output
    output=$($CLICKHOUSE_CLIENT --send_logs_level=fatal -q "$1" 2>&1 | tr -d '\000')
    if grep -q -F "contains a NUL byte" <<< "$output"; then
        echo "rejected: NUL byte"
    elif grep -q -F "ALL_CONNECTION_TRIES_FAILED" <<< "$output"; then
        echo "connection failed"
    else
        echo "unexpected output: $output"
    fi
}

check "SELECT * FROM mysql('host=localhost;socket=/nonexistent/mysqld.sock', 'db', 't', 'u', 'p')"
check "SELECT * FROM mysql('127.0.0.1,localhost:1', 'db', 't', 'u', 'p')"
check "SELECT * FROM mysql('127.0.0.1\\0.example.com:1', 'db', 't', 'u', 'p')"

# A plain host is passed through and fails to connect as usual.
check "SELECT * FROM mysql('127.0.0.1:1', 'db', 't', 'u', 'p')"

# Port 0 cannot be connected to.
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SELECT * FROM mysql('127.0.0.1:0', 'db', 't', 'u', 'p')" 2>&1 \
    | grep -q -F "MySQL port 0" && echo "port 0: rejected" || echo "port 0: connection failed"

# A dictionary socket is used only for `localhost`; for another host it is ignored and port 0 is rejected.
function check_dictionary()
{
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
        CREATE DICTIONARY ${CLICKHOUSE_DATABASE}.d_mysql (x UInt64, y String) PRIMARY KEY x
        SOURCE(MYSQL(HOST '$1' PORT 0 SOCKET '$2' USER 'u' PASSWORD 'p' DB 'db' TABLE 't'))
        LAYOUT(FLAT()) LIFETIME(0)"
    local output
    output=$($CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SELECT * FROM ${CLICKHOUSE_DATABASE}.d_mysql" 2>&1)
    if grep -q -E "MySQL port 0|MySQL socket" <<< "$output"; then
        echo "dictionary $1 port 0: rejected"
    elif grep -q -F "through socket" <<< "$output"; then
        echo "dictionary $1 port 0: unix socket"
    else
        echo "unexpected output: $output"
    fi
    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY IF EXISTS ${CLICKHOUSE_DATABASE}.d_mysql"
}
check_dictionary "127.0.0.1" "/nonexistent/mysqld.sock"
check_dictionary "localhost" "/nonexistent/mysqld.sock"
# A path of a socket cannot contain a NUL byte.
check_dictionary "localhost" "\\0"

# `localhost` uses TCP to the given port: a Unix socket is used only when it is specified.
output=$($CLICKHOUSE_CLIENT --send_logs_level=fatal -q "SELECT * FROM mysql('localhost:1', 'db', 't', 'u', 'p')" 2>&1)
if grep -q -F "Can't connect to server on 'localhost'" <<< "$output"; then
    echo "localhost: tcp"
elif grep -q -F "through socket" <<< "$output"; then
    echo "localhost: unix socket"
else
    echo "unexpected output: $output"
fi

# The `MySQL` database engine and table engine use the same connection pool.
check "CREATE DATABASE ${CLICKHOUSE_DATABASE}_mysql ENGINE = MySQL('127.0.0.1\\0.example.com:1', 'db', 'u', 'p')"
check "CREATE TABLE ${CLICKHOUSE_DATABASE}.t_mysql (x UInt32) ENGINE = MySQL('127.0.0.1\\0.example.com:1', 'db', 't', 'u', 'p'); SELECT * FROM ${CLICKHOUSE_DATABASE}.t_mysql"

$CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE}_mysql; DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.t_mysql; DROP DICTIONARY IF EXISTS ${CLICKHOUSE_DATABASE}.d_mysql"
