#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The timeout of a connection limits the whole login, not only every wait for the data:
# a server that keeps sending something without completing its answer is not waited for.

port_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$port_file"

python3 "$CUR_DIR"/05981_oracle_login_deadline.python "$port_file" &
server_pid=$!

for _ in $(seq 1 300)
do
    [ -s "$port_file" ] && break
    sleep 0.1
done
port=$(cat "$port_file")

$CLICKHOUSE_CLIENT --enable_oracle 1 --query "SELECT * FROM oracle('127.0.0.1:${port}', 'service', 'table', 'user', 'password', SETTINGS connect_timeout = 1)" 2>&1 \
    | grep -o -m1 "did not complete the login in 1 seconds" | head -n1

kill "$server_pid" 2>/dev/null
wait "$server_pid" 2>/dev/null
rm -f "$port_file"
