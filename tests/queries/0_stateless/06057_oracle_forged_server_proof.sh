#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs SSL support, which the build of the fast test does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The logon to an Oracle server is mutual: the server proves that it knows the password of the user.
# A server that completes the logon without a valid proof does not get the queries and the data of the user.

port_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$port_file"

python3 "$CUR_DIR"/06057_oracle_forged_server_proof.python "$port_file" &
server_pid=$!

cleanup()
{
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
    rm -f "$port_file"
}
trap cleanup EXIT

for _ in $(seq 1 300)
do
    [ -s "$port_file" ] && break
    sleep 0.1
done
port=$(cat "$port_file")

# The server chooses what to send for the proof by the name of the service.
# The test is not about the deadline of the login, so the deadline is far: the machine can be busy with other tests.
# The messages of a query hide the values of its secret arguments, so the password is not a word of the message.
for service in forged_proof short_proof no_proof
do
    echo "${service}:"
    $CLICKHOUSE_CLIENT --enable_oracle 1 --query "SELECT * FROM oracle('127.0.0.1:${port}', '${service}', 'table', 'user', 'qwerty', SETTINGS connect_timeout = 60)" 2>&1 \
        | grep -o -m1 "failed to prove that it knows the password of the user \`user\`. (AUTHENTICATION_FAILED)" | head -n1
done
