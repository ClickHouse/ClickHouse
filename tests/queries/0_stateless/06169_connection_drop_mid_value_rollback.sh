#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: MsgPack format is not available in the fasttest build

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A chunked HTTP INSERT with `input_format_connection_handling = 1` whose body ends inside a value,
# without the terminating chunk: the complete rows before the interrupted one must be inserted intact.

# curl always terminates a chunked body, so the request is sent over a raw socket: the whole body as
# one chunk, the terminating chunk only when `terminated` is 1, then a half-close. Prints the status line.
function send_body()
{
    local table=$1 format=$2 terminated=$3 body_file=$4
    python3 - "$CLICKHOUSE_HOST" "$CLICKHOUSE_PORT_HTTP" "$CLICKHOUSE_DATABASE" "$table" "$format" "$terminated" "$body_file" <<'EOF'
import socket
import sys
import urllib.parse

host, port, database, table, fmt, terminated, body_file = sys.argv[1:]
with open(body_file, 'rb') as f:
    body = f.read()

query = f'INSERT INTO {table} SETTINGS async_insert = 0, input_format_connection_handling = 1 FORMAT {fmt}'
# In the URL, `input_format_max_block_wait_ms` makes the server parse the query from the URL alone;
# otherwise a body shorter than `max_query_size` is read as query text before the format gets it.
params = {'database': database, 'input_format_max_block_wait_ms': '60000', 'query': query}
target = '/?' + urllib.parse.urlencode(params)
request = f'POST {target} HTTP/1.1\r\nHost: {host}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n'.encode()
request += f'{len(body):x}\r\n'.encode() + body + b'\r\n'
if terminated == '1':
    request += b'0\r\n\r\n'

s = socket.create_connection((host, int(port)), timeout=60)
s.sendall(request)
s.shutdown(socket.SHUT_WR)
response = b''
while True:
    data = s.recv(65536)
    if not data:
        break
    response += data
s.close()
print(response.split(b'\r\n', 1)[0].decode())
EOF
}

function check()
{
    local table=$1 format=$2 terminated=$3 body_file=$4 order_by=$5
    echo "-- $table"
    send_body "$table" "$format" "$terminated" "$body_file"
    $CLICKHOUSE_CLIENT -q "SELECT * FROM $table ORDER BY $order_by"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_control (id UInt32, a Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE t_array (id UInt32, a Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE t_nested (id UInt32, a Array(Array(UInt8))) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE t_map (id UInt32, m Map(String, UInt8)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE t_tuple (id UInt32, t Tuple(UInt8, String)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE t_npy (a Array(Int8)) ENGINE = MergeTree ORDER BY tuple();
"

# Two complete rows, terminated: both are inserted.
printf '%b' '\x01\x93\x01\x02\x03\x02\x92\x04\x05' > "${CLICKHOUSE_TMP}/control.msgpack"
check t_control MsgPack 1 "${CLICKHOUSE_TMP}/control.msgpack" id

# The second row's array declares 2 elements and carries 1.
printf '%b' '\x01\x93\x01\x02\x03\x02\x92\x04' > "${CLICKHOUSE_TMP}/array.msgpack"
check t_array MsgPack 0 "${CLICKHOUSE_TMP}/array.msgpack" id

# The second row's inner array declares 2 elements and carries 1.
printf '%b' '\x01\x92\x92\x01\x02\x91\x03\x02\x91\x92\x04' > "${CLICKHOUSE_TMP}/nested.msgpack"
check t_nested MsgPack 0 "${CLICKHOUSE_TMP}/nested.msgpack" id

# The second row's map has a key and no value.
printf '%b' '\x01\x82\xa1a\x01\xa1b\x02\x02\x81\xa1c' > "${CLICKHOUSE_TMP}/map.msgpack"
check t_map MsgPack 0 "${CLICKHOUSE_TMP}/map.msgpack" id

# The second row's tuple has its first element only.
printf '%b' '\x01\x92\x05\xa1x\x02\x92\x06' > "${CLICKHOUSE_TMP}/tuple.msgpack"
check t_tuple MsgPack 0 "${CLICKHOUSE_TMP}/tuple.msgpack" id

# Npy with shape (2, 3), without the last 2 bytes: the second row carries 1 of its 3 elements.
${CLICKHOUSE_LOCAL} -q "SELECT CAST(arrayJoin([[1, 2, 3], [4, 5, 6]]) AS Array(Int8)) AS a FORMAT Npy" | head -c -2 > "${CLICKHOUSE_TMP}/truncated.npy"
check t_npy Npy 0 "${CLICKHOUSE_TMP}/truncated.npy" a
