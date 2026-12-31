#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: uses a raw native protocol connection from python

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `TablesStatusRequest` over the native protocol reports only the tables the user has a grant on.

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} <<EOL
DROP USER IF EXISTS $user;
CREATE TABLE $db.granted (s String) ENGINE = Memory;
CREATE TABLE $db.secret (s String) ENGINE = Memory;
CREATE USER $user IDENTIFIED WITH no_password;
GRANT SELECT ON $db.granted TO $user;
EOL

python3 - "$CLICKHOUSE_HOST" "$CLICKHOUSE_PORT_TCP" "$db" "$user" <<'EOF_PYTHON'
import socket
import sys

host, port, db, user = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]


def varint(value):
    result = bytearray()
    while value > 127:
        result.append((value & 127) | 128)
        value >>= 7
    return bytes(result) + bytes([value])


def string(value):
    value = value.encode()
    return varint(len(value)) + value


with socket.create_connection((host, port), timeout=30) as sock:
    stream = sock.makefile('rb')

    def read_varint():
        value = shift = 0
        while True:
            byte = stream.read(1)
            if not byte:
                raise EOFError('Unexpected end of response')
            value |= (byte[0] & 127) << shift
            if byte[0] < 128:
                return value
            shift += 7

    def read_string():
        return stream.read(read_varint()).decode()

    sock.sendall(varint(0) + string('tables-status') + varint(24) + varint(1)
                 + varint(54429) + string('default') + string(user) + string(''))
    assert read_varint() == 0
    read_string(), read_varint(), read_varint(), read_varint(), read_string(), read_string(), read_varint()
    sock.sendall(varint(5) + varint(4) + string(db) + string('granted')
                 + string(db) + string('secret') + string(db) + string('missing')
                 + string('') + string('missing'))
    assert read_varint() == 9
    for _ in range(read_varint()):
        database, table = read_string(), read_string()
        assert not stream.read(1)[0]
        print(table)
EOF_PYTHON

${CLICKHOUSE_CLIENT} -q "DROP USER $user; DROP TABLE $db.granted; DROP TABLE $db.secret"
