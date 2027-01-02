#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the RabbitMQ engine is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `rabbitmq_ca_pem`, a broker certificate issued for the IPv6 address is accepted whether the address is given
# as `rabbitmq_address`, also with an interface scope (`%lo`), or as `rabbitmq_host_port`. The listener answers the
# handshake with zeros, which the engine rejects as a broken frame only after the certificate has been accepted.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
openssl req -x509 -newkey rsa:2048 -nodes -days 36500 -subj "/CN=Test CA" -keyout "$dir/ca.key" -out "$dir/ca.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=broker" -keyout "$dir/server.key" -out "$dir/server.csr" 2>/dev/null
printf 'subjectAltName=IP:::1\n' > "$dir/server.ext"
openssl x509 -req -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial -days 36500 \
    -extfile "$dir/server.ext" -out "$dir/server.crt" 2>/dev/null

python3 -c "
import socket, ssl
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain('$dir/server.crt', '$dir/server.key')
listener = socket.socket(socket.AF_INET6)
listener.bind(('::1', 0))
listener.listen()
with open('$dir/port', 'w') as f:
    f.write(str(listener.getsockname()[1]))
while True:
    connection, _ = listener.accept()
    connection.settimeout(10)
    try:
        tls = context.wrap_socket(connection, server_side=True)
        tls.sendall(b'\0' * 8)
        while tls.recv(4096):
            pass
    except Exception:
        pass
    connection.close()
" &
server_pid=$!

cleanup()
{
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
    rm -rf "$dir"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t"
}
trap cleanup EXIT

for _ in $(seq 1 300)
do
    [ -s "$dir/port" ] && break
    sleep 0.1
done
port=$(cat "$dir/port")
ca=$(cat "$dir/ca.crt")

create()
{
    ${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "CREATE TABLE t (key UInt64) ENGINE = RabbitMQ SETTINGS $1, rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow', rabbitmq_ca_pem = '${ca}'" 2>&1 \
        | grep -o -m1 -E "Unacceptable certificate|invalid frame end octet"
}

echo "rabbitmq_address"
create "rabbitmq_address = 'amqps://u:p@[::1]:${port}/'"
echo "rabbitmq_host_port"
create "rabbitmq_host_port = '[::1]:${port}', rabbitmq_secure = 1, rabbitmq_username = 'u', rabbitmq_password = 'p'"
echo "rabbitmq_address with an interface scope"
create "rabbitmq_address = 'amqps://u:p@[::1%lo]:${port}/'"
