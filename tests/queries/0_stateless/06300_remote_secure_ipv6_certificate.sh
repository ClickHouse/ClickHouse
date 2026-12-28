#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs SSL support, which the build of the fast test does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A server certificate issued for the IPv6 address is accepted whether the address comes from a cluster definition
# or from `remoteSecure`, where it is written in brackets. The listener answers the handshake with zeros, which the
# client rejects as a broken packet only after the certificate has been accepted.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
openssl req -x509 -newkey rsa:2048 -nodes -days 36500 -subj "/CN=Test CA" -keyout "$dir/ca.key" -out "$dir/ca.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=server" -keyout "$dir/server.key" -out "$dir/server.csr" 2>/dev/null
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
}
trap cleanup EXIT

for _ in $(seq 1 300)
do
    [ -s "$dir/port" ] && break
    sleep 0.1
done
port=$(cat "$dir/port")

cat > "$dir/config.xml" <<CONFIG
<clickhouse>
    <openSSL>
        <client>
            <caConfig>$dir/ca.crt</caConfig>
            <loadDefaultCAFile>false</loadDefaultCAFile>
            <verificationMode>relaxed</verificationMode>
            <invalidCertificateHandler><name>RejectCertificateHandler</name></invalidCertificateHandler>
        </client>
    </openSSL>
    <remote_servers>
        <ipv6>
            <shard><replica><host>::1</host><port>$port</port><secure>1</secure></replica></shard>
        </ipv6>
    </remote_servers>
</clickhouse>
CONFIG

query()
{
    ${CLICKHOUSE_LOCAL} --config-file "$dir/config.xml" --connections_with_failover_max_tries 1 -q "$1" 2>&1 \
        | grep -o -m1 -E "Unacceptable certificate|certificate verify failed|protocol revision 0"
}

echo "cluster"
query "SELECT * FROM cluster('ipv6', system.one)"
echo "remoteSecure"
query "SELECT * FROM remoteSecure('[::1]:${port}', system.one)"
