#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"
mkdir -p "$DIR"
SERVER_PID=""
function cleanup()
{
    [ -n "$SERVER_PID" ] && { kill "$SERVER_PID"; wait "$SERVER_PID"; } 2>/dev/null
    rm -rf "$DIR"
}
trap cleanup EXIT

# Trust exactly the self-signed certificate (CN=localhost) the server presents. The strict mode turns off the
# loopback exemption, so every connection below is accepted only by a certificate name match.
openssl s_client -connect "127.0.0.1:${CLICKHOUSE_PORT_TCP_SECURE}" </dev/null 2>/dev/null | openssl x509 > "$DIR/server.crt"

cat > "$DIR/client.xml" <<XML
<clickhouse>
    <openSSL>
        <client>
            <caConfig>$DIR/server.crt</caConfig>
            <loadDefaultCAFile>false</loadDefaultCAFile>
            <verificationMode>strict</verificationMode>
        </client>
    </openSSL>
    <tcp_port>0</tcp_port>
    <tcp_port_secure>${CLICKHOUSE_PORT_TCP_SECURE}</tcp_port_secure>
</clickhouse>
XML

# The server name the server received on the connection of the query.
SNI_QUERY="SELECT tls_sni FROM system.processes WHERE query_id = queryID()"

function client()
{
    ${CLICKHOUSE_CLIENT_BINARY} --config-file="$DIR/client.xml" --port "${CLICKHOUSE_PORT_TCP_SECURE}" --secure "$@" 2>&1
}

client --host localhost -q "SELECT 1"
# The server name is under the host, as in `<routing-value>.sticky.<host>`: the certificate for the host is accepted.
client --host localhost --tls-sni-override a.b.localhost -q "$SNI_QUERY"
# The server name is not under the host: only a certificate for the server name is accepted.
client --host localhost --tls-sni-override a.b.example.com -q "SELECT 1" | grep -o -m1 'Unacceptable certificate from localhost (server name a.b.example.com)'

# Without --port and --secure the client probes tcp_port and tcp_port_secure and reuses the socket that
# answered. Port 0 always refuses, so it is the secure one.
function probe()
{
    ${CLICKHOUSE_CLIENT_BINARY} --config-file="$DIR/client.xml" --host localhost "$@" 2>&1
}

probe --tls-sni-override a.b.localhost --log-level=trace -q "$SNI_QUERY" | grep -o -e '^a\.b\.localhost$' -e 'Reusing the connection'
# Without the server name on the reused socket, the certificate for the host would be accepted.
probe --tls-sni-override a.b.example.com -q "SELECT 1" | grep -o -m1 'server name a.b.example.com'

# A TLS endpoint of the test's own, with a certificate that names neither `localhost` nor the server names below.
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$DIR/other.key" -out "$DIR/other.crt" -days 1 \
    -subj "/CN=other.test" -addext "subjectAltName=DNS:other.test,DNS:0" 2>/dev/null >/dev/null
openssl s_server -accept 0 -cert "$DIR/other.crt" -key "$DIR/other.key" -www > "$DIR/s_server.log" 2>&1 &
SERVER_PID=$!
for _ in {1..40}; do
    PORT=$(grep -oE 'ACCEPT .*:[0-9]+' "$DIR/s_server.log" | grep -oE '[0-9]+$' | head -1)
    [ -n "$PORT" ] && break
    sleep 0.5
done

cat > "$DIR/other.xml" <<XML
<clickhouse>
    <openSSL>
        <client>
            <caConfig>$DIR/other.crt</caConfig>
            <loadDefaultCAFile>false</loadDefaultCAFile>
            <verificationMode>strict</verificationMode>
        </client>
    </openSSL>
</clickhouse>
XML

function other()
{
    ${CLICKHOUSE_CLIENT_BINARY} --config-file="$DIR/other.xml" --port "$PORT" --secure --connect_timeout 5 --handshake_timeout_ms 5000 --receive_timeout 5 --send_timeout 5 "$@" -q "SELECT 1" 2>&1 \
        | grep -o -m1 'Unacceptable certificate from [^:]*'
}

# The server name is under the host, but the certificate names neither of them.
other --host localhost --tls-sni-override a.localhost
# `0` is the IP address 0.0.0.0, which has no names under it, although the certificate names `0`.
other --host 0 --tls-sni-override x.0
