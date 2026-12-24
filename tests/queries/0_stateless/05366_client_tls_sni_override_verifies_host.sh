#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"
mkdir -p "$DIR"
trap 'rm -rf "$DIR"' EXIT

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
