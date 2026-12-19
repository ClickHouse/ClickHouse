#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the secure ports (`https_port`, `tcp_port_secure`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `Host` header of an HTTP request and the server name of the TLS SNI extension tell under which
# host name the client addressed the server. They are available as `http_host` and `tls_sni` in
# `system.processes`, `system.query_log` and `system.session_log`, and are forwarded to the shards
# of a distributed query.

# The server is addressed under host names that are unique to this run of the test.
SUFFIX="${CLICKHOUSE_DATABASE//_/-}.test"

# The values contain the name of the test database and the ports of the server: make them stable.
NORMALIZED="
    replaceOne(replaceOne(replaceOne(http_host, '.${SUFFIX}', ''), ':${CLICKHOUSE_PORT_HTTPS}', ':https_port'), ':${CLICKHOUSE_PORT_HTTP}', ':http_port') AS host,
    replaceOne(tls_sni, '.${SUFFIX}', '') AS sni"

# What a query sees about itself.
OWN_VALUES="SELECT ${NORMALIZED} FROM system.processes WHERE query_id = queryID()"

# What a shard sees about the query that it got from the initiator. The `DESC` that `remote` sends first can still
# be listed there, so the query on the shard reads its own entry.
function values_on_shard()
{
    echo "SELECT ${NORMALIZED} FROM $1('127.0.0.2', system.processes) WHERE initial_query_id = initialQueryID() AND NOT is_initial_query AND query_id = queryID()"
}

function url_path()
{
    echo "/?${CLICKHOUSE_URL_PARAMS}&query_id=${CLICKHOUSE_DATABASE}_$1"
}

# Sends a query over HTTP or HTTPS under the given host name: `curl` connects to the test server,
# and takes the `Host` header and the SNI from the URL.
function http_query()
{
    local scheme=$1 port=$2 name=$3 query_id=$4 query=$5
    shift 5
    ${CLICKHOUSE_CURL} -sSk --connect-to "${name}:${port}:${CLICKHOUSE_HOST}:${port}" "$@" \
        "${scheme}://${name}:${port}$(url_path "${query_id}")" -d "${query}"
}

echo "HTTP"
http_query http "${CLICKHOUSE_PORT_HTTP}" "plain.${SUFFIX}" http "${OWN_VALUES}"

echo "HTTPS"
http_query https "${CLICKHOUSE_PORT_HTTPS}" "secure.${SUFFIX}" https "${OWN_VALUES}"

echo "HTTPS, the Host header differs from the SNI"
http_query https "${CLICKHOUSE_PORT_HTTPS}" "sni.${SUFFIX}" https_other_host "${OWN_VALUES}" -H "Host: other.${SUFFIX}"

echo "HTTPS, no SNI"
# `curl` does not send the SNI for an IP address.
http_query https "${CLICKHOUSE_PORT_HTTPS}" "127.0.0.1" https_no_sni "${OWN_VALUES}"

echo "HTTPS, a resumed TLS 1.2 session"
# A connection that resumes a session of TLS 1.2 gets the server name from the session, where the server
# keeps it only if it accepted the name in the first handshake.
python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_HTTPS}" "resumed.${SUFFIX}" \
    "$(url_path https_resumed_1)" "$(url_path https_resumed_2)" "${OWN_VALUES}" <<'EOF'
import socket
import ssl
import sys

host, port, name, first_path, second_path, query = sys.argv[1:]

context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
context.check_hostname = False
context.verify_mode = ssl.CERT_NONE
context.maximum_version = ssl.TLSVersion.TLSv1_2


def request(path, session):
    body = query.encode()
    with socket.create_connection((host, int(port)), timeout=120) as connection:
        with context.wrap_socket(connection, server_hostname=name, session=session) as tls:
            tls.sendall(f"POST {path} HTTP/1.0\r\nHost: {name}\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
            response = b""
            while True:
                chunk = tls.recv(65536)
                if not chunk:
                    break
                response += chunk
            result = response.split(b"\r\n\r\n", 1)[1].decode().strip()
            print(f"resumed: {tls.session_reused}\t{result}")
            return tls.session


request(second_path, request(first_path, None))
EOF

echo "Native"
${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_DATABASE}_native" -q "${OWN_VALUES}"

echo "Native, secure"
${CLICKHOUSE_CLIENT_SECURE} --tls-sni-override "native.${SUFFIX}" --query_id "${CLICKHOUSE_DATABASE}_native_secure" -q "${OWN_VALUES}"

echo "HTTPS, on a shard"
http_query https "${CLICKHOUSE_PORT_HTTPS}" "shard.${SUFFIX}" https_shard "$(values_on_shard remote)"

echo "Native, secure, on a shard"
${CLICKHOUSE_CLIENT_SECURE} --tls-sni-override "native-shard.${SUFFIX}" --query_id "${CLICKHOUSE_DATABASE}_native_secure_shard" -q "$(values_on_shard remote)"

echo "Native, on a shard reached over TLS"
# The SNI of the connection between the servers is not the one of the initial query.
${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_DATABASE}_native_shard_secure" -q "$(values_on_shard remoteSecure)"

# The entry of an HTTP query gets to the query log after the response is sent: wait for the entries
# of all the queries above and of the queries that three of them sent to the shard.
for _ in $(seq 1 60)
do
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log, session_log"
    count=$(${CLICKHOUSE_CLIENT} -q "
        SELECT uniqExact(is_initial_query, initial_query_id) FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_kind = 'Select'
            AND initial_query_id LIKE '${CLICKHOUSE_DATABASE}\\_%'
            AND (current_database = currentDatabase() OR NOT is_initial_query)")
    [ "$count" -ge 14 ] && break
    sleep 0.5
done

echo "Query log"
${CLICKHOUSE_CLIENT} -q "
    SELECT replaceOne(query_id, '${CLICKHOUSE_DATABASE}_', ''), interface, is_secure, ${NORMALIZED}
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
        AND query_id LIKE '${CLICKHOUSE_DATABASE}\\_%'
    ORDER BY ALL"

echo "Query log, on a shard"
${CLICKHOUSE_CLIENT} -q "
    SELECT DISTINCT replaceOne(initial_query_id, '${CLICKHOUSE_DATABASE}_', ''), interface, ${NORMALIZED}
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_kind = 'Select' AND NOT is_initial_query
        AND initial_query_id LIKE '${CLICKHOUSE_DATABASE}\\_%'
    ORDER BY ALL"

echo "Session log"
${CLICKHOUSE_CLIENT} -q "
    SELECT DISTINCT interface, ${NORMALIZED}
    FROM system.session_log
    WHERE event_date >= yesterday() AND type = 'LoginSuccess'
        AND (endsWith(tls_sni, '.${SUFFIX}') OR position(http_host, '.${SUFFIX}') > 0)
    ORDER BY ALL"
