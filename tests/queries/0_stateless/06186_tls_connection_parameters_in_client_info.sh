#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the secure ports (`https_port`, `tcp_port_secure`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The TLS protocol version, cipher suite and key exchange group negotiated on the connection that the server
# received a query through are available as `tls_version`, `tls_cipher` and `tls_group` in `system.processes`,
# `system.query_log` and `system.session_log`. Unlike `tls_sni`, they are not forwarded to the shards of a
# distributed query: there they describe the connection from the initiator.

# The connections are told apart by the SNI, under host names that are unique to this run of the test.
SUFFIX="${CLICKHOUSE_DATABASE//_/-}.test"

# The native protocol, both of `clickhouse-client` and between the servers, negotiates its own defaults,
# which depend on the version of OpenSSL: for it, only check that a cipher suite and a group are recorded.
NORMALIZED="
    tls_version,
    if(interface = 'TCP', toString(tls_cipher LIKE 'TLS\\_%'), tls_cipher),
    if(interface = 'TCP', toString(tls_group != ''), tls_group)"

# What a query sees about itself.
OWN_VALUES="SELECT ${NORMALIZED} FROM system.processes WHERE query_id = queryID()"

# What a shard sees about the query that it got from the initiator.
function values_on_shard()
{
    echo "SELECT ${NORMALIZED} FROM $1('127.0.0.2', system.processes) WHERE initial_query_id = initialQueryID() AND NOT is_initial_query AND query_id = queryID()"
}

function url_path()
{
    echo "/?${CLICKHOUSE_URL_PARAMS}&query_id=${CLICKHOUSE_DATABASE}_$1"
}

# Sends a query over HTTP or HTTPS: `curl` connects to the test server, and takes the SNI from the URL.
function http_query()
{
    local scheme=$1 port=$2 name=$3 query_id=$4 query=$5
    shift 5
    ${CLICKHOUSE_CURL} -sSk --connect-to "${name}:${port}:${CLICKHOUSE_HOST}:${port}" "$@" \
        "${scheme}://${name}:${port}$(url_path "${query_id}")" -d "${query}"
}

echo "HTTP"
http_query http "${CLICKHOUSE_PORT_HTTP}" "plain.${SUFFIX}" http "${OWN_VALUES}"

# The certificate of the test server has an RSA key. A single cipher suite and a single group are offered,
# so that the server has no choice.
echo "HTTPS, TLS 1.2"
http_query https "${CLICKHOUSE_PORT_HTTPS}" "tls12.${SUFFIX}" https_tls12 "${OWN_VALUES}" \
    --tlsv1.2 --tls-max 1.2 --ciphers ECDHE-RSA-AES128-GCM-SHA256 --curves P-256

echo "HTTPS, TLS 1.3"
http_query https "${CLICKHOUSE_PORT_HTTPS}" "tls13.${SUFFIX}" https_tls13 "${OWN_VALUES}" \
    --tlsv1.3 --tls13-ciphers TLS_AES_256_GCM_SHA384 --curves P-384

echo "Native"
${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_DATABASE}_native" -q "${OWN_VALUES}"

echo "Native, secure"
${CLICKHOUSE_CLIENT_SECURE} --tls-sni-override "native.${SUFFIX}" --query_id "${CLICKHOUSE_DATABASE}_native_secure" -q "${OWN_VALUES}"

echo "HTTPS, on a shard reached without TLS"
# The connection between the servers is not secure, whatever the connection of the initial query was.
http_query https "${CLICKHOUSE_PORT_HTTPS}" "shard.${SUFFIX}" https_shard "$(values_on_shard remote)" \
    --tlsv1.3 --tls13-ciphers TLS_AES_256_GCM_SHA384 --curves P-384

echo "Native, on a shard reached over TLS"
# The connection between the servers is secure, while the connection of the initial query is not.
${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_DATABASE}_native_shard_secure" -q "$(values_on_shard remoteSecure)"

# The entry of an HTTP query gets to the query log after the response is sent: wait for the entries
# of all the queries above and of the queries that two of them sent to the shard.
for _ in $(seq 1 60)
do
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log, session_log"
    count=$(${CLICKHOUSE_CLIENT} -q "
        SELECT uniqExact(is_initial_query, initial_query_id) FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_kind = 'Select'
            AND initial_query_id LIKE '${CLICKHOUSE_DATABASE}\\_%'
            AND (current_database = currentDatabase() OR NOT is_initial_query)")
    [ "$count" -ge 9 ] && break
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
    SELECT DISTINCT replaceOne(initial_query_id, '${CLICKHOUSE_DATABASE}_', ''), interface, is_secure, ${NORMALIZED}
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_kind = 'Select' AND NOT is_initial_query
        AND initial_query_id LIKE '${CLICKHOUSE_DATABASE}\\_%'
    ORDER BY ALL"

echo "Session log"
${CLICKHOUSE_CLIENT} -q "
    SELECT DISTINCT replaceOne(tls_sni, '.${SUFFIX}', ''), interface, ${NORMALIZED}
    FROM system.session_log
    WHERE event_date >= yesterday() AND type = 'LoginSuccess' AND endsWith(tls_sni, '.${SUFFIX}')
    ORDER BY ALL"
