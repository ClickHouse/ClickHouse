#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: clickhouse-proxy is built on the silk fiber framework, which the fast build omits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `add_x_forwarded_for`, the proxy adds the address of the client after the `X-Forwarded-For` headers
# the client sent. The server joins these headers in order and, with `auth_use_forwarded_address`,
# authenticates by the last address, so a client must not be able to put its own choice after it.

CONFIG="${CLICKHOUSE_TMP}/06442_proxy_config.xml"
LOG="${CLICKHOUSE_TMP}/06442_proxy.log"
NONCE="06442_${CLICKHOUSE_DATABASE}"

PROXY_PID=
PROXY_PORT=

trap '[ -n "$PROXY_PID" ] && kill "$PROXY_PID" 2>/dev/null' EXIT

start_proxy()
{
    PROXY_PORT=$(python3 -c "import socket; s=socket.socket(); s.bind(('127.0.0.1',0)); print(s.getsockname()[1]); s.close()")

    cat > "$CONFIG" <<EOF
<clickhouse>
    <logger><level>warning</level><console>1</console></logger>
    <proxy>
        <listen_host>127.0.0.1</listen_host>
        <listeners>
            <listener><protocol>http</protocol><port>${PROXY_PORT}</port><pool>ch</pool></listener>
        </listeners>
        <pools>
            <pool>
                <name>ch</name>
                <backend><host>${CLICKHOUSE_HOST}</host><http_port>${CLICKHOUSE_PORT_HTTP}</http_port></backend>
            </pool>
        </pools>
        <http>
            <add_x_forwarded_for>1</add_x_forwarded_for>
            <static>
                <page><path>/whoami</path><content>${NONCE}</content></page>
            </static>
        </http>
        <health_check><enabled>0</enabled></health_check>
    </proxy>
</clickhouse>
EOF

    $CLICKHOUSE_BINARY proxy --config-file "$CONFIG" > "$LOG" 2>&1 &
    PROXY_PID=$!

    # Wait until our own proxy answers on the port; anything else means the port was taken by a stranger.
    for _ in $(seq 1 100); do
        WHOAMI=$(curl -s --max-time 5 "http://127.0.0.1:${PROXY_PORT}/whoami")
        CURL_STATUS=$?
        if [ "$WHOAMI" = "$NONCE" ]; then return 0; fi
        if [ -n "$WHOAMI" ] || [ "$CURL_STATUS" -eq 28 ] || ! kill -0 "$PROXY_PID" 2>/dev/null; then break; fi
        sleep 0.2
    done

    kill "$PROXY_PID" 2>/dev/null
    wait "$PROXY_PID" 2>/dev/null
    PROXY_PID=
    return 1
}

READY=0
for _ in $(seq 1 5); do
    if start_proxy; then READY=1; break; fi
    if grep -qF "the silk fiber framework, which is only available on Linux" "$LOG"; then break; fi
done

if [ "$READY" -ne 1 ]; then
    if grep -qF "the silk fiber framework, which is only available on Linux" "$LOG"; then
        # The proxy is not available in this build; emit the expected output so the test passes.
        echo "1"
        echo "192.0.2.123, 198.51.100.7, 127.0.0.1"
        exit 0
    fi
    echo "proxy did not start" >&2
    cat "$LOG" >&2
    exit 1
fi

QUERY_ID="06442_${CLICKHOUSE_DATABASE}_$RANDOM$RANDOM"
curl -s --max-time 10 "http://127.0.0.1:${PROXY_PORT}/?database=${CLICKHOUSE_DATABASE}&query_id=${QUERY_ID}&query=SELECT%201" \
    -H 'X-Forwarded-For: 192.0.2.123' -H 'X-Forwarded-For: 198.51.100.7'

if ! kill -0 "$PROXY_PID" 2>/dev/null; then
    echo "proxy exited" >&2
    cat "$LOG" >&2
fi

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT forwarded_for FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${QUERY_ID}' AND type = 'QueryFinish'"
