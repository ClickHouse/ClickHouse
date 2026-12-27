#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the secure case needs `https_port`, which the fasttest configuration omits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two cases of the connection loop of the HTTP server, `HTTPServerConnection::run` in
# src/Server/HTTP/HTTPServerConnection.cpp.
#
# 1. A client that opens an HTTP connection and then sends no request at all must not hold a server
#    thread forever: the server waits `http_receive_timeout` for the first request and then closes
#    the connection without sending anything back. Such a connection is accounted as an error case
#    (`HTTPServerConnectionsReset`, described in `system.events` as "Server closes connection") and
#    not as a keep-alive expiry (`HTTPServerConnectionsExpired`). The comment on the increment states
#    that intent; the event descriptions are src/Common/ProfileEvents.cpp.
# 2. A response over the secure port carries the `Strict-Transport-Security` header only when the
#    setting `hsts_max_age` is above zero - src/Core/Settings.cpp documents it as "Expired time for
#    HSTS. 0 means disable HSTS.", and zero is its default. It is read from the global context of the
#    server, so the test configuration leaves HSTS disabled and a secure response must not carry the
#    header, while the query over that connection still answers normally.

# Case 1. `clickhouse-local` builds its HTTP server parameters from its own `http_receive_timeout`
# (programs/local/LocalServer.cpp), so the wait can be shortened without a server config file, and
# the listener takes an OS-assigned port (`--http_port 0`), which keeps this parallel-safe. The
# process is private to this test, so the counters below describe only its own connections.

IN_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.stdin"
OUT_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.stdout"
RESPONSE_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.response"
HEADERS_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers"
rm -f "$IN_FIFO" "$OUT_FIFO" "$RESPONSE_FILE" "$HEADERS_FILE"
mkfifo "$IN_FIFO" "$OUT_FIFO"

# Both pipes are opened read-write so that neither `exec` blocks on the missing other end, and so
# that the listener never reads the end of its standard input: with `--interactive` it waits there
# once the queries below are done, which is what keeps it serving.
exec {keep_fd}<>"$IN_FIFO"
exec {out_fd}<>"$OUT_FIFO"

$CLICKHOUSE_LOCAL \
    --listen_host 127.0.0.1 \
    --http_port 0 \
    --tcp_port 0 \
    --http_receive_timeout 1 \
    --interactive \
    --query "SYSTEM START LISTEN HTTP; SELECT getServerPort('http_port') FORMAT TSVRaw" \
    <&"${keep_fd}" >&"${out_fd}" 2>/dev/null &
LOCAL_PID=$!

cleanup() {
    kill "$LOCAL_PID" 2>/dev/null
    wait "$LOCAL_PID" 2>/dev/null
    exec {keep_fd}>&- 2>/dev/null
    exec {out_fd}>&- 2>/dev/null
    rm -f "$IN_FIFO" "$OUT_FIFO" "$RESPONSE_FILE" "$HEADERS_FILE"
}
trap cleanup EXIT

# The bound port is published on standard output, so reading one line waits exactly as long as the
# listener needs to come up. The limit on that read only has to be finite.
IFS= read -r -t 60 PORT <&"${out_fd}"
case "$PORT" in
    '' | *[!0-9]*) echo "failed to start the HTTP listener"; exit 1 ;;
esac

# Open a connection, send nothing, and read it until the server closes it. `cat` ends on the end of
# the file, so a zero exit status means the connection was closed from the other side, while a
# server that kept it open would let `timeout` report its own status instead - that is the
# regression this guards against. The file has to stay empty as well: a connection that sent no
# request is answered with nothing at all, not even an error status.
exec {sock_fd}<>"/dev/tcp/127.0.0.1/${PORT}" || { echo "failed to connect to the HTTP port"; exit 1; }
closed=0
timeout 60 cat <&"${sock_fd}" > "$RESPONSE_FILE" 2>/dev/null && closed=1
exec {sock_fd}>&- 2>/dev/null

if [ "$closed" = 1 ] && [ ! -s "$RESPONSE_FILE" ]; then
    echo "closed_without_response 1"
else
    echo "closed_without_response 0"
fi

# The listener still serves, and its accounting is read over the only other connection it has ever
# seen: this one. `created` counts that connection too, while the counters of its own outcome are
# incremented only after its response has been produced, so they are all still zero here.
${CLICKHOUSE_CURL} -sS --max-time 60 "http://127.0.0.1:${PORT}/" --data-binary "
    SELECT
        sumIf(value, event = 'HTTPServerConnectionsCreated') AS created,
        sumIf(value, event = 'HTTPServerConnectionsReset') AS reset,
        sumIf(value, event = 'HTTPServerConnectionsExpired') AS expired,
        sumIf(value, event = 'HTTPServerConnectionsClosed') AS closed,
        sumIf(value, event = 'HTTPServerConnectionsPreserved') AS preserved,
        sumIf(value, event = 'HTTPServerConnectionsReused') AS reused,
        sumIf(value, event = 'HTTPServerConnectionsErrors') AS errors
    FROM system.events
    FORMAT TSVWithNames"

# Case 2. One query over the secure port of the server of the test run. The certificate of that
# server is self-signed, hence `-k`.
echo "secure_answer $(${CLICKHOUSE_CURL} -sSk --max-time 60 -D "$HEADERS_FILE" "${CLICKHOUSE_URL_HTTPS}" --data-binary 'SELECT 1')"
echo "secure_ok $(grep -c -i '^HTTP/1.1 200 OK' "$HEADERS_FILE")"
echo "hsts_headers $(grep -c -i '^Strict-Transport-Security:' "$HEADERS_FILE")"
