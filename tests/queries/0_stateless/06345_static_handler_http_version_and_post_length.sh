#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `StaticRequestHandler::handleRequest` (src/Server/StaticRequestHandler.cpp) takes two decisions
# before it writes the configured response, and each of them is visible in the answer itself.
#
# The answer is sent chunked only when the request is HTTP/1.1. An HTTP/1.0 request has to be
# answered without `Transfer-Encoding`, because the chunked transfer coding does not exist before
# HTTP/1.1: RFC 9112 section 7.1, "A server MUST NOT send a response containing Transfer-Encoding
# unless the corresponding request indicates HTTP/1.1 (or later)". The body is the same either way.
#
# A POST that carries neither `Content-Length` nor `Transfer-Encoding: chunked` has no
# determinable body length, and is refused with 411 Length Required (RFC 9110 section 15.5.12);
# ClickHouse names that error `HTTP_LENGTH_REQUIRED`. Poco does not detect the case by itself,
# hence the explicit check in the handler. A POST that does carry either of the two headers is
# answered normally, with the status and the content that the rule configures: the `static` section
# of docs/concepts/features/connect-to-clickhouse/protocols/http/index.mdx.
#
# A configured rule is the only way to reach this handler with a POST at all: the built-in `/` and
# `/ping` rules that `<defaults/>` adds are registered with `allowGetAndHeadRequest()`
# (src/Server/HTTPHandlerFactory.cpp), whose filter admits GET and HEAD only. The section is
# reached through `--config-file` plus `SYSTEM START LISTEN HTTP`, as in
# 04935_local_http_handler_config_error.sh. `http_port` is 0 (OS-assigned) behind one explicit
# `listen_host`, so concurrent copies of this test cannot collide on a port.

PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
CONFIG="${PREFIX}.config.xml"
LOGS="${PREFIX}.logs"
HOLD="${PREFIX}.hold"
BODY="${PREFIX}.body"
HEADERS="${PREFIX}.headers"

cat > "$CONFIG" <<'XML'
<clickhouse>
    <listen_host>127.0.0.1</listen_host>
    <http_port>0</http_port>
    <http_handlers>
        <rule>
            <url>/static_rule</url>
            <methods>GET,POST</methods>
            <handler>
                <type>static</type>
                <status>200</status>
                <response_content>Hello.</response_content>
            </handler>
        </rule>
        <defaults/>
    </http_handlers>
</clickhouse>
XML

# This script alone controls the lifetime of the listener, not a timer: after
# `SYSTEM START LISTEN HTTP` the instance runs one query that reads a named pipe, so the listener
# stays bound for exactly as long as the script holds the write end of that pipe open. The
# assigned port is reported by the instance itself, on the log stream that `--send_logs_level`
# turns on, and it is read through a pipe rather than polled: the requests begin exactly when the
# listener is up, and none of them can race the shutdown, however slow the machine is.
rm -f "$LOGS" "$HOLD"
mkfifo "$LOGS" "$HOLD"
$CLICKHOUSE_LOCAL --config-file "$CONFIG" --send_logs_level=information --query "
    SYSTEM START LISTEN HTTP;
    SELECT count() FROM file('${HOLD}', LineAsString) FORMAT Null;
" > /dev/null 2> "$LOGS" &
listener=$!
# shellcheck disable=SC2064
trap "kill ${listener} 2>/dev/null; rm -f '$CONFIG' '$LOGS' '$HOLD' '$BODY' '$HEADERS'" EXIT

port=""
exec 3< "$LOGS"
while read -r -u 3 log_line; do
    case "$log_line" in
        *'Listening for http://127.0.0.1:'*) port="${log_line##*:}"; break ;;
    esac
done
if ! [[ "$port" =~ ^[0-9]+$ ]]; then
    echo "FAIL: the instance reported no listening HTTP port"
    exit 1
fi
# The rest of the log stream is consumed so that the instance never blocks on a full pipe.
cat <&3 > /dev/null &
exec 4> "$HOLD"

# Sends one request to the configured url and reports the protocol version of the answer, its
# status code, whether it was chunked, and its decoded body -- for a refused request, the name of
# the error code instead of the message. The protocol version is taken from the status line that
# the server sent, not from curl, so the report does not depend on the curl version.
request() {
    local description="$1"
    shift
    local code version chunked=0 payload
    code=$($CLICKHOUSE_CURL -o "$BODY" -D "$HEADERS" -w '%{http_code}' "$@" "http://127.0.0.1:${port}/static_rule")
    version=$(sed -n '1s|^HTTP/\([0-9.]*\).*|\1|p' "$HEADERS")
    grep -q -i '^Transfer-Encoding: *chunked' "$HEADERS" && chunked=1
    if grep -q 'HTTP_LENGTH_REQUIRED' "$BODY"; then
        payload=HTTP_LENGTH_REQUIRED
    else
        payload=$(cat "$BODY")
    fi
    echo "${description}: HTTP/${version} ${code} chunked=${chunked} ${payload}"
}

request 'GET, HTTP/1.1'
request 'GET, HTTP/1.0' --http1.0
request 'POST with Content-Length' --data-raw 'x'
request 'POST with chunked transfer encoding' -H 'Transfer-Encoding: chunked' --data-raw 'x'
request 'POST without either header' -X POST

# Every request has been answered: release the pipe that holds the listener open and wait for the
# instance to go.
exec 4>&-
wait "$listener" 2>/dev/null
