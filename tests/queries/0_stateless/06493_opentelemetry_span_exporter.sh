#!/usr/bin/env bash

# The OpenTelemetry spans of all recorded traces are sent to an OTLP/HTTP endpoint; the `sampled` flag of the incoming
# trace is not consulted. A request that is answered with 503 is sent again after `Retry-After`. A query with invalid
# UTF-8, quotes and control characters does not make the request an invalid JSON. An unavailable endpoint does not
# delay a query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_opentelemetry_span_exporter"
rm -rf "$DIR"
mkdir -p "$DIR/data" "$DIR/requests"

free_port()
{
    python3 -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()
"
}

# Runs the command until it succeeds or the time is out.
wait_for()
{
    local deadline=$((SECONDS + $1))
    shift
    while [ $SECONDS -lt $deadline ]; do
        "$@" && return 0
        sleep 0.1
    done
    return 1
}

# The receiver of OTLP/HTTP: stores every request; the first one is answered with 503 and `Retry-After`, the rest with 200.
RECEIVER_PORT=$(free_port)
python3 - "$DIR" "$RECEIVER_PORT" <<'EOF' &
import gzip, http.server, os, sys

directory, port = sys.argv[1], int(sys.argv[2])

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        requests = os.path.join(directory, "requests")
        n = len(os.listdir(requests))
        with open(os.path.join(requests, str(n)), "wb") as f:
            f.write(body)
        self.send_response(503 if n == 0 else 200)
        if n == 0:
            self.send_header("Retry-After", "1")
        self.send_header("Content-Length", "0")
        self.end_headers()
        if n == 2:
            # Closed without telling the client: its next request has to be sent again over a new connection.
            self.close_connection = True

    def log_message(self, *args):
        pass

http.server.HTTPServer(("127.0.0.1", port), Handler).serve_forever()
EOF
RECEIVER_PID=$!

PORT=$(free_port)
cat > "$DIR/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><log>$DIR/server.log</log><console>0</console><async>true</async></logger>
    <path>$DIR/data/</path>
    <tcp_port>$PORT</tcp_port>
    <opentelemetry_span_log/>
    <opentelemetry_exporter>
        <endpoint>http://127.0.0.1:$RECEIVER_PORT/v1/traces</endpoint>
        <flush_interval_milliseconds>200</flush_interval_milliseconds>
        <timeout_milliseconds>2000</timeout_milliseconds>
    </opentelemetry_exporter>
    <users><default><password></password><profile>default</profile><quota>default</quota></default></users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF

"$CLICKHOUSE_BINARY" server --config-file "$DIR/config.xml" </dev/null > "$DIR/stdout.log" 2>&1 &
SERVER_PID=$!

function finish()
{
    [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null && wait "$SERVER_PID" 2>/dev/null
    [ -n "$RECEIVER_PID" ] && kill "$RECEIVER_PID" 2>/dev/null && wait "$RECEIVER_PID" 2>/dev/null
    rm -rf "$DIR"
}
trap finish EXIT

if ! wait_for 90 "$CLICKHOUSE_BINARY" client --port "$PORT" --query "SELECT 1" > /dev/null 2>&1; then
    echo "the server did not start:"
    tail -n 20 "$DIR/stdout.log" "$DIR/server.log" 2>/dev/null
    exit 1
fi

T1=0af7651916cd43dd8448eb211c80319c
T2=0af7651916cd43dd8448eb211c80319d
T3=0af7651916cd43dd8448eb211c80319e
S1=b7ad6b7169203331

"$CLICKHOUSE_BINARY" client --port "$PORT" --opentelemetry-traceparent "00-$T1-$S1-01" --query "SELECT 1 /* flag 01 */"
"$CLICKHOUSE_BINARY" client --port "$PORT" --opentelemetry-traceparent "00-$T2-$S1-00" --query "SELECT 2 /* flag 00 */"

# The first request is answered with 503; the same spans come again after `Retry-After`, and are accepted then.
wait_for 60 test -f "$DIR/requests/1"

"$CLICKHOUSE_BINARY" client --port "$PORT" --opentelemetry-traceparent "00-$T3-$S1-01" --query "SELECT length(s) FROM (SELECT '$(printf '\xff\xfe\x01\x22\\\\')' AS s) /* \"quoted\", \\backslash, a control character
and a newline in the comment */"
has_t3()
{
    grep -q "$T3" "$DIR/requests/"* 2>/dev/null
}
wait_for 60 has_t3

# A query that fails at runtime is exported too, with the attributes of the exception.
T4=0af7651916cd43dd8448eb211c80319f
"$CLICKHOUSE_BINARY" client --port "$PORT" --opentelemetry-traceparent "00-$T4-$S1-01" --query "SELECT intDiv(1, 0)" > /dev/null 2>&1 && echo "the query did not fail" || echo "the query failed as expected"
has_t4()
{
    grep -q "$T4" "$DIR/requests/"* 2>/dev/null
}
wait_for 60 has_t4

# An unavailable endpoint does not delay a query.
kill "$RECEIVER_PID" && wait "$RECEIVER_PID" 2>/dev/null
RECEIVER_PID=
"$CLICKHOUSE_BINARY" client --port "$PORT" --opentelemetry-traceparent "00-$T3-$S1-01" --query "SELECT 3"

kill "$SERVER_PID"
wait "$SERVER_PID"
echo "server exit code: $?"
SERVER_PID=
# Two retries are logged: the rejected first request and the stopped endpoint; a connection closed silently in
# between is retried over a new one without a log line.
echo "retry warnings in the server log: $(grep -c "Cannot export" "$DIR/server.log")"

python3 - "$DIR" "$T1" "$T2" "$T3" "$T4" "$S1" <<'EOF'
import json, os, re, sys

directory, t1, t2, t3, t4, client_span = sys.argv[1:7]
requests = sorted(os.listdir(os.path.join(directory, "requests")), key=int)
hex32, hex16 = re.compile(r"^[0-9a-f]{32}$"), re.compile(r"^[0-9a-f]{16}$")
spans_of = {}

for name in requests:
    with open(os.path.join(directory, "requests", name), "rb") as f:
        data = json.loads(f.read())
    resource = data["resourceSpans"][0]["resource"]["attributes"]
    assert ("service.name", "clickhouse-server") in [(a["key"], a["value"].get("stringValue")) for a in resource], resource
    scope_spans = data["resourceSpans"][0]["scopeSpans"]
    assert [s["scope"]["name"] for s in scope_spans] == ["clickhouse-server"], scope_spans
    spans_of[name] = [span for scope in scope_spans for span in scope["spans"]]
    for span in spans_of[name]:
        assert hex32.match(span["traceId"]), span
        assert hex16.match(span["spanId"]), span
        assert "parentSpanId" not in span or hex16.match(span["parentSpanId"]), span
        assert int(span["endTimeUnixNano"]) >= int(span["startTimeUnixNano"]) > 1_700_000_000_000_000_000, span
        for attribute in span["attributes"]:
            assert set(attribute) == {"key", "value"} and len(attribute["value"]) == 1, attribute
            assert set(attribute["value"]) <= {"stringValue", "intValue", "doubleValue", "boolValue"}, attribute

assert len(requests) >= 4, requests
span_ids = lambda spans: sorted(s["spanId"] for s in spans)
assert span_ids(spans_of[requests[0]]) == span_ids(spans_of[requests[1]]), "the retried request differs"
assert t1 in {s["traceId"] for s in spans_of[requests[0]]}, "the first request is not the rejected batch"

spans = [span for name in requests for span in spans_of[name]]
traces = {s["traceId"] for s in spans}
assert {t1, t2, t3, t4} <= traces, ("not every trace is exported", sorted(traces))
span_ids = {s["spanId"] for s in spans}
for span in spans:
    assert "parentSpanId" not in span or span["parentSpanId"] in span_ids | {client_span}, span
# The kinds are the values of OTLP: 1 is internal, 2 is server.
kinds = {(s["traceId"], s["name"]): s["kind"] for s in spans}
assert (kinds[t1, "TCPHandler"], kinds[t1, "query"]) == (2, 1), kinds
assert any(a["key"] == "clickhouse.exception_code" and "intValue" in a["value"] for s in spans if s["traceId"] == t4 for a in s["attributes"]), "no exception code of the failed query"
statements = lambda trace_id: [a["value"]["stringValue"] for s in spans if s["traceId"] == trace_id
                               for a in s["attributes"] if a["key"] == "db.statement"]
assert any("flag 01" in s for s in statements(t1)), statements(t1)
# The statement with invalid UTF-8, a quote, a backslash, a control character and a newline is still a valid JSON string.
assert any("newline in the comment" in s and "\ufffd" in s and '"quoted"' in s and "\\backslash" in s and "\x01" in s and "\n" in s
           for s in statements(t3)), statements(t3)
print("requests: 4 or more; the 503'd request is sent again; the traces with both flags are exported")
EOF
