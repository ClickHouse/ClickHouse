#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Reads server-sent events of the kinds that AI models and Wikimedia send, from a local mock.

PORT_FILE=$(mktemp "./${CLICKHOUSE_DATABASE}.XXXXXX.port")

python3 -u - "$PORT_FILE" <<'EOF' &
import base64
import gzip
import json
import sys
from collections import Counter
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

OPENAI = b"""data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"Hello"},"finish_reason":null}]}

data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":" world"},"finish_reason":null}]}

data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]

"""

ANTHROPIC = b"""event: message_start
data: {"type":"message_start","message":{"id":"msg_1","role":"assistant"}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: ping
data: {"type": "ping"}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" world"}}

event: message_stop
data: {"type":"message_stop"}

"""

WIKIMEDIA = b""":ok

event: message
id: [{"topic":"eqiad.mediawiki.recentchange","partition":0,"timestamp":1767225600123},{"topic":"codfw.mediawiki.recentchange","partition":0,"offset":-1}]
data: {"$schema":"/mediawiki/recentchange/1.0.0","meta":{"domain":"en.wikipedia.org","stream":"mediawiki.recentchange"},"id":1001,"type":"edit","namespace":0,"title":"ClickHouse","bot":false,"length":{"old":100,"new":120},"wiki":"enwiki"}

event: message
id: [{"topic":"eqiad.mediawiki.recentchange","partition":0,"timestamp":1767225600456},{"topic":"codfw.mediawiki.recentchange","partition":0,"offset":-1}]
data: {"$schema":"/mediawiki/recentchange/1.0.0","meta":{"domain":"nl.wikipedia.org","stream":"mediawiki.recentchange"},"id":1002,"type":"new","namespace":0,"title":"Kolomgeori\\u00ebnteerde database","bot":true,"length":{"new":50},"wiki":"nlwiki"}

"""

# A byte order mark, comments, the three kinds of line breaks, two lines of data, no space after the colon, an event
# without data, an unknown field, a field without a colon, and an incomplete event at the end.
SYNTAX = (
    b'\xef\xbb\xbf: comment\r\nevent: crlf\r\nid: 1\r\ndata: {"x":\r\ndata: 1}\r\n\r\n'
    b'event: cr\rretry: 100\rdata: {"x": 2}\r\r'
    b':comment\ndata:{"x": 3}\n\n\n'
    b'event: without data\n\n'
    b'unknown: field\nevent\ndata: {"x": 4}\nid:  4\n\n'
    b'event: incomplete\ndata: {"x": 5}\n'
)

CSV_WITH_NAMES = b"data: x,y\ndata: 1,2\n\ndata: y,x\ndata: 4,3\n\n"


def packet(name, data):
    return b"event: " + name + b"\ndata: " + data + b"\n\n"


# The packets that ClickHouse sends when a query fails in the middle of a row.
FAILED = (
    packet(b"data", base64.b64encode(b'{"x": 1}\n'))
    + packet(b"progress", b'{"read_rows":"2"}')
    + packet(b"data", base64.b64encode(b'{"x": '))
    + packet(b"exception", b'{"exception":"Code: 395. DB::Exception: a \\"planned\\" failure"}')
)

# The structure cannot be inferred from these events.
MIXED_TYPES = b'data: {"title": "a", "wiki": "x", "params": [1]}\n\ndata: {"title": "b", "wiki": "y", "params": {"p": 1}}\n\n'

# The second row cannot be read.
BAD_ROW = b'data: {"x": 0}\n\ndata: {"x": bad}\n\ndata: {"x": 2}\n\ndata: {"x": 3}\n\n'

BROKEN_BASE64 = packet(b"data", base64.b64encode(b'{"x": 1}\n')) + packet(b"data", b"!not base64!")

# One more character after the padding.
TRAILING_BASE64 = packet(b"data", base64.b64encode(b'{"x": 10}\n') + b"A")

SSE = "text/event-stream"
CLICKHOUSE = "text/event-stream; charset=UTF-8; payload=base64"

RESPONSES = {
    "/health": ("text/plain", b"OK"),
    "/openai": (SSE, OPENAI),
    "/anthropic": (SSE, ANTHROPIC),
    "/wikimedia": (SSE, WIKIMEDIA),
    "/id=7/wikimedia": (SSE, WIKIMEDIA),
    "/detect": ("text/event-stream; charset=utf-8", WIKIMEDIA),
    "/syntax": (SSE, SYNTAX),
    "/csv_with_names": (SSE, CSV_WITH_NAMES),
    "/mixed_types": (SSE, MIXED_TYPES),
    "/bad_row": (SSE, BAD_ROW),
    "/arrays": (SSE, b"data: [5]\n\ndata: [6]\n\ndata: [DONE]\n\n"),
    "/compressed": (SSE, gzip.compress(WIKIMEDIA)),
    "/failed": (CLICKHOUSE, FAILED),
    "/broken_base64": (CLICKHOUSE, BROKEN_BASE64),
    "/trailing_base64": (CLICKHOUSE, TRAILING_BASE64),
}

requests = Counter()


class Handler(BaseHTTPRequestHandler):
    def respond(self, with_body):
        if self.path.startswith("/requests"):
            content_type, body = "text/plain", str(requests[self.path[len("/requests"):]]).encode()
        else:
            content_type, body = RESPONSES[self.path]
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        if self.path != "/broken_base64":
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if with_body:
            requests[self.path] += 1
            self.wfile.write(body)
            if self.path == "/broken_base64":
                # The query has to fail without waiting for the end of the stream.
                self.connection.settimeout(300)
                self.connection.recv(1)

    def do_GET(self):
        self.respond(True)

    def do_HEAD(self):
        requests["/head"] += 1
        self.respond(False)

    def read_body(self):
        if self.headers.get("Transfer-Encoding") != "chunked":
            return self.rfile.read(int(self.headers.get("Content-Length", 0)))
        body = b""
        while size := int(self.rfile.readline(), 16):
            body += self.rfile.read(size)
            self.rfile.readline()
        self.rfile.readline()
        return body

    # Answers with the words of the last message, one in each event.
    def do_POST(self):
        words = json.loads(self.read_body())["messages"][-1]["content"].split()
        events = [json.dumps({"choices": [{"index": 0, "delta": {"content": word}}]}) for word in words]
        body = "".join(f"data: {event}\n\n" for event in events + ["[DONE]"]).encode()
        requests[self.path] += 1
        self.send_response(200)
        self.send_header("Content-Type", SSE)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.path == "/interrupted":
            self.close_connection = True
            return
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class Server(ThreadingTCPServer):
    daemon_threads = True

    def handle_error(self, *args):
        pass


server = Server(("127.0.0.1", 0), Handler)
with open(sys.argv[1], "w") as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
EOF
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null; wait $SERVER_PID 2>/dev/null; rm -f "$PORT_FILE"' EXIT

for _ in {1..300}; do [[ -s "$PORT_FILE" ]] && break; sleep 0.1; done
URL="http://127.0.0.1:$(cat "$PORT_FILE")"
for _ in {1..300}; do curl -sS "$URL/health" -o /dev/null 2>/dev/null && break; sleep 0.1; done

CLIENT="$CLICKHOUSE_CLIENT --framing_input_format EventStream"

echo "--- OpenAI"
$CLIENT --query "SELECT choices[1].delta.content AS content, choices[1].finish_reason AS reason FROM url('$URL/openai', JSONEachRow, 'choices Array(Tuple(delta Tuple(content String), finish_reason Nullable(String)))')"
$CLIENT --query "SELECT count(), arrayStringConcat(groupArray(choices[1].delta.content)) FROM url('$URL/openai', JSONEachRow) SETTINGS max_threads = 1"
echo "--- an end mark that the format can read is a row"
$CLIENT --query "SELECT line FROM url('$URL/openai', LineAsString) WHERE line NOT LIKE '{%'"

echo "--- a request with a body"
STRUCTURE="'choices Array(Tuple(delta Tuple(content String)))'"
HEADERS="headers('Content-Type' = 'application/json')"
BODY="body('{\"model\": \"m\", \"stream\": true, \"messages\": [{\"role\": \"user\", \"content\": \"Hello world\"}]}')"
$CLIENT --query "SELECT choices[1].delta.content FROM url('$URL/chat', JSONEachRow, $STRUCTURE, $HEADERS, $BODY)"
curl -sS "$URL/requests/chat"
echo
$CLIENT --query "SELECT choices[1].delta.content FROM url('$URL/chat', JSONEachRow, $HEADERS, $BODY)"
curl -sS "$URL/requests/chat"
echo
$CLIENT --query "
    SELECT choices[1].delta.content
    FROM url('$URL/chat', JSONEachRow, $STRUCTURE, body(
        SELECT 'm' AS model, [(('user', 'one two')::Tuple(role String, content String))] AS messages, true AS stream FORMAT JSONEachRow))"

echo "--- a request with a body is not sent again after it was answered"
$CLIENT --query "
    SELECT * FROM url('$URL/interrupted', JSONEachRow, $STRUCTURE, $HEADERS, $BODY)
    SETTINGS http_max_tries = 3, http_retry_initial_backoff_ms = 10" 2>&1 | grep -o -m1 'The event stream was interrupted'
curl -sS "$URL/requests/interrupted"
echo

echo "--- Anthropic"
$CLIENT --query "SELECT event, type, delta.text FROM url('$URL/anthropic', JSONEachRow, 'type String, delta Tuple(text String)')"
$CLIENT --query "SELECT event, data, * FROM url('$URL/anthropic', JSONEachRow, 'type String') WHERE event = 'ping'"

echo "--- the number of rows does not depend on the columns"
$CLIENT --query "SELECT count() FROM url('$URL/anthropic', JSONEachRow, 'type String')"
$CLIENT --query "SELECT count() FROM (SELECT event FROM url('$URL/anthropic', JSONEachRow, 'type String'))"
$CLIENT --query "SELECT count() FROM url('$URL/anthropic', JSONEachRow, 'type String') WHERE event = 'content_block_delta'"

echo "--- Wikimedia"
$CLIENT --query "SELECT event, id, title, wiki, JSONExtractInt(_id, 1, 'timestamp') FROM url('$URL/wikimedia', JSONEachRow)"
$CLIENT --query "DESCRIBE url('$URL/wikimedia', JSONEachRow)" | cut -f 1,2 | grep -E '^(_?event|_?id|title)\b'

echo "--- one request to detect the format"
$CLIENT --query "DESCRIBE url('$URL/detect')" | grep -c .
curl -sS "$URL/requests/detect"
echo

echo "--- both names are taken"
$CLIENT --query "SELECT id, _id FROM url('$URL/wikimedia', JSONEachRow, 'id UInt64, _id String')"

echo "--- a column of the data and of the path"
$CLIENT --query "SELECT id, _id LIKE '[%', title FROM url('$URL/id=7/wikimedia', JSONEachRow, 'title String') WHERE id = 7 AND _id != '' SETTINGS use_hive_partitioning = 1"

echo "--- the syntax of events"
$CLIENT --query "SELECT x, event, id, retry, data FROM url('$URL/syntax', JSONEachRow, 'x UInt8')"

echo "--- a header in every event"
$CLIENT --query "SELECT x, y, data FROM url('$URL/csv_with_names', CSVWithNames, 'x UInt8, y UInt8')"
$CLIENT --query "DESCRIBE url('$URL/csv_with_names', CSVWithNames)" | cut -f 1,2
$CLIENT --query "SELECT x, y FROM url('$URL/csv_with_names', CSVWithNames)"

echo "--- a row that looks like a header is a row"
$CLIENT --query "SELECT * FROM url('$URL/csv_with_names', CSV, 'x String, y String')"
$CLIENT --query "SELECT * FROM url('$URL/csv_with_names', TSV, '\`x,y\` String')"
# No event ends with a line feed.
$CLIENT --query "
    SELECT * FROM url('$URL/csv_with_names', CustomSeparated, '\`x,y\` String')
    SETTINGS format_custom_row_after_delimiter = '', format_custom_row_between_delimiter = '\n'"
$CLIENT --query "DESCRIBE url('$URL/csv_with_names', CSV)" | cut -f 1,2

echo "--- the numbers of the rows are not known"
$CLIENT --query "SELECT _row_number, title FROM url('$URL/wikimedia', JSONEachRow, 'title String') ORDER BY title"

echo "--- a row that cannot be read is skipped"
$CLIENT --query "SELECT x FROM url('$URL/bad_row', JSONEachRow, 'x UInt8') ORDER BY x SETTINGS input_format_allow_errors_num = 1"
$CLIENT --query "SELECT x FROM url('$URL/arrays', JSONCompactEachRow, 'x UInt8') ORDER BY x SETTINGS input_format_allow_errors_num = 1"

echo "--- a compressed stream"
$CLIENT --query "SELECT event, title FROM url('$URL/compressed', JSONEachRow, 'title String', 'gzip')"
$CLIENT --query "DESCRIBE url('$URL/compressed', JSONEachRow, 'auto', 'gzip')" | grep -c .

echo "--- defaults"
$CLIENT --query "SELECT event, type, kind FROM url('$URL/anthropic', JSONEachRow, 'type String, kind String DEFAULT upper(type)') LIMIT 1"

echo "--- INSERT SELECT"
$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS edits;
    DROP TABLE IF EXISTS edits_all;
    CREATE TABLE edits (kind String, position String, title String) ENGINE = MergeTree ORDER BY title;
    CREATE TABLE edits_all (title String, wiki LowCardinality(String)) ENGINE = MergeTree ORDER BY title;"
for select in \
    "SELECT event, _id, title FROM url('$URL/wikimedia', JSONEachRow)" \
    "SELECT u.event, u._id, u.title FROM url('$URL/wikimedia', JSONEachRow) AS u"
do
    $CLIENT --query "INSERT INTO edits $select"
    $CLICKHOUSE_CLIENT --query "
        SELECT kind, position LIKE '[{\"topic\"%', title FROM edits ORDER BY title;
        TRUNCATE TABLE edits;"
done
$CLIENT --query "INSERT INTO edits_all SELECT * FROM url('$URL/wikimedia', JSONEachRow)"
$CLICKHOUSE_CLIENT --query "
    SELECT * FROM edits_all ORDER BY title;
    TRUNCATE TABLE edits_all;"

echo "--- INSERT SELECT, a column of the data that has the name of a field"
$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS chunks;
    CREATE TABLE chunks (chunk String, object String, choices String) ENGINE = MergeTree ORDER BY chunk;"
for select in \
    "SELECT title, wiki FROM url('$URL/wikimedia', JSONEachRow) WHERE id = 1002" \
    "SELECT title, wiki FROM url('$URL/wikimedia', JSONEachRow) AS u WHERE u.id = 1002" \
    "WITH id = 1002 AS is_second SELECT title, wiki FROM url('$URL/wikimedia', JSONEachRow) WHERE is_second" \
    "SELECT title, wiki FROM url('$URL/wikimedia', JSONEachRow) AS u JOIN (SELECT 1002 AS n) AS j ON u.id = j.n" \
    "SELECT title, wiki FROM url('$URL/wikimedia', JSONEachRow) ORDER BY id % 1002 LIMIT 1"
do
    $CLIENT --query "INSERT INTO edits_all $select"
    $CLICKHOUSE_CLIENT --query "
        SELECT * FROM edits_all ORDER BY title;
        TRUNCATE TABLE edits_all;"
done
# With parallel replicas `url` becomes `urlCluster`, and a remote table does not support the correlated subquery.
for select in \
    "SELECT '', object, '' FROM url('$URL/openai', JSONEachRow) WHERE id = 'chatcmpl-1'" \
    "WITH c AS (SELECT 1 WHERE id = 'chatcmpl-1') SELECT '', object, '' FROM url('$URL/openai', JSONEachRow) WHERE EXISTS (SELECT * FROM c) SETTINGS parallel_replicas_for_cluster_engines = 0" \
    "SELECT COLUMNS(id), object, '' FROM url('$URL/openai', JSONEachRow)" \
    "SELECT * FROM url('$URL/openai', JSONEachRow) WHERE id = 'chatcmpl-1'"
do
    $CLIENT --query "INSERT INTO chunks $select"
    $CLICKHOUSE_CLIENT --query "
        SELECT DISTINCT chunk, object, count() OVER () FROM chunks;
        TRUNCATE TABLE chunks;"
done
$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS edits_distributed;
    CREATE TABLE edits_distributed AS edits_all ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), edits_all);"
$CLIENT --query "
    INSERT INTO edits_distributed SETTINGS parallel_distributed_insert_select = 2
    SELECT title, wiki FROM urlCluster('test_cluster_two_shards_localhost', '$URL/wikimedia', JSONEachRow) WHERE id = 1002"
$CLICKHOUSE_CLIENT --query "
    SELECT * FROM edits_all ORDER BY title;
    TRUNCATE TABLE edits_all;"

echo "--- INSERT SELECT, the structure of the table is used"
$CLIENT --query "INSERT INTO edits_all SELECT title, wiki FROM url('$URL/mixed_types', JSONEachRow)"
$CLICKHOUSE_CLIENT --query "
    SELECT * FROM edits_all ORDER BY title;
    DROP TABLE edits;
    DROP TABLE edits_all;
    DROP TABLE edits_distributed;
    DROP TABLE chunks;"

echo "--- urlCluster"
$CLIENT --query "SELECT event, title FROM urlCluster('test_cluster_two_shards_localhost', '$URL/wikimedia', JSONEachRow, 'title String') WHERE event = 'message' ORDER BY title"

echo "--- a failed query of ClickHouse"
$CLIENT --query "SELECT * FROM url('$URL/failed', JSONEachRow, 'x UInt8')" 2>&1 | grep -o -m1 'a "planned" failure'
$CLIENT --query "SELECT * FROM url('$URL/broken_base64', JSONEachRow, 'x UInt8') SETTINGS http_receive_timeout = 300" 2>&1 | grep -o -m1 'Cannot decode base64 in the data of event 2 of the event stream'
$CLIENT --query "SELECT * FROM url('$URL/trailing_base64', JSONEachRow, 'x UInt8')" 2>&1 | grep -o -m1 'Cannot decode base64 in the data of event 1 of the event stream'

echo "--- no HEAD requests, because Wikimedia does not answer them"
curl -sS "$URL/requests/head"
echo

echo "--- an error tells the event"
$CLIENT --query "SELECT * FROM url('$URL/wikimedia', JSONEachRow, 'title UInt8')" 2>&1 | grep -o -m1 'while reading event 1 of the event stream'
