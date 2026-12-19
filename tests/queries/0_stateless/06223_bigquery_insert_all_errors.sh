#!/usr/bin/env bash

# `BigQueryClient::insertAll` (src/Storages/BigQuery/BigQueryClient.cpp) sends one streaming-insert
# request and reads the `insertErrors` of the `TableDataInsertAllResponse` it gets back. The Google
# REST reference of `tabledata.insertAll` defines that array as the errors of the rows that were
# *not* inserted: it is absent or empty when BigQuery committed every row, and otherwise holds one
# entry per rejected row, with the `index` of the row and its `errors`, whose fields are all
# optional. So a null or an empty array is the success form, and the inserted rows must read back;
# a non-empty array means rows were lost, and the INSERT must fail with INCORRECT_DATA whatever the
# entries hold, because the count of the rejected rows alone is the error. Each case below is one
# such response from a mock BigQuery.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One mock serves every case: the case name is the BigQuery table name, because the client builds
# the path of every request itself (`BigQueryClient::tablePath`), so a path in `base_url` is
# overwritten and cannot carry the case. The mock answers the three requests of an insert and a
# read back: `tables.get` for the schema, `tabledata.insertAll`, and `tabledata.list`, which
# returns the values the mock kept from the insert - so the read back shows what the sink sent.
# It binds port 0 and reports the port through a pipe, so copies of the test do not collide.
# Not `ThreadingHTTPServer`: it looks up the host name of its address, which takes 35 s in the
# Tart VM of the macOS fast test.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
import json
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

# case name -> the `insertAll` response of that case
CASES = {
    "errors_null": {"insertErrors": None},
    "errors_empty": {"insertErrors": []},
    "entry_not_object": {"insertErrors": [7, {"index": 1, "errors": [{"message": "m", "reason": "r"}]}]},
    "no_errors_key": {"insertErrors": [{"index": 0}]},
    "errors_empty_array": {"insertErrors": [{"index": 0, "errors": []}]},
    "error_not_object": {"insertErrors": [{"index": 0, "errors": [7]}]},
    "reason_only": {"insertErrors": [{"index": 0, "errors": [{"reason": "r"}]}]},
    "message_only": {"insertErrors": [{"index": 0, "errors": [{"message": "m"}]}]},
}
INSERTED = {}


class Handler(BaseHTTPRequestHandler):
    def reply(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_body(self):
        length = self.headers.get("Content-Length")
        if length is not None:
            return self.rfile.read(int(length))
        body, size = b"", -1
        while size:  # `ReadWriteBufferFromHTTP` sends a body of unknown length chunked
            size = int(self.rfile.readline().split(b";")[0], 16)
            body += self.rfile.read(size)
            self.rfile.readline()
        return body

    def case(self):
        parts = self.path.split("?")[0].strip("/").split("/")
        return parts[-1] if parts[-1] in CASES else parts[-2]

    def do_GET(self):
        if self.path.split("?")[0].endswith("/data"):
            rows = [{"f": [{"v": v}]} for v in INSERTED.get(self.case(), [])]
            return self.reply({"totalRows": str(len(rows)), "rows": rows})
        self.reply({"type": "TABLE", "schema": {"fields": [{"name": "x", "type": "INTEGER", "mode": "NULLABLE"}]}})

    def do_POST(self):
        rows = json.loads(self.read_body())["rows"]
        INSERTED.setdefault(self.case(), []).extend(row["json"]["x"] for row in rows)
        self.reply(CASES[self.case()])

    def log_message(self, *args):
        pass


server = ThreadingTCPServer(("127.0.0.1", 0), Handler)
server.handle_error = lambda *args: None  # a client that gave up must not write to stderr
print(server.server_address[1], flush=True)
server.serve_forever()
MOCK
MOCK_PID=$!
trap 'kill $MOCK_PID 2>/dev/null; rm -f "$PORT_PIPE"' EXIT
read -r -t 60 PORT < "$PORT_PIPE"
BQ="base_url = 'http://127.0.0.1:${PORT}'"

${CLICKHOUSE_CLIENT} -m <<EOS
-- A null 'insertErrors' is a success: both rows were committed, and they read back.
INSERT INTO FUNCTION bigquery('p', 'd', 'errors_null', 'tok', ${BQ}) VALUES (1), (2);
SELECT x FROM bigquery('p', 'd', 'errors_null', 'tok', ${BQ}) ORDER BY x;

-- So is an empty one.
INSERT INTO FUNCTION bigquery('p', 'd', 'errors_empty', 'tok', ${BQ}) VALUES (3);
SELECT x FROM bigquery('p', 'd', 'errors_empty', 'tok', ${BQ});

-- Rejected rows make the insert fail, whatever their entries hold: an entry that is not an object,
INSERT INTO FUNCTION bigquery('p', 'd', 'entry_not_object', 'tok', ${BQ}) VALUES (1), (2); -- { serverError INCORRECT_DATA }
-- an entry without 'errors',
INSERT INTO FUNCTION bigquery('p', 'd', 'no_errors_key', 'tok', ${BQ}) VALUES (1); -- { serverError INCORRECT_DATA }
-- an entry whose 'errors' is empty,
INSERT INTO FUNCTION bigquery('p', 'd', 'errors_empty_array', 'tok', ${BQ}) VALUES (1); -- { serverError INCORRECT_DATA }
-- an error that is not an object,
INSERT INTO FUNCTION bigquery('p', 'd', 'error_not_object', 'tok', ${BQ}) VALUES (1); -- { serverError INCORRECT_DATA }
-- an error with a 'reason' and no 'message',
INSERT INTO FUNCTION bigquery('p', 'd', 'reason_only', 'tok', ${BQ}) VALUES (1); -- { serverError INCORRECT_DATA }
-- an error with a 'message' and no 'reason'.
INSERT INTO FUNCTION bigquery('p', 'd', 'message_only', 'tok', ${BQ}) VALUES (1); -- { serverError INCORRECT_DATA }
EOS
