#!/usr/bin/env bash

# `BigQuerySource::generate` (src/Storages/BigQuery/StorageBigQuery.cpp) reads a BigQuery table page
# by page with `tabledata.list` and decodes each page into a chunk. The shape of a page is the Google
# REST reference of `tabledata.list` and the declaration of `BigQueryClient::TableDataPage`
# (src/Storages/BigQuery/BigQueryClient.h, lines 60-65): a page carries `rows` (absent when it holds
# none) and `pageToken` (absent on the last page), and each row is an object that holds the array `f`
# with one cell `{"v": ...}` per selected field. A page that holds no rows is not the end of the read:
# the reader goes on with the token of that page. Every case below is one shape of that response in a
# mock BigQuery. The first shows that pages without rows are skipped and the page they point at is
# still decoded; the others break exactly one rule of the row format and are rejected with
# INCORRECT_DATA instead of being decoded into a row.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One mock serves every case: the case name is the BigQuery table name, because the client builds the
# path of every request itself (`BigQueryClient::tablePath`), so a path in `base_url` is overwritten
# and cannot carry the case. The mock answers the only two requests a read makes: `tables.get` for the
# schema, and `tabledata.list` for a page of rows, keyed by the `pageToken` of the request ("" is the
# first page, which carries no token). It binds port 0 and reports the port through a pipe, so copies
# of the test do not collide. Not `ThreadingHTTPServer`: it looks up the host name of its address,
# which takes 35 s in the Tart VM of the macOS fast test.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
import json
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer
from urllib.parse import parse_qs, urlsplit

INT = [{"name": "a", "type": "INTEGER", "mode": "NULLABLE"}]

# case name -> (schema fields, {pageToken of the request: the page answered with})
CASES = {
    "pages_without_rows": (INT, {
        "": {"totalRows": "1", "rows": [], "pageToken": "p2"},
        "p2": {"pageToken": "p3"},
        "p3": {"rows": [{"f": [{"v": "7"}]}]},
    }),
    "row_not_object": (INT, {"": {"rows": ["oops"]}}),
    "wrong_cell_count": (INT, {"": {"rows": [{"f": [{"v": "1"}, {"v": "2"}]}]}}),
    "row_cell_not_object": (INT, {"": {"rows": [{"f": [1]}]}}),
}


class Handler(BaseHTTPRequestHandler):
    def reply(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlsplit(self.path)
        parts = url.path.strip("/").split("/")
        if parts[-1] == "data":
            token = parse_qs(url.query).get("pageToken", [""])[0]
            return self.reply(CASES[parts[-2]][1][token])
        self.reply({"type": "TABLE", "numRows": "1", "schema": {"fields": CASES[parts[-1]][0]}})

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
-- The reader under test is the 'tabledata.list' one, not the Storage Read API one.
SET bigquery_use_storage_read_api = 0;

-- A page with an empty 'rows', and a page with no 'rows' at all, hold no rows, but neither ends the
-- read: the page named by their 'pageToken' is read next, and its row is decoded.
SELECT * FROM bigquery('p', 'd', 'pages_without_rows', 'tok', ${BQ});

-- Every element of 'rows' must be an object; one that is not has no cell array 'f'.
SELECT * FROM bigquery('p', 'd', 'row_not_object', 'tok', ${BQ}); -- { serverError INCORRECT_DATA }

-- 'f' must hold one cell per selected field; here the schema has one field and the row has two cells.
SELECT * FROM bigquery('p', 'd', 'wrong_cell_count', 'tok', ${BQ}); -- { serverError INCORRECT_DATA }

-- Each element of the row's own 'f' must itself be an object (a cell '{"v": ...}').
SELECT * FROM bigquery('p', 'd', 'row_cell_not_object', 'tok', ${BQ}); -- { serverError INCORRECT_DATA }
EOS
