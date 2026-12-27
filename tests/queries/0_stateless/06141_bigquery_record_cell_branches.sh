#!/usr/bin/env bash

# `insertLeafValue` (src/Storages/BigQuery/BigQueryConversions.cpp) decodes one cell of a
# `tabledata.list` response into a column. The comment on line 229 states the wire format of a
# RECORD cell, and so does the Google REST reference of `tabledata.list` (`TableCell`, "Rows"):
# the value of a RECORD is a JSON object that holds the array `f`, one cell `{"v": ...}` per child
# field of the schema, in schema order. The value of a BOOLEAN is the text "true" or "false", the
# only two forms BigQuery serializes BOOL as. Every case below breaks exactly one of those rules
# in the response of a mock BigQuery, and each one is rejected with INCORRECT_DATA instead of
# being decoded into a row; the well-formed case shows the tuple the same schema decodes into.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One mock serves every case: the case name is the BigQuery table name, because the client builds
# the path of every request itself (`BigQueryClient::tablePath`), so a path in `base_url` is
# overwritten and cannot carry the case. The mock answers the only two requests a read makes:
# `tables.get` for the schema and `tabledata.list` for the page of rows. It binds port 0 and
# reports the port through a pipe, so copies of the test do not collide.
# Not `ThreadingHTTPServer`: it looks up the host name of its address, which takes 35 s in the
# Tart VM of the macOS fast test.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
import json
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

RECORD = {"name": "rec", "type": "RECORD", "mode": "NULLABLE", "fields": [
    {"name": "x", "type": "INTEGER", "mode": "NULLABLE"},
    {"name": "y", "type": "STRING", "mode": "NULLABLE"}]}
BOOLEAN = {"name": "flag", "type": "BOOLEAN", "mode": "NULLABLE"}

# case name -> (schema fields, rows of the page)
CASES = {
    "well_formed": ([RECORD], [{"f": [{"v": {"f": [{"v": "1"}, {"v": "a"}]}}]}]),
    "not_object": ([RECORD], [{"f": [{"v": "oops"}]}]),
    "no_cell_array": ([RECORD], [{"f": [{"v": {"g": 1}}]}]),
    "too_few_cells": ([RECORD], [{"f": [{"v": {"f": [{"v": "1"}]}}]}]),
    "cell_not_object": ([RECORD], [{"f": [{"v": {"f": [1, 2]}}]}]),
    "boolean_not_true_or_false": ([BOOLEAN], [{"f": [{"v": "yes"}]}]),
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
        parts = self.path.split("?")[0].strip("/").split("/")
        if parts[-1] == "data":
            rows = CASES[parts[-2]][1]
            return self.reply({"totalRows": str(len(rows)), "rows": rows})
        fields, rows = CASES[parts[-1]]
        self.reply({"type": "TABLE", "numRows": str(len(rows)), "schema": {"fields": fields}})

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
-- A RECORD whose cells match the schema is decoded into a tuple of the child values.
SELECT * FROM bigquery('p', 'd', 'well_formed', 'tok', ${BQ});

-- The value of a RECORD must be a JSON object.
SELECT * FROM bigquery('p', 'd', 'not_object', 'tok', ${BQ}); -- { serverError INCORRECT_DATA }

-- That object must hold the array 'f' of the cells.
SELECT * FROM bigquery('p', 'd', 'no_cell_array', 'tok', ${BQ}); -- { serverError INCORRECT_DATA }

-- 'f' must hold one cell per child field of the schema.
SELECT * FROM bigquery('p', 'd', 'too_few_cells', 'tok', ${BQ}); -- { serverError INCORRECT_DATA }

-- Each element of 'f' must itself be an object (a cell '{"v": ...}').
SELECT * FROM bigquery('p', 'd', 'cell_not_object', 'tok', ${BQ}); -- { serverError INCORRECT_DATA }

-- A BOOLEAN is serialized as the text "true" or "false"; no other text is accepted.
SELECT * FROM bigquery('p', 'd', 'boolean_not_true_or_false', 'tok', ${BQ}); -- { serverError INCORRECT_DATA }
EOS
