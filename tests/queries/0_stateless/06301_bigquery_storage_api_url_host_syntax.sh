#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the BigQuery Storage Read API needs gRPC, which the fast test build does not have.

# gRPC reads the `storage_api_url` host as a URI: it decodes `%` escapes, and a host named after one of its
# resolvers selects that resolver. `remote_url_allow_hosts` checks the host as written, so a read through
# the Storage Read API rejects such a host, and a host name is always resolved as a host name.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mock of the REST API, for the schema that every read fetches first: `tables.get` gives one INTEGER column and
# `tabledata.list` one row. It binds port 0 and reports the port through a pipe.
PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"
python3 - > "$PORT_PIPE" <<'MOCK' &
import json
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer


class Handler(BaseHTTPRequestHandler):
    def reply(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.split("?")[0].endswith("/data"):
            return self.reply({"totalRows": "1", "rows": [{"f": [{"v": "1"}]}]})
        self.reply({"type": "TABLE", "numRows": "1", "schema": {"fields": [{"name": "x", "type": "INTEGER", "mode": "NULLABLE"}]}})

    def log_message(self, *args):
        pass


server = ThreadingTCPServer(("127.0.0.1", 0), Handler)
server.handle_error = lambda *args: None  # a client that gave up must not write to stderr
print(server.server_address[1], flush=True)
server.serve_forever()
MOCK
MOCK_PID=$!
NC="nc_bq_host_${CLICKHOUSE_DATABASE}"
trap 'kill $MOCK_PID 2>/dev/null; rm -f "$PORT_PIPE"; ${CLICKHOUSE_CLIENT} --query "DROP NAMED COLLECTION IF EXISTS ${NC}"' EXIT
read -r -t 60 PORT < "$PORT_PIPE"
BQ="base_url = 'http://127.0.0.1:${PORT}'"

${CLICKHOUSE_CLIENT} -m <<EOS
SELECT * FROM bigquery('p', 'd', 't', 'tok', ${BQ}, storage_api_url = 'http://localhost%00.internal.corp:1') SETTINGS bigquery_use_storage_read_api = 1; -- { serverError BAD_ARGUMENTS }
SELECT * FROM bigquery('p', 'd', 't', 'tok', ${BQ}, storage_api_url = 'http://localhost%2Ecorp:1') SETTINGS bigquery_use_storage_read_api = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE IF EXISTS t_bq_host;
CREATE TABLE t_bq_host ENGINE = BigQuery('p', 'd', 't', 'tok', ${BQ}, storage_api_url = 'http://localhost%00.x:1');
SELECT * FROM t_bq_host SETTINGS bigquery_use_storage_read_api = 1; -- { serverError BAD_ARGUMENTS }

-- A stored definition with such a host still loads: only its reads through the Storage Read API are refused.
DETACH TABLE t_bq_host;
ATTACH TABLE t_bq_host;
SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 't_bq_host';
SELECT * FROM t_bq_host SETTINGS bigquery_use_storage_read_api = 1; -- { serverError BAD_ARGUMENTS }
DROP TABLE t_bq_host;

DROP NAMED COLLECTION IF EXISTS ${NC};
CREATE NAMED COLLECTION ${NC} AS project = 'p', dataset = 'd', table = 't', access_token = 'tok', base_url = 'http://127.0.0.1:${PORT}', storage_api_url = 'http://localhost%00.x:1';
SELECT * FROM bigquery(${NC}) SETTINGS bigquery_use_storage_read_api = 1; -- { serverError BAD_ARGUMENTS }
DROP NAMED COLLECTION ${NC};

-- An IPv6 address is dialed as an address: nothing listens on port 1.
SELECT * FROM bigquery('p', 'd', 't', 'tok', ${BQ}, storage_api_url = 'http://[::1]:1') SETTINGS bigquery_use_storage_read_api = 1; -- { serverError NETWORK_ERROR }
EOS

# A host named after a gRPC resolver is resolved as a host name: `unix:1` is not the Unix socket `1`.
out=$(${CLICKHOUSE_CLIENT} --query "SELECT * FROM bigquery('p', 'd', 't', 'tok', ${BQ}, storage_api_url = 'http://unix:1') SETTINGS bigquery_use_storage_read_api = 1" 2>&1)
grep -q "errors resolving unix:1" <<< "$out" && echo "resolved" || echo "not resolved: $out"
