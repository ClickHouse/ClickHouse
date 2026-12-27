#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: `DataLakeCatalog` requires the USE_AVRO and USE_PARQUET build options.

# Every table listed in `a` must belong to `a`. A table whose identifier names `["x"]` or `["a", "b"]` must not be shown as `a.marker`.
# The same holds for `["a.b"]` listed in `["a", "b"]`: its levels differ although the dotted names are equal.

# The failing listing is logged by the server, keep it off the client's stderr.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FILE"

# The catalog of each case (the first path segment) holds the namespace `a`, which lists the table `marker`
# with the namespace of that case in its identifier.
python3 - "$PORT_FILE" <<'PYEOF' &
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

table_namespace = {"control": ["a"], "other": ["x"], "nested": ["a", "b"], "levels": ["a.b"]}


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
        if parts == ["ready"]:
            return self.reply({})
        if len(parts) >= 3 and parts[0] in table_namespace and parts[1] == "v1":
            rest = parts[2:]
            if rest == ["config"]:
                return self.reply({"defaults": {}, "overrides": {}})
            if rest == ["namespaces"]:
                if parts[0] == "levels":
                    return self.reply({"namespaces": [["a", "b"]] if url.query == "parent=a" else [] if url.query else [["a"]]})
                return self.reply({"namespaces": [] if url.query else [["a"]]})
            if parts[0] == "levels":
                if rest == ["namespaces", "a", "tables"]:
                    return self.reply({"identifiers": []})
                if rest == ["namespaces", "a%1Fb", "tables"]:
                    return self.reply({"identifiers": [{"namespace": table_namespace["levels"], "name": "marker"}]})
            elif rest == ["namespaces", "a", "tables"]:
                return self.reply({"identifiers": [{"namespace": table_namespace[parts[0]], "name": "marker"}]})
        self.send_error(404)

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[1] + ".tmp", "w") as f:
    f.write(str(server.server_address[1]))
os.replace(sys.argv[1] + ".tmp", sys.argv[1])
server.serve_forever()
PYEOF
HTTP_PID=$!

cleanup() {
    kill $HTTP_PID 2>/dev/null
    wait $HTTP_PID 2>/dev/null
    rm -f "$PORT_FILE"
    for case in control other nested levels; do
        ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE}_${case}" 2>/dev/null
    done
}
trap cleanup EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
HTTP_PORT=$(cat "$PORT_FILE")
[ -n "$HTTP_PORT" ] || { echo 'the catalog server did not start'; exit 1; }
for _ in {1..100}; do
    [ "$(${CLICKHOUSE_CURL} -s -o /dev/null -w "%{http_code}" "http://127.0.0.1:${HTTP_PORT}/ready")" = "200" ] && break
    sleep 0.1
done

for case in control other nested levels; do
    DB="${CLICKHOUSE_DATABASE}_${case}"
    ${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "
        CREATE DATABASE ${DB} ENGINE = DataLakeCatalog('http://127.0.0.1:${HTTP_PORT}/${case}/v1')
        SETTINGS catalog_type = 'rest', warehouse = 'wh'"
    echo "${case}: $(${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}" 2>&1 | grep -o -m1 -E 'a(\.b)?\.marker|DATALAKE_DATABASE_ERROR')"
done