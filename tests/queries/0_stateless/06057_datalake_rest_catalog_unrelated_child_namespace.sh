#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: `DataLakeCatalog` requires the USE_AVRO and USE_PARQUET build options.

# A namespace listed among the children of `a` must be `a` plus one level. `["x", "b"]` is not, and must not be shown as `a.b`.

# The failing listing is logged by the server, keep it off the client's stderr.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FILE"

# The catalog of each case (the first path segment) holds `a`. Its child is `["a", "b"]`, the unrelated
# `["x", "b"]`, or an echo of `["a"]` (a catalog that ignores `parent`). In `dotted`, `["a", "b"]` has the child
# `["a.b", "c"]`, whose first level only joins to `a.b`.
# Every two-level namespace holds the table `marker`.
python3 - "$PORT_FILE" <<'EOF' &
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

children_of_a = {"control": [["a", "b"]], "unrelated": [["x", "b"]], "echo": [["a"]], "dotted": [["a", "b"]]}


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
        if len(parts) >= 3 and parts[0] in children_of_a and parts[1] == "v1":
            rest = parts[2:]
            if rest == ["config"]:
                return self.reply({"defaults": {}, "overrides": {}})
            if rest == ["namespaces"]:
                parent = parse_qs(url.query, keep_blank_values=True).get("parent")
                if not parent:
                    return self.reply({"namespaces": [["a"]]})
                if parent[0] == "a":
                    return self.reply({"namespaces": children_of_a[parts[0]]})
                if parent[0] == "a\x1fb" and parts[0] == "dotted":
                    return self.reply({"namespaces": [["a.b", "c"]]})
                return self.reply({"namespaces": []})
            if len(rest) == 3 and rest[0] == "namespaces" and rest[2] == "tables":
                namespace = unquote(rest[1]).split("\x1f")
                tables = [{"namespace": namespace, "name": "marker"}] if len(namespace) == 2 else []
                return self.reply({"identifiers": tables})
        self.send_error(404)

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[1] + ".tmp", "w") as f:
    f.write(str(server.server_address[1]))
os.replace(sys.argv[1] + ".tmp", sys.argv[1])
server.serve_forever()
EOF
HTTP_PID=$!

cleanup() {
    kill $HTTP_PID 2>/dev/null
    wait $HTTP_PID 2>/dev/null
    rm -f "$PORT_FILE"
    for case in control unrelated echo dotted; do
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

for case in control unrelated echo dotted; do
    DB="${CLICKHOUSE_DATABASE}_${case}"
    ${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "
        CREATE DATABASE ${DB} ENGINE = DataLakeCatalog('http://127.0.0.1:${HTTP_PORT}/${case}/v1')
        SETTINGS catalog_type = 'rest', warehouse = 'wh'"
    OUT=$(${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}" 2>&1)
    echo "${case}: $(grep -o -m1 -E '[[:alnum:]_.]*\.marker|listed the namespace `[^`]*` among the children of `[^`]*`' <<< "$OUT")"
    if grep -q 'DATALAKE_DATABASE_ERROR' <<< "$OUT"; then echo "${case}: DATALAKE_DATABASE_ERROR"; fi
    if grep -qF 'SETTINGS flat_namespaces = 1' <<< "$OUT"; then echo "${case}: flat_namespaces hint"; fi
done
