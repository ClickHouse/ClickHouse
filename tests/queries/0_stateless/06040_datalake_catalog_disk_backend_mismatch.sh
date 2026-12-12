#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the DataLakeCatalog database engine needs the USE_AVRO build option.

# A `DataLakeCatalog` database with `disk` set refuses a table that the catalog places in another storage than the
# disk's backend (here the local `default` disk), instead of building the table's configuration from that disk.
# `on_local` is in the disk's own storage: it passes this check and fails later, because a catalog location is absolute.
# Creating a table in such a database refuses a disk that is not in `allowed_disks_for_table_engines` before the disk is
# looked up, so the error does not tell whether the disk exists, and before the catalog is asked to create the table
# (this mock cannot create one).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$FIFO"
mkfifo "$FIFO"

python3 - "$FIFO" <<'EOF' &
import json, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOCATIONS = {
    "on_s3": "s3://bucket/ns/on_s3",
    "on_azure": "abfss://container@account.dfs.core.windows.net/ns/on_azure",
    "on_local": "file:///nonexistent/ns/on_local",
}
UUID = "6f1c2d3e-4a5b-4c6d-8e7f-901a2b3c4d5e"

def table(location):
    return {
        "metadata-location": f"{location}/metadata/00000-{UUID}.metadata.json",
        "metadata": {
            "format-version": 2, "table-uuid": UUID, "location": location,
            "last-sequence-number": 0, "last-updated-ms": 1700000000000, "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0,
                         "fields": [{"id": 1, "name": "x", "required": True, "type": "int"}]}],
            "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
            "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {}, "snapshots": [], "snapshot-log": [], "metadata-log": [],
        },
        "config": {},
    }

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.partition("?")[0]
        name = path.rpartition("/")[2]
        if path == "/v1/config":
            body = {"defaults": {}, "overrides": {}}
        elif path == "/v1/namespaces/ns":
            body = {"namespace": ["ns"], "properties": {"location": "s3://bucket/ns"}}
        elif path.startswith("/v1/namespaces/ns/tables/") and name in LOCATIONS:
            body = table(LOCATIONS[name])
        else:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        payload = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
open(sys.argv[1], "w").write(f"{server.server_address[1]}\n")
server.serve_forever()
EOF
MOCK_PID=$!
trap 'kill $MOCK_PID 2>/dev/null; rm -f "$FIFO"' EXIT
read -r PORT < "$FIFO"

for table in on_s3 on_azure on_local
do
    output=$($CLICKHOUSE_LOCAL -q "
        SET allow_database_iceberg = 1;
        CREATE DATABASE mismatch ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}/v1', 'unused-key', 'unused-secret')
        SETTINGS catalog_type = 'rest', warehouse = 'warehouse', disk = 'default';
        DESCRIBE mismatch.\`ns.${table}\`" -- --allowed_disks_for_table_engines=default 2>&1)
    code=$(grep -oE '\([A-Z][A-Z_0-9]+\)' <<< "$output" | tail -1 | tr -d '()')
    echo -e "${table}\t${code}\t$(grep -c 'cannot read a table that the catalog places in' <<< "$output")"
done

for disk in default "nonexistent_disk_${CLICKHOUSE_DATABASE}"
do
    for engine in "IcebergS3('http://127.0.0.1:1/bucket/explicit/', 'key', 'secret') SETTINGS disk = '${disk}'" "IcebergS3"
    do
        output=$($CLICKHOUSE_LOCAL -q "
            SET allow_database_iceberg = 1;
            CREATE DATABASE fresh ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}/v1', 'unused-key', 'unused-secret')
            SETTINGS catalog_type = 'rest', warehouse = 'warehouse', disk = '${disk}';
            CREATE TABLE fresh.\`ns.new\` (x Int32) ENGINE = ${engine}" -- --allowed_disks_for_table_engines=s3_disk 2>&1)
        if grep -q "is not allowed for usage in storage engines" <<< "$output" && ! grep -qE "UNKNOWN_DISK|Local" <<< "$output"
        then
            echo "refused"
        else
            echo "unexpected: $output"
        fi
    done
done
