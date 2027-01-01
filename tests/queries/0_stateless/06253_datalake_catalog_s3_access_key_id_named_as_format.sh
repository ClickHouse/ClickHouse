#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the DataLakeCatalog database engine needs the USE_AVRO build option.

# The tables of `DataLakeCatalog` and `S3` databases get S3 credentials as positional arguments. The short forms read an access
# key id that is `NOSIGN`, `auto` or a format name as such, which loses the credentials and shows the secret as a format
# or a compression method. The mock is the catalog and the object storage, and prints the access key id of each request.
# With `snapshot_loading_mode = 'refs'` a read requests the metadata file from the object storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
REQUESTS="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.requests"
rm -f "$FIFO" "$REQUESTS"
mkfifo "$FIFO"

python3 - "$FIFO" "$REQUESTS" <<'EOF' &
import json, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

UUID = "6f1c2d3e-4a5b-4c6d-8e7f-901a2b3c4d5e"
LOCATION = "s3://bucket/ns/t"
TABLE = {
    "metadata-location": f"{LOCATION}/metadata/00000-{UUID}.metadata.json",
    "metadata": {
        "format-version": 2, "table-uuid": UUID, "location": LOCATION,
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
requests = open(sys.argv[2], "a", buffering=1)

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, code, payload, content_type):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)

    def do_GET(self):
        path = self.path.partition("?")[0]
        if path.startswith("/v1/"):
            if path == "/v1/config":
                body = {"defaults": {}, "overrides": {}}
            elif path == "/v1/namespaces/ns/tables/t":
                body = TABLE
            else:
                return self.reply(404, b"{}", "application/json")
            return self.reply(200, json.dumps(body).encode(), "application/json")
        # The object storage: every object is missing.
        auth = self.headers.get("Authorization", "")
        key = auth.split("Credential=")[1].split("/")[0] if "Credential=" in auth else "<unsigned>"
        requests.write(key + "\n")
        self.reply(404, b"<?xml version=\"1.0\"?><Error><Code>NoSuchKey</Code><Message>missing</Message></Error>", "application/xml")

    do_HEAD = do_GET

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
open(sys.argv[1], "w").write(f"{server.server_address[1]}\n")
server.serve_forever()
EOF
MOCK_PID=$!
trap 'kill $MOCK_PID 2>/dev/null; rm -f "$FIFO" "$REQUESTS"' EXIT
read -r PORT < "$FIFO"

SECRET="secret_$RANDOM$RANDOM"

# Prints the engine of the table definition and the access key ids that the object storage saw when reading the table.
function check()
{
    echo "-- $1"
    : > "$REQUESTS"
    output=$($CLICKHOUSE_LOCAL -m -q "
        SET allow_database_iceberg = 1;
        CREATE DATABASE lake ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}/v1'$2)
        SETTINGS catalog_type = 'rest', warehouse = 'warehouse', storage_endpoint = 'http://127.0.0.1:${PORT}/bucket',
            vended_credentials = 0, snapshot_loading_mode = 'refs'$3;
        SHOW CREATE TABLE lake.\`ns.t\` FORMAT TSVRaw;
        SELECT * FROM lake.\`ns.t\`" 2>&1)
    grep -oE "^ENGINE = .*" <<< "$output" | sed "s/127.0.0.1:${PORT}/127.0.0.1:<port>/"
    echo "secret shown: $(grep -c "$SECRET" <<< "$output")"
    echo "access key ids: $(sed -E '/^(Parquet|key_id|NOSIGN|<unsigned>)$/!s/.*/<other>/' "$REQUESTS" | sort -u | tr '\n' ' ')"
}

check "a format name as the user" ", 'Parquet', '${SECRET}'" ""
check "an ordinary user" ", 'key_id', '${SECRET}'" ""
check "an unsigned format, which is not a credential" ", 'NOSIGN', 'Parquet'" ""
check "a format name as the user and a compression method as the password" ", 'Parquet', 'gzip'" ""
check "NOSIGN as the user with a session token" ", 'NOSIGN', '${SECRET}', 'auto'" ""
check "named arguments" ", 'access_key_id' = 'key_id', 'secret_access_key' = '${SECRET}'" ""
check "a format name as the user before named arguments" ", 'Parquet', '${SECRET}', 'storage_class_name' = 'STANDARD'" ""
check "a format name as the user and an expression as the password" ", 'Parquet', concat('${SECRET}', '')" ""
check "a format name in the settings" "" ", aws_access_key_id = 'Parquet', aws_secret_access_key = '${SECRET}'"

# The tables of an `S3` database get the credentials the same way.
echo "-- an S3 database with a format name as the user"
: > "$REQUESTS"
output=$($CLICKHOUSE_LOCAL -m -q "
    CREATE DATABASE s3_db ENGINE = S3('http://127.0.0.1:${PORT}/bucket/', 'Parquet', '${SECRET}');
    SELECT * FROM s3_db.\`file.csv\`" 2>&1)
echo "secret shown: $(grep -c "$SECRET" <<< "$output")"
echo "access key ids: $(sed -E '/^(Parquet|key_id|NOSIGN|<unsigned>)$/!s/.*/<other>/' "$REQUESTS" | sort -u | tr '\n' ' ')"
