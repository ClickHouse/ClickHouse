#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the DataLakeCatalog database engine needs the USE_AVRO build option.

# The storage rejects the credentials that an Iceberg REST catalog vended as expired in the middle of an INSERT: the S3 client gets
# new ones from the catalog and uploads the file again. If the catalog has no new ones, the INSERT fails.
# If the catalog tells the expiration, the credentials are replaced ahead of it in a long INSERT, so the storage rejects nothing.
# The credentials are S3 keys, or an OAuth token for GCS.
# The mock is the catalog and the object storage. The upload of the first data file expires the credentials `old`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$FIFO"
mkfifo "$FIFO"

python3 - "$FIFO" <<'PYTHON' &
import json, sys, threading, time
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

lock = threading.Lock()


class Table:
    """A table of the namespace with the same name, so that every case has its own state."""

    def __init__(self, name, gcs=False, refuse_new=False, short_lived=False):
        self.location = f"s3://bucket/{name}/t"
        self.gcs = gcs
        self.refuse_new = refuse_new
        self.expired = False
        # Every load of the table gives new credentials, named after their expiration, 1 s later. The storage accepts them for
        # 2 s more, so that a slow request does not fail.
        self.short_lived = short_lived
        self.data_uploads = []
        self.rejected = 0
        self.version = 0
        self.metadata = {
            "format-version": 2, "table-uuid": "6f1c2d3e-4a5b-4c6d-8e7f-901a2b3c4d5e", "location": self.location,
            "last-sequence-number": 0, "last-updated-ms": 1700000000000, "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0,
                         "fields": [{"id": 1, "name": "x", "required": True, "type": "int"}]}],
            "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
            "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {}, "snapshots": [], "snapshot-log": [], "metadata-log": [],
        }
        self.save()

    def save(self):
        uuid = self.metadata["table-uuid"]
        self.metadata_location = f"{self.location}/metadata/{self.version:05}-{uuid}.metadata.json"
        objects[self.metadata_location.removeprefix("s3://")] = json.dumps(self.metadata).encode()

    def commit(self, updates):
        for update in updates:
            if update["action"] == "add-snapshot":
                self.metadata["snapshots"].append(update["snapshot"])
                self.metadata["last-sequence-number"] = update["snapshot"].get("sequence-number", 0)
            elif update["action"] == "set-snapshot-ref":
                self.metadata["current-snapshot-id"] = update["snapshot-id"]
                self.metadata.setdefault("refs", {})[update["ref-name"]] = {
                    "snapshot-id": update["snapshot-id"], "type": update["type"]}
        self.version += 1
        self.save()

    def response(self):
        config = {}
        if not (self.expired and self.refuse_new):
            name = "new" if self.expired else "old"
            if self.short_lived:
                name = str(int(time.time() * 1000) + 1000)
            config = {"gcs.oauth2.token": name} if self.gcs else {
                "s3.access-key-id": name, "s3.secret-access-key": "secret", "s3.session-token": "token"}
            if self.short_lived:
                config["gcs.oauth2.token-expires-at" if self.gcs else "s3.session-token-expires-at-ms"] = name
        return {"metadata-location": self.metadata_location, "metadata": self.metadata, "config": config}


objects = {}
tables = {"s3": Table("s3"), "gcs": Table("gcs", gcs=True), "refused": Table("refused", refuse_new=True),
          "s3_expiration": Table("s3_expiration", short_lived=True),
          "gcs_expiration": Table("gcs_expiration", gcs=True, short_lived=True)}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, code, payload=b"", headers=None):
        self.send_response(code)
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)

    def s3_error(self, status, code):
        self.reply(status, f'<?xml version="1.0"?><Error><Code>{code}</Code><Message>{code}</Message></Error>'.encode(),
                   {"Content-Type": "application/xml"})

    def handle_request(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        url = urlsplit(self.path)
        parts = unquote(url.path).strip("/").split("/")
        with lock:
            if parts[0] == "uploads":
                return self.reply(200, " ".join(tables[parts[1]].data_uploads).encode())
            if parts[0] == "rejected":
                return self.reply(200, str(tables[parts[1]].rejected).encode())
            if parts[0] == "v1":
                return self.catalog_request(parts[1:], body)
            self.storage_request("/".join(parts), parse_qs(url.query), body)

    def catalog_request(self, parts, body):
        if parts == ["config"]:
            return self.reply(200, b'{"defaults": {}, "overrides": {}}')
        if len(parts) == 4 and parts[0] == "namespaces" and parts[1] in tables and parts[2:] == ["tables", "t"]:
            table = tables[parts[1]]
            if self.command == "POST":
                table.commit(json.loads(body)["updates"])
            return self.reply(200, json.dumps(table.response()).encode(), {"Content-Type": "application/json"})
        self.reply(404, b"{}")

    def storage_request(self, path, query, body):
        table = tables[path.split("/")[1]]
        authorization = self.headers.get("Authorization", "")
        if table.gcs:
            key = authorization.removeprefix("Bearer ")
        else:
            key = authorization.partition("Credential=")[2].partition("/")[0]
        if self.command == "PUT" and "/data/" in path:
            table.data_uploads.append(key)
            table.expired = True
        if table.short_lived:
            accepted = time.time() * 1000 < int(key) + 2000
        else:
            accepted = key == ("new" if table.expired else "old")
        if not accepted:
            table.rejected += 1
            return self.s3_error(401, "AuthenticationRequired") if table.gcs else self.s3_error(400, "ExpiredToken")
        if self.command == "PUT":
            objects[path] = body
            return self.reply(200, headers={"ETag": '"etag"'})
        if self.command == "DELETE":
            objects.pop(path, None)
            return self.reply(204)
        if path not in objects:
            return self.s3_error(404, "NoSuchKey")
        payload, status = objects[path], 200
        headers = {"ETag": '"etag"', "Last-Modified": formatdate(1700000000, usegmt=True)}
        if self.headers.get("Range"):
            begin, _, end = self.headers["Range"].removeprefix("bytes=").partition("-")
            begin, end = int(begin), min(int(end or len(payload)), len(payload) - 1)
            headers["Content-Range"] = f"bytes {begin}-{end}/{len(payload)}"
            payload, status = payload[begin:end + 1], 206
        self.reply(status, payload, headers)

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = handle_request

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[1], "w") as port_file:
    port_file.write(f"{server.server_address[1]}\n")
server.serve_forever()
PYTHON
MOCK_PID=$!
trap 'kill $MOCK_PID 2>/dev/null; rm -f "$FIFO"' EXIT
read -r PORT < "$FIFO"

function insert()
{
    echo "-- $1"
    $CLICKHOUSE_LOCAL -m -q "
        SET allow_database_iceberg = 1, allow_insert_into_iceberg = 1;
        CREATE DATABASE lake ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}/v1')
        SETTINGS catalog_type = 'rest', warehouse = 'warehouse', storage_endpoint = 'http://127.0.0.1:${PORT}/bucket';
        INSERT INTO lake.\`$1.t\` SELECT number FROM numbers(10) ${2:-};
        SELECT count(), sum(x) FROM lake.\`$1.t\`" 2>&1
}

function insert_and_show_uploads()
{
    insert "$1"
    echo "credentials of the data uploads: $(${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/uploads/$1")"
}

function insert_slowly_and_show_rejected()
{
    # 4 s, longer than the storage accepts the credentials that the query starts with.
    insert "$1" "WHERE sleepEachRow(0.4) = 0 SETTINGS max_block_size = 5"
    echo "rejected requests: $(${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/rejected/$1")"
}

insert_and_show_uploads s3
insert_and_show_uploads gcs
insert_and_show_uploads refused | grep -oE '^-- .*|Cannot refresh the temporary credentials that the storage rejected: the source gave [a-z ]*credentials|^credentials of the data uploads:.*' | uniq

insert_slowly_and_show_rejected gcs_expiration > "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.gcs" &
GCS_PID=$!
insert_slowly_and_show_rejected s3_expiration
wait $GCS_PID
cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.gcs"
rm "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.gcs"
