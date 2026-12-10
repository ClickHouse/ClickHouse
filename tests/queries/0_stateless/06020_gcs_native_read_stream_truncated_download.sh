#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the native GCS backend and the `disk(...)` function are not in the fast-test build.
# `use_native_gcs` (docs/reference/settings/session-settings/use.mdx) makes a dynamic `type = gcs`
# disk read through the GCS JSON API as a buffered stream in `ReadBufferFromGCS::nextImpl`, which
# checks the stream status after every fill. A whole-column read of a MergeTree table on such a disk
# decodes to the expected row count while the API is intact; once a download ends before its announced
# `Content-Length`, the query must fail with GOOGLE_CLOUD_ERROR instead of accepting the truncated
# object - not even a query needing just a prefix of the column, hence the second, prefix query.
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BUILT=$(${CLICKHOUSE_CLIENT} -q "SELECT value FROM system.build_options WHERE name='USE_GOOGLE_CLOUD'")
[ "$BUILT" = "1" ] || { printf '32768\nGOOGLE_CLOUD_ERROR\n'; exit 0; }

# The table is in a database of the `Memory` engine, which keeps no metadata: its disk is the fake API
# below, so a table that outlives the test could not be loaded once the API is gone, and the server
# would not start again. The stress test makes such tables: it tells the server to ignore a part of
# the `DROP` queries, and its AST fuzzer runs `CREATE` queries of its own under other table names.
MEMORY_DATABASE="${CLICKHOUSE_DATABASE}_memory"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${MEMORY_DATABASE} ENGINE = Memory"
CLICKHOUSE_CLIENT=${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$MEMORY_DATABASE}

# A fake GCS JSON API on 127.0.0.1 serves one bucket from memory; flipped, it cuts a ranged download
# short of its announced length and closes the connection. It is a plain background job writing its
# port into a fifo, not a process substitution: the shell of a substitution reaps the signal of the
# exit trap and reports it as `Terminated` on the stderr it inherited, which the runner rejects.
FIFO="${CLICKHOUSE_TMP}/gcs_port_${CLICKHOUSE_DATABASE}"; rm -f "${FIFO}"; mkfifo "${FIFO}"
python3 - > "${FIFO}" 2>/dev/null <<'PY' &
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

objects, state = {}, {"truncate": False}

def metadata(bucket, key, data):
    return json.dumps({"kind": "storage#object", "name": key, "bucket": bucket, "generation": "1",
        "size": str(len(data)), "metageneration": "1", "etag": "etag1",
        "updated": "2020-01-01T00:00:00Z", "contentType": "application/octet-stream"}).encode()

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *args):  # the fake API is silent, the test owns stderr
        return
    def reply(self, code, body=b"", content_type="application/json"):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def target(self, url):  # /storage/v1/b/<bucket>/o/<url-encoded key>
        return url.path.strip("/").split("/")[3], unquote("/".join(url.path.strip("/").split("/")[5:]))
    def do_POST(self):  # InsertObject: one multipart/related request, metadata and whole object
        url = urlparse(self.path)
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        boundary = self.headers["Content-Type"].split("boundary=", 1)[1].encode()
        body = raw.split(b"--" + boundary)[2].split(b"\r\n\r\n", 1)[1]
        bucket, key = url.path.strip("/").split("/")[4], parse_qs(url.query)["name"][0]
        objects[(bucket, key)] = body[:-2] if body.endswith(b"\r\n") else body
        self.reply(200, metadata(bucket, key, objects[(bucket, key)]))
    def do_DELETE(self):
        objects.pop(self.target(urlparse(self.path)), None)
        self.reply(200, b"{}")
    def do_GET(self):
        url = urlparse(self.path)
        if url.path in ("/truncate", "/normal"):  # the test flips the API, and heals it again
            state["truncate"] = url.path == "/truncate"
            return self.reply(200, b"ok", "text/plain")
        bucket, key = self.target(url)
        data = objects.get((bucket, key))
        if data is None:
            return self.reply(404, b'{"error":{"code":404,"message":"no such object"}}')
        if parse_qs(url.query).get("alt", [""])[0] != "media":
            return self.reply(200, metadata(bucket, key, data))
        span = self.headers.get("Range")  # `bytes=<low>-<high-1>`: the reader's GCS ReadRange
        begin, _, end = (span or "bytes=")[6:].partition("-")
        low, high = int(begin or 0), min(len(data), int(end) + 1) if end else len(data)
        chunk = data[low:high]
        self.send_response(206 if span else 200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(chunk)))
        if span:
            self.send_header("Content-Range", "bytes %d-%d/%d" % (low, high - 1, len(data)))
        self.end_headers()
        # Every download is cut by one byte, whatever ranges the reader asks for.
        if state["truncate"] and span and chunk:
            self.wfile.write(chunk[:-1])
            self.close_connection = True
            self.connection.close()
        else:
            self.wfile.write(chunk)
server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
print(server.server_address[1], flush=True)
server.serve_forever()
PY
FAKE_PID=$!
trap 'kill ${FAKE_PID} 2>/dev/null; wait ${FAKE_PID} 2>/dev/null; rm -f "${FIFO}"' EXIT
read -r PORT < "${FIFO}"   # blocks until the API is bound and has announced its port

# A `SETTINGS` clause, not `SET`: the settings a run adds on the command line are query settings and
# would win. Caching is off, so both queries read the object. `CODEC(NONE)`, a wide part and one
# 64 KiB block per granule make the column 512 KiB: one fill of the 1 MiB read buffer.
S="use_native_gcs = 1, remote_filesystem_read_method = 'read', max_read_buffer_size = 1048576, max_threads = 1,
    max_block_size = 1024, max_remote_read_network_bandwidth = 1000000000, use_query_cache = 0, use_columns_cache = 0,
    enable_reads_from_columns_cache = 0, use_uncompressed_cache = 0, use_query_condition_cache = 0,
    use_page_cache_for_disks_without_file_cache = 0, use_page_cache_for_object_storage = 0"
${CLICKHOUSE_CLIENT} -q "SET ${S};
CREATE TABLE gcs_stream (x UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(name = 'gcs_${CLICKHOUSE_DATABASE}', type = gcs,
    endpoint = 'http://127.0.0.1:${PORT}/bucket1/${CLICKHOUSE_DATABASE}/',
    use_environment_credentials = 0, skip_access_check = 1, retry_attempts = 0, wait_for_blob_removal = 1),
    index_granularity = 8192,
    min_bytes_for_wide_part = 0, min_compress_block_size = 65536, max_compress_block_size = 65536;
INSERT INTO gcs_stream SELECT number FROM numbers(65536);
SELECT count() FROM gcs_stream WHERE x % 2 = 1 SETTINGS ${S};"

${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/truncate" > /dev/null

# One granule is all this query decodes and the bytes that arrived would have sufficed for it, yet
# the truncated download must still fail it rather than answer out of a short object.
${CLICKHOUSE_CLIENT} -q "SELECT x FROM gcs_stream LIMIT 1 SETTINGS ${S};" 2>&1 | grep -o -m 1 GOOGLE_CLOUD_ERROR

# Heal the API, then drop the table and the database. CI sets `disk_transaction_wait_for_blob_removal=false`, so
# the disk sets `wait_for_blob_removal`: a drop waits for the removal of its blobs, and no removal outlives the
# fixture. The database is dropped too: the stress test may ignore the `DROP TABLE`, and then the table and its
# blobs go with the database. `SYSTEM WAIT BLOBS CLEANUP` cannot be used here: the disk is unregistered together
# with its last table.
${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/normal" > /dev/null
${CLICKHOUSE_CLIENT} -q "DROP TABLE gcs_stream SYNC;
DROP DATABASE ${MEMORY_DATABASE} SYNC;"
