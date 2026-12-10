#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database, no-replicated-database, no-shared-merge-tree, use-google-cloud, use-rocksdb
# Tag no-fasttest: the fast-test build has neither native GCS nor RocksDB, and the test starts a python fixture.
# Tag no-ordinary-database: UNIQUE KEY needs an Atomic database.
# Tag no-replicated-database: the test asserts the active parts of one replica.
# Tag no-shared-merge-tree: SharedMergeTree refuses a table that names a disk.
# Tag use-google-cloud: the disk type `gcs` is registered by `registerDiskObjectStorage` only under USE_GOOGLE_CLOUD.
# Tag use-rocksdb: the UNIQUE KEY dense-index SST writer throws SUPPORT_IS_DISABLED without RocksDB.
#
# Ranged reads of the UNIQUE KEY dense-index SST of a part on a native GCS disk, the one positional read
# a disk issues (`ReadBufferFromGCS::readBigAt`): `UniqueKeySSTProbe` opens the SST of every earlier part
# to find the live copies of the keys an INSERT carries. When the bytes arrive, the overwrite of the key
# lands and the new part is published; when the read stream cannot be opened at all, the INSERT reports
# the error and publishes nothing, so the old value of the key stays visible.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PY="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_gcs.py"
FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_gcs.port"

# A fake GCS JSON API on localhost: multipart upload, `alt=media` download with `Range`, delete.
# A download of an SST (a RocksDB table, told by the magic number of its footer) answers by bucket, so
# no step switches a mode and no other read of a part is disturbed: `ok` serves the bytes the range
# asks for, `unavailable` answers 503 and so never opens the stream.
cat > "$PY" <<'PYEOF'
import http.server as hs, json, urllib.parse as up
OBJ, MAGIC = {}, bytes.fromhex("f7cff485b741e288")
def meta(b, k, d): return json.dumps({"kind": "storage#object", "name": k, "bucket": b, "generation": "1", "size": str(len(d)), "etag": "e1"}).encode()
class H(hs.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    def log_message(self, *a): pass
    def rsp(self, code, body=b"", ctype="application/json", extra=()):
        self.send_response(code)
        for k, v in (("Content-Type", ctype), ("Content-Length", str(len(body)))) + tuple(extra): self.send_header(k, v)
        self.end_headers(); self.wfile.write(body)
    def split(self):
        u = up.urlparse(self.path)
        return up.parse_qs(u.query), u.path.strip("/").split("/")
    def do_POST(self):
        q, p = self.split()
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        bnd = self.headers["Content-Type"].split("boundary=")[1].encode()
        d, key = raw.split(b"--" + bnd)[2].split(b"\r\n\r\n", 1)[1], (p[4], q["name"][0])
        OBJ[key] = d[:-2] if d.endswith(b"\r\n") else d
        self.rsp(200, meta(key[0], key[1], OBJ[key]))
    def do_DELETE(self):
        _, p = self.split()
        OBJ.pop((p[3], up.unquote("/".join(p[5:]))), None)
        self.rsp(200, b"{}")
    def do_GET(self):
        q, p = self.split()
        b, k = p[3], up.unquote("/".join(p[5:]))
        d = OBJ.get((b, k))
        if d is None: return self.rsp(404, b'{"error": {"code": 404, "message": "no object"}}')
        if q.get("alt", [""])[0] != "media": return self.rsp(200, meta(b, k, d))
        if d[-8:] == MAGIC and b == "unavailable":
            return self.rsp(503, b'{"error": {"code": 503, "message": "unavailable"}}')
        rng, lo, hi = self.headers.get("Range"), 0, len(d)
        if rng:
            a, _, z = rng[6:].partition("-"); lo, hi = int(a or 0), (min(len(d), int(z) + 1) if z else len(d))
        c = d[lo:hi]
        ext = (("Content-Range", "bytes %d-%d/%d" % (lo, hi - 1, len(d))),) if rng else ()
        return self.rsp(206 if rng else 200, c, "application/octet-stream", ext)
srv = hs.ThreadingHTTPServer(("127.0.0.1", 0), H); srv.daemon_threads = True
print(srv.server_address[1], flush=True)
srv.serve_forever()
PYEOF
rm -f "$FIFO" && mkfifo "$FIFO"
python3 "$PY" > "$FIFO" 2>/dev/null &
GCS_PID=$!
# The tables are in a database of their own, and the cleanup drops the database, not the tables. Their
# disks are the fake GCS, so a table that outlives the test could not be loaded once the fake GCS is
# gone, and the server would not start again. The stress test makes such tables: it tells the server
# to ignore a part of the `DROP TABLE` queries (never a `DROP DATABASE`), and its AST fuzzer runs
# `CREATE` queries of its own under other table names. The database is not of the `Memory` engine,
# which would keep no metadata at all, because UNIQUE KEY needs an Atomic database.
GCS_DATABASE="${CLICKHOUSE_DATABASE}_gcs"
$CLICKHOUSE_CLIENT --query "CREATE DATABASE ${GCS_DATABASE} ENGINE = Atomic"
CLICKHOUSE_CLIENT=${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$GCS_DATABASE}
# The fixture has to be gone, and every dead blob of it removed, while the fake GCS still answers: a
# table left behind would send the background removal of its blobs to a dead endpoint over and over.
# The disks set `wait_for_blob_removal`, so a drop returns once the blobs it removes are gone; `SYSTEM WAIT
# BLOBS CLEANUP` cannot be used, because a disk is unregistered together with the last table using it.
cleanup() {
    $CLICKHOUSE_CLIENT --query "
        DROP DATABASE IF EXISTS ${GCS_DATABASE} SYNC;" > /dev/null 2>&1
    kill $GCS_PID 2>/dev/null; wait $GCS_PID 2>/dev/null; rm -f "$FIFO" "$PY"
}
trap cleanup EXIT
read -r PORT < "$FIFO"
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1 --use_native_gcs 1 --enable_filesystem_cache 0"
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_blob_storage_log 1 --enable_blob_storage_log_for_read_operations 1"
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --use_page_cache_for_object_storage 0 --remote_filesystem_read_method read --max_remote_read_network_bandwidth 1000000000"
SQL=""
for BUCKET in ok unavailable; do
    SQL="$SQL
        CREATE TABLE uk_$BUCKET (id UInt32, v String)
        ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)
        SETTINGS disk = disk(name = '${CLICKHOUSE_DATABASE}_$BUCKET', type = gcs,
            endpoint = 'http://127.0.0.1:$PORT/$BUCKET/p/',
            use_environment_credentials = 0, skip_access_check = 1, retry_attempts = 0,
            wait_for_blob_removal = 1);
        SYSTEM STOP MERGES uk_$BUCKET;
        INSERT INTO uk_$BUCKET SELECT number, 'v' FROM numbers(2);"
done
$CLICKHOUSE_CLIENT --query "$SQL"
echo "--- the INSERT that probes the SST of the first part ---"
for BUCKET in ok unavailable; do
    ERR=$($CLICKHOUSE_CLIENT --query "INSERT INTO uk_$BUCKET VALUES (1, 'w')" 2>&1 |
        grep -o -F 'CANNOT_OPEN_FILE' | head -1)
    echo "$BUCKET ${ERR:-published}"
done
echo "--- the value of the probed key, and the active parts per table ---"
$CLICKHOUSE_CLIENT --query "SELECT 'ok', v FROM uk_ok WHERE id = 1;
    SELECT 'unavailable', v FROM uk_unavailable WHERE id = 1;
    SELECT table, count() FROM system.parts
        WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;"
