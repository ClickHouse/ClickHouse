#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-object-storage, no-shared-merge-tree, use-google-cloud
# no-fasttest: the fast-test build has no native GCS, and the test starts a python fixture.
# no-parallel: the failpoint is system-global state, so an INSERT of another test could take it.
# no-object-storage: there the system log tables commit a disk transaction too, so a background flush could take the ONCE failpoint first.
# no-shared-merge-tree: the engine replacer rewrites the `MergeTree` below to `SharedMergeTree`, which a temporary table cannot use.
# use-google-cloud: the disk type `gcs` is registered by `registerDiskObjectStorage` only under USE_GOOGLE_CLOUD.
# What a native GCS disk does with the status of a delete (`GCSObjectStorage::removeObjectImpl`): a "not found" status is tolerated and the batch
# goes on to the next object, every other failed status is thrown and the batch stops there; both are recorded in `system.blob_storage_log`. Of
# docs/reference/system-tables/blob_storage_log.mdx: `error_code` is the "Error code of the operation. 0 if there was no error.", `error` the
# "Error message associated with the event, if any."; with `enable_blob_storage_log = 0` a delete writes no row at all. A failed delete carries a
# `google::cloud::StatusCode`: 5 is `kNotFound`, 7 is `kPermissionDenied`. The deletes come from the rollback of a failed disk transaction:
# `disk_object_storage_fail_commit_metadata_transaction` fails the INSERT after the blobs of the part were uploaded, `undo()` removes them, so no
# row of the INSERT is visible. The fixture fails only the *first* delete of a bucket, so how many deletes follow it tells the two rules apart:
# the tolerated 404 of `gone` is followed by the deletes of the other blobs, the thrown 403 of `denied` is the last delete of its disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PY="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_gcs.py"
FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_gcs.port"

# A fake GCS JSON API on localhost: multipart upload, download, delete. The *first* delete of a bucket answers by the name of the bucket -- a
# `gone*` one 404, a `denied*` one 403 -- and every later delete answers 200, so the blobs of the dropped tables are removed, not retried forever.
cat > "$PY" <<'PYEOF'
import http.server as hs, json, urllib.parse as up
OBJ, SEEN = {}, set()
def meta(b, k, d): return json.dumps({"kind": "storage#object", "name": k, "bucket": b, "generation": "1", "size": str(len(d)), "etag": "e1"}).encode()
class H(hs.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def rsp(self, code, body=b"", ctype="application/json"):
        self.send_response(code)
        for k, v in (("Content-Type", ctype), ("Content-Length", str(len(body)))): self.send_header(k, v)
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
        b = p[3]
        first = b not in SEEN; SEEN.add(b)
        if first and b.startswith("gone"): return self.rsp(404, b'{"error": {"code": 404, "message": "no such object"}}')
        if first and b.startswith("denied"): return self.rsp(403, b'{"error": {"code": 403, "message": "forbidden"}}')
        OBJ.pop((b, up.unquote("/".join(p[5:]))), None)
        self.rsp(200, b"{}")
    def do_GET(self):
        q, p = self.split()
        b, k = p[3], up.unquote("/".join(p[5:]))
        d = OBJ.get((b, k))
        if d is None: return self.rsp(404, b'{"error": {"code": 404, "message": "no object"}}')
        if q.get("alt", [""])[0] != "media": return self.rsp(200, meta(b, k, d))
        return self.rsp(200, d, "application/octet-stream")
srv = hs.ThreadingHTTPServer(("127.0.0.1", 0), H); srv.daemon_threads = True
print(srv.server_address[1], flush=True)
srv.serve_forever()
PYEOF
rm -f "$FIFO" && mkfifo "$FIFO"; python3 "$PY" > "$FIFO" 2>/dev/null & GCS_PID=$!
# The fixture stays up until every dead blob of the dropped tables of every attempt is gone: a disk left with blobs would send their removal to a
# dead endpoint. The disks of an attempt that this run never made do not exist, so only the attempts of `$RUN_S` are waited for.
cleanup() {
    for S in ${RUN_S:-0}; do $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT disk_object_storage_fail_commit_metadata_transaction;
        SYSTEM WAIT BLOBS CLEANUP '${CLICKHOUSE_DATABASE}_gone$S'; SYSTEM WAIT BLOBS CLEANUP '${CLICKHOUSE_DATABASE}_denied$S';
        SYSTEM WAIT BLOBS CLEANUP '${CLICKHOUSE_DATABASE}_nolog$S';" > /dev/null 2>&1; done
    kill $GCS_PID 2>/dev/null; wait $GCS_PID 2>/dev/null; rm -f "$FIFO" "$PY"
}
trap cleanup EXIT; read -r PORT < "$FIFO"; RUN_S=""
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --use_native_gcs 1 --async_insert 0 --enable_filesystem_cache 0"
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_filesystem_cache_on_write_operations 0 --use_page_cache_for_object_storage 0"
# The tables are temporary, so one attempt is one client session: a table that outlived the test on the dead fake GCS is never written to metadata
# and cannot keep the server from starting again. `$LOG_OFF` turns the log off after the CREATE TABLE of `nolog`, so of that disk only the delete of
# the rollback goes unrecorded. Every merge tree setting that the randomizer varies and that changes which files the part has is pinned below; the
# part is compact and in full storage, i.e. more than one blob, so a tolerated delete has a next object to go on to. The failpoint is server-global
# and fires once, so a background metadata transaction of the server can take an arming before the INSERT reaches it; the client then reports the
# missing FAULT_INJECTED and the attempt is repeated on fresh buckets, which the deletes of the tables of the lost attempt cannot answer for.
for S in 1 2 3; do
SQL="SET enable_blob_storage_log = 1;"; LOG_OFF=""; RUN_S="$RUN_S $S"
for BUCKET in gone denied nolog; do
    SQL="$SQL
        CREATE TEMPORARY TABLE t_$BUCKET (a UInt32) ENGINE = MergeTree ORDER BY a
        SETTINGS disk = disk(name = '${CLICKHOUSE_DATABASE}_$BUCKET$S', type = gcs, endpoint = 'http://127.0.0.1:$PORT/$BUCKET$S/p/',
            use_environment_credentials = 0, skip_access_check = 1, retry_attempts = 0),
            min_bytes_for_wide_part = 1048576, min_bytes_for_full_part_storage = 0, index_granularity = 8192, index_granularity_bytes = 10485760,
            ratio_of_defaults_for_sparse_serialization = 0.9375, compute_exact_num_defaults_for_sparse_columns = 1, serialization_info_version = 'with_types',
            enable_block_number_column = 0, enable_block_offset_column = 0, auto_statistics_types = 'basic, uniq_v2', use_const_adaptive_granularity = 0,
            enable_index_granularity_compression = 1, compress_marks = 1, compress_primary_key = 1, replace_long_file_name_to_hash = 1, max_file_name_length = 127,
            compact_parts_max_bytes_to_buffer = 134217728, compact_parts_max_granules_to_buffer = 128; $LOG_OFF
        SYSTEM ENABLE FAILPOINT disk_object_storage_fail_commit_metadata_transaction;
        INSERT INTO t_$BUCKET SELECT 1; -- { serverError FAULT_INJECTED }"
    [ "$BUCKET" = denied ] && LOG_OFF="SET enable_blob_storage_log = 0;"
done
# `max_rows_to_read = 0`: every test of the run writes to this log, so the rows of this test cannot be found without reading theirs.
LOG="FROM system.blob_storage_log WHERE event_date >= yesterday() AND disk_name"; LIM="SETTINGS max_rows_to_read = 0"
DEL="countIf(error_code != 0), anyIf(error_code, error_code != 0), countIf(error_code = 0) > 0, countIf(error_code != 0 AND error = '')"
OUT=$($CLICKHOUSE_CLIENT --query "$SQL
    SELECT '--- rows of the rolled back INSERT that are visible ---';
    SELECT 't_gone', count() FROM t_gone;
    SELECT 't_denied', count() FROM t_denied;
    SELECT 't_nolog', count() FROM t_nolog;
    SYSTEM FLUSH LOGS blob_storage_log;
    SELECT '--- deletes of the disk: failed ones, the status code of the failed one, a later delete, failed ones without a message ---';
    SELECT 'gone', $DEL $LOG = '${CLICKHOUSE_DATABASE}_gone$S' AND event_type = 'Delete' $LIM;
    SELECT 'denied', $DEL $LOG = '${CLICKHOUSE_DATABASE}_denied$S' AND event_type = 'Delete' $LIM;
    SELECT '--- delete rows and upload rows of the disk whose delete had the log turned off ---';
    SELECT 'nolog', countIf(event_type = 'Delete'), countIf(event_type = 'Upload') > 0
        $LOG = '${CLICKHOUSE_DATABASE}_nolog$S' $LIM;
    DROP TEMPORARY TABLE t_gone; DROP TEMPORARY TABLE t_denied; DROP TEMPORARY TABLE t_nolog;" 2>&1)
case "$OUT" in *'was expected'*) continue;; esac
break; done
printf '%s\n' "$OUT"
