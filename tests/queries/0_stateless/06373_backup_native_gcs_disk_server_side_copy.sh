#!/usr/bin/env bash
# Tags: no-fasttest, no-shared-merge-tree
# Tag no-fasttest: the native GCS backend is not in the fast-test build.
# Tag no-shared-merge-tree: the test counts the requests of the `MergeTree` backup path to custom disks, and the backup of
# a `SharedMergeTree` table on the encrypted disk reads its data file once more.
#
# `BACKUP` of a table on a native GCS disk to an `S3(...)` destination of the same service, and `RESTORE` from it, copy
# the files inside the service (`objects.rewrite`) instead of streaming them through the server.
#
# A fake GCS serves both of its APIs, the JSON one to the disk and the S3-compatible XML one to the backup, over the same
# objects. It counts the server-side copies, and the objects of at least 1 MB (the data file of the table) that were
# downloaded from it and uploaded to it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BUILT=$(${CLICKHOUSE_LOCAL} -q "SELECT value FROM system.build_options WHERE name = 'USE_GOOGLE_CLOUD'")
if [ "$BUILT" != "1" ]; then
    cat "${CUR_DIR}/$(basename "${BASH_SOURCE[0]}" .sh).reference"
    exit 0
fi

DIR="$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DIR}"
mkdir -p "${DIR}"

FIFO="${DIR}/port"
mkfifo "${FIFO}"
python3 - > "${FIFO}" 2>/dev/null <<'PY' &
import base64, hashlib, json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape

BIG = 1000000
GENERATION = "1700000000000001"
lock = Lock()
objects = {}  # (bucket, name) -> data
uploads = {}  # id of a resumable or multipart upload -> [bucket, name, data or parts]
stats = {"copied": 0, "refused": 0, "downloaded": set(), "uploaded": set(), "attempts": 0, "metadata_failed": False}
fail_next_bucket_metadata = [False]  # set by the test: the next `buckets.get` answers 503

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True  # the headers and the body are separate writes: do not wait for a delayed ACK between
    def log_message(self, *args):  # the fake service is silent, the test owns stderr
        return
    def reply(self, code, body=b"", content_type="application/json", headers=()):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)
    def json(self, value):
        self.reply(200, json.dumps(value).encode())
    def refuse(self, code, reason):
        self.reply(code, json.dumps({"error": {"code": code, "message": reason, "errors": [{"reason": reason}]}}).encode())
    def body(self):
        if self.headers.get("Transfer-Encoding", "").lower() != "chunked":
            return self.rfile.read(int(self.headers.get("Content-Length", 0)))
        data = b""
        while size := int(self.rfile.readline().split(b";")[0], 16):
            data += self.rfile.read(size)
            self.rfile.readline()
        self.rfile.readline()
        return data
    def metadata(self, bucket, name):
        data = objects[bucket, name]
        return {"kind": "storage#object", "name": name, "bucket": bucket, "generation": GENERATION, "metageneration": "1",
            "size": str(len(data)), "etag": "etag1", "updated": "2020-01-01T00:00:00Z",
            "timeCreated": "2020-01-01T00:00:00Z", "contentType": "application/octet-stream",
            "md5Hash": base64.b64encode(hashlib.md5(data).digest()).decode()}
    def store(self, bucket, name, data):
        with lock:
            objects[bucket, name] = data
            if len(data) >= BIG:
                stats["uploaded"].add(name)
    def send_object(self, bucket, name, headers=()):
        data = objects[bucket, name]
        if len(data) >= BIG and self.command == "GET":
            with lock:
                stats["downloaded"].add(name)
        span = self.headers.get("Range")
        if span:
            begin, _, end = span[len("bytes="):].partition("-")
            low, high = int(begin), min(len(data), int(end) + 1) if end else len(data)
            if low >= len(data):
                return self.reply(416)
            headers = [*headers, ("Content-Range", "bytes %d-%d/%d" % (low, high - 1, len(data)))]
            data = data[low:high]
        self.reply(206 if span else 200, data, "application/octet-stream", headers)

    def handle_json(self, path, query):
        parts = path.split("/")  # [upload|download,] storage, v1, b, <bucket>, o[, <object>[, rewriteTo, b, <bucket>, o, <object>]]
        parts = [unquote(part) for part in parts[parts.index("b") + 1:]]
        bucket, name = parts[0], parts[2] if len(parts) > 2 else ""
        if len(parts) == 1:  # buckets.get
            if bucket == "no-metadata":
                return self.refuse(403, "forbidden")
            with lock:
                failed = fail_next_bucket_metadata[0]
                fail_next_bucket_metadata[0] = False
                stats["metadata_failed"] |= failed
            if failed:
                return self.refuse(503, "backendError")
            return self.json({"name": bucket, "storageClass": "NEARLINE" if bucket == "backups" else "STANDARD"})
        upload = query.get("uploadType", [""])[0]
        if upload:
            data = self.body()
            if "upload_id" in query:
                session = uploads[query["upload_id"][0]]
                session[2] += data
                if self.headers.get("Content-Range", "").endswith("/*"):
                    return self.reply(308, headers=[("Range", "bytes=0-%d" % (len(session[2]) - 1))])
                self.store(*session)
                return self.json(self.metadata(*session[:2]))
            name = query.get("name", [""])[0]
            if upload == "resumable":
                name = name or json.loads(data)["name"]
                with lock:
                    upload_id = str(len(uploads))
                    uploads[upload_id] = [bucket, name, b""]
                return self.reply(200, headers=[("Location", "http://%s%s?uploadType=resumable&upload_id=%s"
                    % (self.headers["Host"], path, upload_id))])
            if upload == "multipart":  # the metadata, then the data
                boundary = b"--" + self.headers["Content-Type"].split("boundary=")[1].strip('"').encode()
                chunks = data.split(boundary, 2)
                name = name or json.loads(chunks[1].split(b"\r\n\r\n", 1)[1])["name"]
                data = chunks[2].split(b"\r\n\r\n", 1)[1].rsplit(b"\r\n" + boundary + b"--", 1)[0]
            self.store(bucket, name, data)
            return self.json(self.metadata(bucket, name))
        body = self.body()
        if not name:
            prefix = query.get("prefix", [""])[0]
            return self.json({"kind": "storage#objects",
                "items": [self.metadata(*key) for key in sorted(objects) if key[0] == bucket and key[1].startswith(prefix)]})
        if (bucket, name) not in objects:
            return self.refuse(404, "notFound")
        if len(parts) > 3:
            dest_bucket, dest_name = parts[5], parts[7]
            if "ifSourceGenerationMatch" in query and query["ifSourceGenerationMatch"] != [GENERATION]:
                return self.refuse(412, "conditionNotMet")
            expected = "NEARLINE" if dest_bucket == "backups" else "STANDARD"
            if dest_name.startswith("archive/"):
                expected = "ARCHIVE"
            if json.loads(body or b"{}").get("storageClass") != expected:
                return self.refuse(400, "wrongStorageClass")
            with lock:
                # Fail the first rewrite of the data file in both directions for the first backup.
                if len(objects[bucket, name]) >= BIG and (
                        (dest_bucket == "backups" and dest_name.startswith("backup/"))
                        or (bucket == "backups" and name.startswith("backup/"))):
                    stats["attempts"] += 1
                    if stats["attempts"] == 1:
                        return self.refuse(503, "backendError")
                if "forbidden" in (bucket, dest_bucket):  # the bucket that the credentials of the disk have no access to
                    stats["refused"] += 1
                else:
                    stats["copied"] += 1
                    objects[dest_bucket, dest_name] = objects[bucket, name]
            if "forbidden" in (bucket, dest_bucket):
                return self.refuse(403, "forbidden")
            size = str(len(objects[bucket, name]))
            return self.json({"kind": "storage#rewriteResponse", "done": True, "objectSize": size,
                "totalBytesRewritten": size, "resource": self.metadata(dest_bucket, dest_name)})
        if self.command == "DELETE":
            with lock:
                objects.pop((bucket, name), None)
            return self.reply(204)
        if query.get("alt") == ["media"]:
            return self.send_object(bucket, name, [("x-goog-generation", GENERATION)])
        self.json(self.metadata(bucket, name))

    def handle_xml(self, path, query):
        bucket, _, name = unquote(path[1:]).partition("/")
        data = self.body()
        if bucket == "encrypted" and self.command == "PUT" and self.headers.get("x-goog-encryption-kms-key-name") != "backup-key":
            return self.reply(403, b"<Error><Code>AccessDenied</Code></Error>", "application/xml")
        etag = [("ETag", '"etag"')]
        if self.command == "POST":  # a multipart upload
            if "uploads" in query:
                with lock:
                    upload_id = str(len(uploads))
                    uploads[upload_id] = [bucket, name, {}]
                return self.reply(200, ("<InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId>"
                    "</InitiateMultipartUploadResult>" % (bucket, escape(name), upload_id)).encode(), "application/xml")
            parts = uploads[query["uploadId"][0]][2]
            self.store(bucket, name, b"".join(parts[number] for number in sorted(parts)))
            return self.reply(200, b"<CompleteMultipartUploadResult><ETag>etag</ETag></CompleteMultipartUploadResult>", "application/xml")
        if self.command == "PUT":
            if "partNumber" in query:
                uploads[query["uploadId"][0]][2][int(query["partNumber"][0])] = data
            else:
                self.store(bucket, name, data)
            return self.reply(200, headers=etag)
        if (bucket, name) not in objects:
            return self.reply(404, b"<Error><Code>NoSuchKey</Code></Error>", "application/xml")
        if self.command == "DELETE":
            with lock:
                objects.pop((bucket, name), None)
            return self.reply(204)
        auth = self.headers.get("Authorization", "")
        generation = GENERATION
        if len(objects[bucket, name]) >= BIG:
            # `limited` cannot read the file. `stale` could read a previous generation of the same size
            # at the time of `HEAD`, but the replacement is only readable by the disk.
            if "Credential=limited/" in auth or ("Credential=stale/" in auth and self.command == "GET"):
                return self.reply(403, b"<Error><Code>AccessDenied</Code></Error>", "application/xml")
            if "Credential=stale/" in auth:
                generation = str(int(GENERATION) - 1)
        if "Credential=unversioned/" not in auth:
            etag.append(("x-goog-generation", generation))
        self.send_object(bucket, name, etag)

    def handle_request(self):
        url = urlsplit(self.path)
        query = parse_qs(url.query, keep_blank_values=True)
        if url.path in ("/stats", "/fail_bucket_metadata") and self.command != "GET":
            return self.reply(200, b"", "text/plain")  # a `HEAD` of the `url` table function must not reset anything
        if url.path == "/stats":  # for the test itself: what has happened since the last such request
            with lock:
                line = "server-side copies: %s, refused: %s, data files downloaded: %d, uploaded: %d\n" % (
                    "yes" if stats["copied"] else "no", "yes" if stats["refused"] else "no",
                    len(stats["downloaded"]), len(stats["uploaded"]))
                if stats["attempts"]:
                    line += "    data file rewrite attempts: %d\n" % stats["attempts"]
                if stats["metadata_failed"]:
                    line += "    a bucket metadata request failed once\n"
                stats.update({"copied": 0, "refused": 0, "downloaded": set(), "uploaded": set(), "attempts": 0,
                    "metadata_failed": False})
            return self.reply(200, line.encode(), "text/plain")
        if url.path == "/fail_bucket_metadata":  # for the test itself: answer 503 to the next `buckets.get`
            with lock:
                fail_next_bucket_metadata[0] = True
            return self.reply(200, b"", "text/plain")
        if "/storage/v1/b/" in url.path:
            return self.handle_json(url.path, query)
        self.handle_xml(url.path, query)
    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = handle_request

# Loading all the tables at startup opens many connections at once, with disk retries disabled.
ThreadingHTTPServer.request_queue_size = 128
server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
other = ThreadingHTTPServer(("127.0.0.1", 0), Handler)  # another endpoint over the same objects
Thread(target=other.serve_forever, daemon=True).start()
print(server.server_address[1], other.server_address[1], flush=True)
server.serve_forever()
PY
FAKE_PID=$!
trap 'kill ${FAKE_PID} 2>/dev/null; wait ${FAKE_PID} 2>/dev/null; rm -rf "${DIR}"' EXIT
read -r PORT OTHER_PORT < "${FIFO}"   # blocks until the fake service is bound and has announced its ports
URL="http://127.0.0.1:${PORT}"

cat > "${DIR}/config.xml" <<EOF
<clickhouse>
    <s3>
        <encrypted>
            <endpoint>${URL}/encrypted/</endpoint>
            <access_key_id>key</access_key_id>
            <secret_access_key>secret</secret_access_key>
            <header>x-goog-encryption-kms-key-name: backup-key</header>
        </encrypted>
    </s3>
</clickhouse>
EOF

# All the queries run in a single `clickhouse-local` process: every start of it loads all the tables from their disks,
# which would make the test too slow. A failed query prints its error and the session goes on with the next one.
run() {
    # shellcheck disable=SC2086 # CLICKHOUSE_LOCAL includes arguments.
    env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
        ${CLICKHOUSE_LOCAL} --config-file "${DIR}/config.xml" --path "${DIR}/local" --use_native_gcs 1 --async_insert 0 \
        --ignore-error --query "$1" 2>&1
}

QUERIES=""
# Asks the fake service for something, the answer is not printed.
ask() {
    QUERIES+="SELECT * FROM url('${URL}/$1', RawBLOB) FORMAT Null;"
}
# Arguments: the title, the query. Prints the outcome of the query and what the fake service saw meanwhile.
check() {
    QUERIES+="SELECT 'title: $1' FORMAT TSVRaw; $2 FORMAT TSVRaw; SELECT * FROM url('${URL}/stats', RawBLOB) FORMAT RawBLOB;"
}
# The same, but only the outcome of the query is printed.
check_outcome() {
    QUERIES+="SELECT 'title: $1' FORMAT TSVRaw; $2 FORMAT TSVRaw;"
}

GCS_DISK="disk(name = 'native_gcs', type = object_storage, object_storage_type = gcs, metadata_type = local,
    endpoint = '${URL}/bucket/disk/', no_sign_request = true, retry_attempts = 0)"
ENCRYPTED_DISK="disk(name = 'encrypted_gcs', type = encrypted, key = '1234567812345678', disk = ${GCS_DISK})"
NESTED_DISK="disk(name = 'nested_encrypted_gcs', type = encrypted, key = '8765432187654321', disk = ${ENCRYPTED_DISK})"
HEADERS_DISK="disk(name = 'headers_gcs', type = object_storage, object_storage_type = gcs, metadata_type = local,
    endpoint = '${URL}/bucket/headers_disk/', no_sign_request = true, header0 = 'x-goog-meta-test: 1')"

for table_and_disk in "data ${GCS_DISK}" "encrypted ${ENCRYPTED_DISK}" "nested ${NESTED_DISK}" "headers ${HEADERS_DISK}"; do
    QUERIES+="
CREATE TABLE ${table_and_disk%% *} (n UInt64, s String CODEC(NONE)) ENGINE = MergeTree ORDER BY n
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, disk = ${table_and_disk#* };
INSERT INTO ${table_and_disk%% *} SELECT number, randomString(1000) FROM numbers(2000);
"
done
ask stats

# A single retry is allowed by the backup settings, even though the disk itself allows none. It applies to the rewrites
# and to the request for the storage class of the destination bucket.
ask fail_bucket_metadata
check "backup" "BACKUP TABLE data TO S3('${URL}/backups/backup', 'key', 'secret') SETTINGS backup_restore_s3_retry_attempts = 1"
ask fail_bucket_metadata
check "restore" "RESTORE TABLE data AS restored FROM S3('${URL}/backups/backup', 'key', 'secret') SETTINGS backup_restore_s3_retry_attempts = 1"
check "restore without a generation" \
    "RESTORE TABLE data AS restored_unversioned FROM S3('${URL}/backups/backup', 'unversioned', 'secret')"

check "backup with explicit storage class" \
    "BACKUP TABLE data TO S3('${URL}/backups/archive', 'key', 'secret') SETTINGS s3_storage_class = 'ARCHIVE'"
check "backup without bucket metadata access" "BACKUP TABLE data TO S3('${URL}/no-metadata/backup', 'key', 'secret')"
check "backup with encryption header" "BACKUP TABLE data TO S3('${URL}/encrypted/backup')"

check "backup, allow_s3_native_copy = 0" \
    "BACKUP TABLE data TO S3('${URL}/bucket/streamed', 'key', 'secret') SETTINGS allow_s3_native_copy = 0"

# The same objects, but through another endpoint: the disk must not copy them to a bucket of its own endpoint.
check "backup to another endpoint" "BACKUP TABLE data TO S3('http://127.0.0.1:${OTHER_PORT}/backups/other', 'key', 'secret')"

# The objects of a disk with one encryption layer are what the backup stores, but not with two.
check "backup of an encrypted disk" "BACKUP TABLE encrypted TO S3('${URL}/backups/encrypted', 'key', 'secret')"
check "restore to an encrypted disk" \
    "RESTORE TABLE encrypted AS restored_encrypted FROM S3('${URL}/backups/encrypted', 'key', 'secret')"
check "backup of a doubly encrypted disk" "BACKUP TABLE nested TO S3('${URL}/backups/nested', 'key', 'secret')"
check "restore to a doubly encrypted disk" \
    "RESTORE TABLE nested AS restored_nested FROM S3('${URL}/backups/nested', 'key', 'secret')"
check "backup of a doubly encrypted disk without server-side copy" \
    "BACKUP TABLE nested TO S3('${URL}/backups/nested_streamed', 'key', 'secret') SETTINGS allow_s3_native_copy = 0"
check "restore it to a doubly encrypted disk" \
    "RESTORE TABLE nested AS restored_nested_streamed FROM S3('${URL}/backups/nested_streamed', 'key', 'secret')"

# The headers of the disk go with every request of its client, so they would apply to the copy in the backup too
# (e.g. `x-goog-encryption-*` would encrypt it with the key of the disk).
check "backup of a disk with headers" "BACKUP TABLE headers TO S3('${URL}/backups/headers', 'key', 'secret')"
check "restore to a disk with headers" \
    "RESTORE TABLE headers AS restored_headers FROM S3('${URL}/backups/headers', 'key', 'secret')"

# The credentials of the disk have no access to the bucket of the backup, the credentials of the backup do.
check "backup to a bucket the disk cannot access" "BACKUP TABLE data TO S3('${URL}/forbidden/backup', 'key', 'secret')"
check "restore from a bucket the disk cannot access" \
    "RESTORE TABLE data AS restored_through_buffers FROM S3('${URL}/forbidden/backup', 'key', 'secret')"

# The disk can read the data file, but the credentials of the query cannot: the disk must not read it for the query.
check_outcome "restore with credentials that cannot read the data" \
    "RESTORE TABLE data AS stolen FROM S3('${URL}/backups/backup', 'limited', 'secret')"
check_outcome "restore after the data file was replaced" \
    "RESTORE TABLE data AS replaced FROM S3('${URL}/backups/archive', 'stale', 'secret')"

QUERIES+="SELECT 'the restored tables are equal to the original one:' FORMAT TSVRaw;"
for pair in "data restored" "data restored_unversioned" "data restored_through_buffers" "encrypted restored_encrypted" "nested restored_nested" \
    "nested restored_nested_streamed" "headers restored_headers"; do
    QUERIES+="SELECT '${pair#* }', (SELECT (count(), sum(cityHash64(n, s))) FROM ${pair%% *}) = (SELECT (count(), sum(cityHash64(n, s))) FROM ${pair#* });"
done

# A title is followed by the outcome of its query: the status of the backup or the restore, or the error. The answer of
# the fake service about what it saw meanwhile follows the outcome.
run "${QUERIES}" | awk '
    /^title: / { title = substr($0, 8); next }
    /^Received exception:$|^\(query: / { next }
    title != "" {
        if (match($0, /BACKUP_CREATED|RESTORED|S3_ERROR|GOOGLE_CLOUD_ERROR/))
            print title ": " substr($0, RSTART, RLENGTH)
        else
            print title ": " $0
        title = ""
        next
    }
    /^server-side copies: / { print "    " $0; next }
    { print }'
