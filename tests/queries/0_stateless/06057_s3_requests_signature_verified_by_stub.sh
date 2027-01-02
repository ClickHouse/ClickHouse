#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the USE_AWS_S3 build option and python3.

# The requests to S3 are signed with AWS Signature Version 4 by ClickHouse itself.
# The stub below is an S3 server that keeps the objects in memory and trusts nothing: for every request
# it recomputes the signature from the test credentials and from the bytes it really received (the method,
# the path, the query string, the signed headers and the SHA-256 of the body), with an implementation
# that shares no code with the server, and answers 403 `SignatureDoesNotMatch` unless they are equal.
# So every result below needs correctly signed requests: single-part and multipart uploads, reads with
# ranges, listings with a prefix, keys with characters that have to be percent-encoded, a session token.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

KEY="key_${CLICKHOUSE_DATABASE}"
SECRET="sec_${CLICKHOUSE_DATABASE}"
TOKEN="token_${CLICKHOUSE_DATABASE}"
FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$FIFO"
mkfifo "$FIFO"

python3 - "$FIFO" "$KEY" "$SECRET" "$TOKEN" <<'EOF' &
import collections, hashlib, hmac, re, sys, threading
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote, unquote
from xml.sax.saxutils import escape, unescape

FIFO, KEY, SECRET, TOKEN = sys.argv[1:5]
SERVICE = "s3"
AUTH = re.compile(r"^AWS4-HMAC-SHA256 Credential=([^/]+)/([0-9]{8})/([a-z0-9-]+)/%s/aws4_request,"
                  r" ?SignedHeaders=([a-z0-9;.*_-]+), ?Signature=([0-9a-f]{64})$" % SERVICE)

lock = threading.Lock()
objects = {}                                # (bucket, key) -> bytes
uploads = {}                                # upload id -> {part number: bytes}
verified = collections.Counter()            # operation -> number of requests with a correct signature
rejected = collections.Counter()            # reason -> number of requests

def mac(key, msg): return hmac.new(key, msg.encode(), hashlib.sha256).digest()
def encode(text, safe="-_.~"): return quote(unquote(text), safe=safe)
def etag(data): return '"%s"' % hashlib.md5(data).hexdigest()

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def signature(self, names, date, region, payload_hash):
        # https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
        raw_path, _, raw_query = self.path.partition("?")
        query = []
        for part in filter(None, raw_query.split("&")):
            name, _, value = part.partition("=")
            query.append((encode(name), encode(value)))
        headers = "".join("%s:%s\n" % (n, " ".join(self.headers[n].split())) for n in names)
        request = "\n".join([self.command, encode(raw_path, "/-_.~"), "&".join("%s=%s" % p for p in sorted(query)),
                             headers, ";".join(names), payload_hash])
        to_sign = "\n".join(["AWS4-HMAC-SHA256", self.headers["x-amz-date"], "/".join([date, region, SERVICE, "aws4_request"]),
                             hashlib.sha256(request.encode()).hexdigest()])
        key = mac(("AWS4" + SECRET).encode(), date)
        for part in (region, SERVICE, "aws4_request"):
            key = mac(key, part)
        return hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()

    def check(self, body):
        """Returns the reason to reject the request, or None."""
        raw_path = self.path.partition("?")[0]
        if raw_path != encode(raw_path, "/-_.~"):
            return "the path is not in the canonical encoding"
        authorization = self.headers.get("Authorization")
        if authorization is None:
            # Requests without a signature are for public objects only.
            return None if unquote(raw_path).startswith("/bucket/public/") else "no signature"
        signed = AUTH.match(authorization)
        if not signed:
            return "malformed Authorization header"
        key_id, date, region, names, sent = signed.groups()
        names = names.split(";")
        payload_hash = self.headers.get("x-amz-content-sha256")
        if key_id != KEY:
            return "unknown access key"
        if names != sorted(names) or any(self.headers.get(n) is None for n in names):
            return "malformed list of signed headers"
        if not {"host", "x-amz-date", "x-amz-content-sha256"}.issubset(names):
            return "a required header is not signed"
        if not self.headers["x-amz-date"].startswith(date):
            return "the date of the scope differs from the date of the request"
        if payload_hash != hashlib.sha256(body).hexdigest():
            return "the hash of the payload is wrong"
        token = self.headers.get("x-amz-security-token")
        # The object written with temporary credentials must be accessed with the session token.
        if (token is not None or raw_path == "/bucket/dir/token.csv") and (token != TOKEN or "x-amz-security-token" not in names):
            return "the session token is wrong or not signed"
        if any(n.startswith("x-amz-") and n not in names for n in map(str.lower, self.headers.keys())):
            return "an x-amz- header is not signed"
        if not hmac.compare_digest(self.signature(names, date, region, payload_hash), sent):
            return "signature mismatch"
        return None

    def respond(self, status, body=b"", headers=None, content_length=None):
        self.send_response(status)
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body) if content_length is None else content_length))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def error(self, status, code):
        self.respond(status, ("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>%s</Code><Message>%s</Message>"
                              "<RequestId>stub</RequestId></Error>" % (code, code)).encode(), {"Content-Type": "application/xml"})

    def xml(self, text):
        self.respond(200, ("<?xml version=\"1.0\" encoding=\"UTF-8\"?>" + text).encode(), {"Content-Type": "application/xml"})

    def reply(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        raw_path, _, raw_query = self.path.partition("?")

        if raw_path == "/stats":
            # Not a request to S3: the test asks what the stub has seen.
            with lock:
                lines = ["verified %s" % name for name in sorted(verified)]
                lines += ["rejected: %s" % reason for reason in sorted(rejected)]
                lines += ["object %s %d" % (key, len(data)) for (_, key), data in sorted(objects.items())]
            return self.respond(200, ("\n".join(lines) + "\n").encode())

        reason = self.check(body)
        if reason is not None:
            with lock:
                rejected[reason] += 1
            return self.error(403, "SignatureDoesNotMatch" if self.headers.get("Authorization") else "AccessDenied")

        params = {}
        for part in filter(None, raw_query.split("&")):
            name, _, value = part.partition("=")
            params[unquote(name)] = unquote(value)
        bucket, _, key = unquote(raw_path)[1:].partition("/")
        method = self.command

        with lock:
            if not key:
                if method == "GET" and params.get("list-type") == "2":
                    verified["ListObjectsV2"] += 1
                    prefix = params.get("prefix", "")
                    found = sorted((k, d) for (b, k), d in objects.items() if b == bucket and k.startswith(prefix))
                    # The timestamp is on its own line, surrounded by whitespace, which is still a valid time.
                    contents = "".join(
                        "<Contents><Key>%s</Key><LastModified>\n  2024-01-01T00:00:00.000Z\n</LastModified><ETag>%s</ETag>"
                        "<Size>%d</Size><StorageClass>STANDARD</StorageClass></Contents>" % (escape(k), escape(etag(d)), len(d))
                        for k, d in found)
                    return self.xml("<ListBucketResult><Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount>"
                                    "<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>%s</ListBucketResult>"
                                    % (escape(bucket), escape(prefix), len(found), contents))
                if method == "POST" and "delete" in params:
                    verified["DeleteObjects"] += 1
                    for name in re.findall(r"<Key>(.*?)</Key>", body.decode(), re.S):
                        objects.pop((bucket, unescape(name)), None)
                    return self.xml("<DeleteResult></DeleteResult>")
                return self.error(400, "InvalidRequest")

            if method == "POST" and "uploads" in params:
                verified["CreateMultipartUpload"] += 1
                upload_id = "upload-%d" % (len(uploads) + 1)
                uploads[upload_id] = {}
                return self.xml("<InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId>"
                                "</InitiateMultipartUploadResult>" % (escape(bucket), escape(key), upload_id))
            if "uploadId" in params:
                parts = uploads.get(params["uploadId"])
                if parts is None:
                    return self.error(404, "NoSuchUpload")
                if method == "PUT":
                    verified["UploadPart"] += 1
                    parts[int(params["partNumber"])] = body
                    return self.respond(200, b"", {"ETag": etag(body)})
                if method == "POST":
                    verified["CompleteMultipartUpload"] += 1
                    numbers = [int(n) for n in re.findall(r"<PartNumber>(\d+)</PartNumber>", body.decode())]
                    if numbers != sorted(parts):
                        return self.error(400, "InvalidPart")
                    data = b"".join(parts[n] for n in numbers)
                    objects[(bucket, key)] = data
                    del uploads[params["uploadId"]]
                    return self.xml("<CompleteMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><ETag>%s</ETag>"
                                    "</CompleteMultipartUploadResult>" % (escape(bucket), escape(key), escape(etag(data))))
                if method == "DELETE":
                    verified["AbortMultipartUpload"] += 1
                    del uploads[params["uploadId"]]
                    return self.respond(204)
                return self.error(400, "InvalidRequest")

            if method == "PUT":
                verified["PutObject"] += 1
                objects[(bucket, key)] = body
                return self.respond(200, b"", {"ETag": etag(body)})
            if method == "DELETE":
                verified["DeleteObject"] += 1
                objects.pop((bucket, key), None)
                return self.respond(204)
            if method in ("GET", "HEAD"):
                data = objects.get((bucket, key))
                if data is None:
                    return self.error(404, "NoSuchKey")
                verified["GetObject" if method == "GET" else "HeadObject"] += 1
                headers = {"ETag": etag(data), "Last-Modified": formatdate(1704067200, usegmt=True), "Accept-Ranges": "bytes",
                           "Content-Type": "binary/octet-stream"}
                requested = re.match(r"^bytes=(\d+)-(\d*)$", self.headers.get("Range") or "")
                if requested and method == "GET":
                    begin = int(requested.group(1))
                    end = min(int(requested.group(2)) if requested.group(2) else len(data) - 1, len(data) - 1)
                    if begin >= len(data):
                        return self.error(416, "InvalidRange")
                    headers["Content-Range"] = "bytes %d-%d/%d" % (begin, end, len(data))
                    return self.respond(206, data[begin:end + 1], headers)
                return self.respond(200, data, headers)
            return self.error(400, "InvalidRequest")

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = reply

    def log_message(self, *args):
        pass  # Keep stderr empty; a traceback is still reported.

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
open(FIFO, "w").write(str(server.server_address[1]) + "\n")
server.serve_forever()
EOF
STUB_PID=$!
trap 'kill ${STUB_PID} 2>/dev/null; rm -f "${FIFO}"' EXIT
read -r PORT < "$FIFO"

ENDPOINT="http://127.0.0.1:${PORT}/bucket"

err_code() {
    ${CLICKHOUSE_CLIENT} --query "$1" 2>&1 | grep -oE '\([A-Z][A-Z_0-9]+\)' | tail -1
}

echo "-- a single-part upload, and reading it back"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION s3('${ENDPOINT}/dir/simple.csv', '${KEY}', '${SECRET}', 'CSV', 'x UInt64, s String')
    SELECT number, toString(number) FROM numbers(10) SETTINGS s3_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --query "
    SELECT count(), sum(x) FROM s3('${ENDPOINT}/dir/simple.csv', '${KEY}', '${SECRET}', 'CSV', 'x UInt64, s String')"

echo "-- a key with characters that have to be percent-encoded in the path"
# In the URL the space and the bytes of the Cyrillic letters are percent-encoded; the key has them as they are.
SPECIAL='dir/sp%20ace+plus=eq&amp@at,comma;semi!bang$dollar(paren)~tilde:colon/%D1%8E%D0%BD%D0%B8%D0%BA%D0%BE%D0%B4.csv'
${CLICKHOUSE_CLIENT} --param_url "${ENDPOINT}/${SPECIAL}" --query "
    INSERT INTO FUNCTION s3({url:String}, '${KEY}', '${SECRET}', 'CSV', 'x UInt64')
    SELECT number FROM numbers(5) SETTINGS s3_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --param_url "${ENDPOINT}/${SPECIAL}" --query "
    SELECT count(), sum(x) FROM s3({url:String}, '${KEY}', '${SECRET}', 'CSV', 'x UInt64')"

echo "-- a listing whose prefix has characters that have to be percent-encoded in the query string, and the time of its objects"
LISTED='list/sp%20ace=eq&amp@at,comma;semi!bang~tilde:colon/%D1%8E%D0%BD%D0%B8%D0%BA%D0%BE%D0%B4'
for i in 1 2 3
do
    ${CLICKHOUSE_CLIENT} --param_url "${ENDPOINT}/${LISTED}_${i}.csv" --query "
        INSERT INTO FUNCTION s3({url:String}, '${KEY}', '${SECRET}', 'CSV', 'x UInt64')
        SELECT number FROM numbers(${i}) SETTINGS s3_truncate_on_insert = 1"
done
${CLICKHOUSE_CLIENT} --param_url "${ENDPOINT}/${LISTED}_*.csv" --query "
    SELECT count(), sum(x), uniqExact(_file), min(toUnixTimestamp(_time)), max(toUnixTimestamp(_time)) FROM s3({url:String}, '${KEY}', '${SECRET}', 'CSV', 'x UInt64')"

echo "-- a multipart upload"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION s3('${ENDPOINT}/dir/multipart.bin', '${KEY}', '${SECRET}', 'RowBinary', 'x UInt64')
    SELECT number FROM numbers(2000000)
    SETTINGS s3_truncate_on_insert = 1, s3_max_single_part_upload_size = 1048576, s3_min_upload_part_size = 5242880,
        s3_max_inflight_parts_for_one_file = 2"
${CLICKHOUSE_CLIENT} --query "
    SELECT count(), sum(x) FROM s3('${ENDPOINT}/dir/multipart.bin', '${KEY}', '${SECRET}', 'RowBinary', 'x UInt64')"

echo "-- temporary credentials: the session token is sent and signed"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION s3('${ENDPOINT}/dir/token.csv', '${KEY}', '${SECRET}', '${TOKEN}', 'CSV', 'x UInt64')
    SELECT number FROM numbers(3) SETTINGS s3_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --query "
    SELECT count(), sum(x) FROM s3('${ENDPOINT}/dir/token.csv', '${KEY}', '${SECRET}', '${TOKEN}', 'CSV', 'x UInt64')"

echo "-- requests without a signature"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION s3('${ENDPOINT}/public/anonymous.csv', NOSIGN, 'CSV', 'x UInt64')
    SELECT number FROM numbers(4) SETTINGS s3_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM s3('${ENDPOINT}/public/anonymous.csv', NOSIGN, 'CSV', 'x UInt64')"
err_code "SELECT count() FROM s3('${ENDPOINT}/dir/simple.csv', NOSIGN, 'CSV', 'x UInt64, s String')"

echo "-- a wrong secret key is a wrong signature"
err_code "SELECT count() FROM s3('${ENDPOINT}/dir/simple.csv', '${KEY}', 'wrong', 'CSV', 'x UInt64, s String')"

echo "-- what the stub has seen: the operations whose signatures it verified, the reasons of the rejections, the objects"
# `HeadObject` depends on the settings: the size of an object is also known from a listing or from a ranged read.
curl -sS "http://127.0.0.1:${PORT}/stats" | grep -v -F 'verified HeadObject' | sed "s/${CLICKHOUSE_DATABASE}/default/g"
