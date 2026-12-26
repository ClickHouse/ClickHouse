#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the USE_AWS_S3 build option and python3.

# The requests to a directory bucket of S3 Express One Zone (a bucket named `name--zone--x-s3`) are signed for
# the `s3express` service with the credentials of a session, which `CreateSession` gives for the bucket,
# and carry its token in `x-amz-s3session-token`. `CreateSession` itself is signed with the keys of the client.
# A directory bucket on an IP endpoint is addressed by the path. The stub below is such an endpoint: it recomputes
# every signature from the bytes it received and the secret key of the access key that signed the request,
# and answers 403 unless they match. A revoked session gives 403 too, and the client has to create a new one.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

KEY="key_${CLICKHOUSE_DATABASE}"
SECRET="sec_${CLICKHOUSE_DATABASE}"
BUCKET="bucket--usw2-az1--x-s3"
FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$FIFO"
mkfifo "$FIFO"

python3 - "$FIFO" "$KEY" "$SECRET" "$BUCKET" <<'EOF' &
import collections, hashlib, hmac, re, sys, threading
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote, unquote

FIFO, KEY, SECRET, BUCKET = sys.argv[1:5]
SERVICE = "s3express"
AUTH = re.compile(r"^AWS4-HMAC-SHA256 Credential=([^/]+)/([0-9]{8})/([a-z0-9-]+)/%s/aws4_request,"
                  r" ?SignedHeaders=([a-z0-9;.*_-]+), ?Signature=([0-9a-f]{64})$" % SERVICE)

lock = threading.Lock()
objects = {}                        # key -> bytes
sessions = {}                       # access key of a session -> (secret key, token); only the ones that are not revoked
created = 0                         # the number of sessions created
created_after_revocation = 0
revoked = False
seen = collections.Counter()        # "operation signed with what" -> number of requests
rejected = collections.Counter()    # reason -> number of requests

def mac(key, msg): return hmac.new(key, msg.encode(), hashlib.sha256).digest()
def encode(text, safe="-_.~"): return quote(unquote(text), safe=safe)
def etag(data): return '"%s"' % hashlib.md5(data).hexdigest()

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def signature(self, secret, names, date, region, payload_hash):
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
        key = mac(("AWS4" + secret).encode(), date)
        for part in (region, SERVICE, "aws4_request"):
            key = mac(key, part)
        return hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()

    def check(self, body, is_create_session):
        """Returns (the reason to reject the request or None, what it is signed with)."""
        authorization = self.headers.get("Authorization")
        if authorization is None:
            return "no signature", None
        signed = AUTH.match(authorization)
        if not signed:
            return "malformed Authorization header or not signed for s3express", None
        key_id, date, region, names, sent = signed.groups()
        names = names.split(";")
        payload_hash = self.headers.get("x-amz-content-sha256")
        token = self.headers.get("x-amz-s3session-token")
        if key_id == KEY:
            # `CreateSession` and the requests that cannot use a session are signed with the keys of the client.
            if token is not None:
                return "a session token with the keys of the client", None
            secret, signed_with = SECRET, "the keys of the client"
        else:
            session = sessions.get(key_id)
            if session is None:
                return "an unknown or revoked session", None
            if is_create_session:
                return "CreateSession signed with a session", None
            secret, expected_token = session
            if token != expected_token or "x-amz-s3session-token" not in names:
                return "the session token is missing, wrong or not signed", None
            signed_with = "a session"
        if names != sorted(names) or any(self.headers.get(n) is None for n in names):
            return "malformed list of signed headers", None
        if not {"host", "x-amz-date", "x-amz-content-sha256"}.issubset(names):
            return "a required header is not signed", None
        if payload_hash != hashlib.sha256(body).hexdigest():
            return "the hash of the payload is wrong", None
        if any(n.startswith("x-amz-") and n not in names for n in map(str.lower, self.headers.keys())):
            return "an x-amz- header is not signed", None
        if not hmac.compare_digest(self.signature(secret, names, date, region, payload_hash), sent):
            return "signature mismatch", None
        return None, signed_with

    def respond(self, status, body=b"", headers=None):
        self.send_response(status)
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def error(self, status, code):
        self.respond(status, ("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>%s</Code><Message>%s</Message>"
                              "<RequestId>stub</RequestId></Error>" % (code, code)).encode(), {"Content-Type": "application/xml"})

    def xml(self, text):
        self.respond(200, ("<?xml version=\"1.0\" encoding=\"UTF-8\"?>" + text).encode(), {"Content-Type": "application/xml"})

    def reply(self):
        global created, created_after_revocation, revoked
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        raw_path, _, raw_query = self.path.partition("?")

        # Not requests to S3: the test asks what the stub has seen, or revokes the sessions.
        if raw_path == "/stats":
            with lock:
                lines = ["%s" % name for name in sorted(seen)]
                lines += ["rejected: %s" % reason for reason in sorted(rejected)]
                lines += ["created a session: %s" % ("yes" if created else "no")]
                lines += ["created a session after the revocation: %s" % ("yes" if created_after_revocation else "no")]
            return self.respond(200, ("\n".join(lines) + "\n").encode())
        if raw_path == "/revoke":
            with lock:
                sessions.clear()
                revoked = True
            return self.respond(200, b"")

        params = {}
        for part in filter(None, raw_query.split("&")):
            name, _, value = part.partition("=")
            params[unquote(name)] = unquote(value)
        bucket, _, key = unquote(raw_path)[1:].partition("/")
        method = self.command
        is_create_session = not key and method == "GET" and "session" in params

        with lock:
            reason, signed_with = self.check(body, is_create_session)
            if reason is not None:
                rejected[reason] += 1
                return self.error(403, "AccessDenied")
            if bucket != BUCKET:
                return self.error(404, "NoSuchBucket")

            def operation(name):
                seen["%s signed with %s" % (name, signed_with)] += 1

            if is_create_session:
                operation("CreateSession")
                created += 1
                if revoked:
                    created_after_revocation += 1
                access_key, secret, token = "skey%d" % created, "ssec%d" % created, "stok%d" % created
                sessions[access_key] = (secret, token)
                return self.xml("<CreateSessionResult><Credentials><SessionToken>%s</SessionToken><SecretAccessKey>%s</SecretAccessKey>"
                                "<AccessKeyId>%s</AccessKeyId><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials>"
                                "</CreateSessionResult>" % (token, secret, access_key))
            if not key:
                if method == "HEAD":
                    operation("HeadBucket")
                    return self.respond(200)
                if method == "GET" and params.get("list-type") == "2":
                    operation("ListObjectsV2")
                    prefix = params.get("prefix", "")
                    found = sorted((k, d) for k, d in objects.items() if k.startswith(prefix))
                    contents = "".join(
                        "<Contents><Key>%s</Key><LastModified>2024-01-01T00:00:00.000Z</LastModified><ETag>%s</ETag>"
                        "<Size>%d</Size><StorageClass>EXPRESS_ONEZONE</StorageClass></Contents>" % (k, etag(d), len(d))
                        for k, d in found)
                    return self.xml("<ListBucketResult><Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount>"
                                    "<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>%s</ListBucketResult>"
                                    % (bucket, prefix, len(found), contents))
                return self.error(400, "InvalidRequest")
            if method == "PUT":
                operation("PutObject")
                objects[key] = body
                return self.respond(200, b"", {"ETag": etag(body)})
            if method in ("GET", "HEAD"):
                data = objects.get(key)
                if data is None:
                    return self.error(404, "NoSuchKey")
                operation("GetObject" if method == "GET" else "HeadObject")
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

ENDPOINT="http://127.0.0.1:${PORT}/${BUCKET}"

echo "-- an upload to a directory bucket, a read and a listing of it"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION s3('${ENDPOINT}/dir/a.csv', '${KEY}', '${SECRET}', 'CSV', 'x UInt64')
    SELECT number FROM numbers(10) SETTINGS s3_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM s3('${ENDPOINT}/dir/a.csv', '${KEY}', '${SECRET}', 'CSV', 'x UInt64')"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x), uniqExact(_file) FROM s3('${ENDPOINT}/dir/*.csv', '${KEY}', '${SECRET}', 'CSV', 'x UInt64')"

echo "-- the sessions are revoked: a request that is rejected with 403 drops the session, and a new one is created"
# One table, so that the queries share the client with its sessions. The first read after the revocation uses the
# session that is cached and may fail with the 403 or succeed with a new session, depending on the retries.
${CLICKHOUSE_CLIENT} --ignore-error --query "
    DROP TABLE IF EXISTS t_s3express;
    CREATE TABLE t_s3express (x UInt64) ENGINE = S3('${ENDPOINT}/dir/a.csv', '${KEY}', '${SECRET}', 'CSV');
    SELECT count(), sum(x) FROM t_s3express;
    SELECT * FROM url('http://127.0.0.1:${PORT}/revoke', RawBLOB) FORMAT Null;
    SELECT count() FROM t_s3express FORMAT Null;
    SELECT count(), sum(x) FROM t_s3express;
    DROP TABLE t_s3express;" 2>/dev/null

echo "-- what the stub has seen: the operations and what they were signed with, the reasons of the rejections"
# `HeadObject` and `HeadBucket` depend on the settings: the size of an object is also known from a listing or from a ranged read.
curl -sS "http://127.0.0.1:${PORT}/stats" | grep -v -E '^(HeadObject|HeadBucket) '
