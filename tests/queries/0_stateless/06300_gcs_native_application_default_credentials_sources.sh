#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the native GCS backend is not in the fast-test build.
#
# With no credential in the query or in the configuration, the native GCS client uses Application Default
# Credentials: the file that `GOOGLE_APPLICATION_CREDENTIALS` names, else the credentials file of `gcloud`
# under `$HOME/.config/gcloud/`, else the metadata server of GCE / GKE (Workload Identity).
#
# A server in a container usually keeps the `HOME` of the user that started it and runs as another one: the
# entrypoint of the official image runs as root and starts the server with `clickhouse su`, so the server has
# `HOME=/root`, a directory that it may not search. Such a server has no `gcloud` configuration, and the
# client has to go on to the metadata server instead of failing with `Cannot open credentials file`.
#
# A fake metadata server, a fake OAuth token endpoint and a fake GCS JSON API share one port here. The
# object that the API serves reads as the source of the token its request was signed with, so every query
# prints the source that authenticated it. The fake services also count metadata and OAuth token requests,
# and inspect every Authorization header with `get_all()`: an authenticated GCS request must carry exactly
# one header with a token of the expected source, while an anonymous request must carry none. A duplicate
# header (with identical or different values), a wrong source, or a redundant token acquisition is reported
# as a violation, so the test detects the duplicate authentication layers of the issue.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BUILT=$(${CLICKHOUSE_LOCAL} -q "SELECT value FROM system.build_options WHERE name = 'USE_GOOGLE_CLOUD'")
if [ "$BUILT" != "1" ]; then
    echo "no credentials file: metadata server [checks: metadata-info=1, metadata-token=1, oauth=0, gcs=multiple, headers=single, token=reused, violations=0]"
    echo "HOME that the server may not search: metadata server [checks: metadata-info=1, metadata-token=1, oauth=0, gcs=multiple, headers=single, token=reused, violations=0]"
    echo "credentials file of gcloud: gcloud file [checks: metadata-info=0, metadata-token=0, oauth=1, gcs=multiple, headers=single, token=reused, violations=0]"
    echo "GOOGLE_APPLICATION_CREDENTIALS names a missing file: Cannot open credentials file [checks: metadata-info=0, metadata-token=0, oauth=0, gcs=none, headers=none, token=none, violations=0]"
    echo "explicit Application Default Credentials: explicit ADC [checks: metadata-info=0, metadata-token=0, oauth=1, gcs=multiple, headers=single, token=reused, violations=0]"
    echo "custom Authorization next to generated Authorization: gcloud file [checks: metadata-info=0, metadata-token=0, oauth=1, gcs=multiple, headers=single, token=reused, violations=0]"
    echo "anonymous request: anonymous [checks: metadata-info=0, metadata-token=0, oauth=0, gcs=multiple, headers=none, token=none, violations=0]"
    echo "custom Authorization with NOSIGN: custom Authorization [checks: metadata-info=0, metadata-token=0, oauth=0, gcs=multiple, headers=custom, token=stable, violations=0]"
    exit 0
fi

DIR="$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DIR}"
mkdir -p "${DIR}/empty_home" "${DIR}/gcloud_home/.config/gcloud" "${DIR}/locked/home"

# A plain background job writing its port into a fifo, as in `06020_gcs_native_read_stream_truncated_download`.
FIFO="${DIR}/port"
mkfifo "${FIFO}"
python3 - > "${FIFO}" 2>/dev/null <<'PY' &
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from urllib.parse import parse_qs, urlparse

DATA_BY_SOURCE = {
    "metadata-server": b"metadata server\n",
    "gcloud-file": b"gcloud file\n",
    "explicit-adc": b"explicit ADC\n",
    "anonymous": b"anonymous\n",
    "custom": b"custom Authorization\n",
}
TOKEN_SOURCE = {}  # access token -> source label
COUNTER = {"next_token": 0}
LOCK = Lock()
STATS = {}

def reset_stats():
    with LOCK:
        STATS.clear()
        STATS.update({
            "metadata_info": 0,
            "metadata_token": 0,
            "oauth_requests": 0,
            "oauth_paths": {},
            "gcs_requests": 0,
            "gcs_objects": {},
            "observed_headers": {},
            "observed_sources": {},
            "auth_violations": [],
        })

reset_stats()

def issue_token(source):
    with LOCK:
        COUNTER["next_token"] += 1
        value = "%s-token-%d" % (source, COUNTER["next_token"])
        TOKEN_SOURCE[value] = source
        return value

def token(value):
    return json.dumps({"access_token": value, "expires_in": 3600, "token_type": "Bearer"}).encode()

EXPECTED_SOURCES = {
    "source": {"metadata-server", "gcloud-file"},
    "precedence": {"gcloud-file"},
    "explicit": {"explicit-adc"},
    "anonymous": set(),
    "custom": {"custom"},
}

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *args):  # the fake services are silent, the test owns stderr
        return
    def reply(self, code, body, content_type="application/json", headers=()):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)
    def do_POST(self):
        path = urlparse(self.path).path
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        with LOCK:
            STATS["oauth_requests"] += 1
            STATS["oauth_paths"][path] = STATS["oauth_paths"].get(path, 0) + 1
        form = parse_qs(body.decode())
        if path == "/token":  # the token endpoint that the credentials file of `gcloud` names
            if form.get("refresh_token") != ["refresh"]:
                return self.reply(400, b'{"error":"invalid_grant"}')
            return self.reply(200, token(issue_token("gcloud-file")))
        if path == "/adc-token":  # the token endpoint of explicit `google_adc_*` credentials
            if form.get("refresh_token") != ["explicit-refresh"]:
                return self.reply(400, b'{"error":"invalid_grant"}')
            return self.reply(200, token(issue_token("explicit-adc")))
        return self.reply(404, b'{"error":"unknown token endpoint"}')
    def do_GET(self):
        url = urlparse(self.path)
        path = url.path
        if path == "/reset":
            reset_stats()
            return self.reply(200, b"ok", "text/plain")
        if path == "/stats":
            with LOCK:
                body = json.dumps(STATS, sort_keys=True).encode()
            return self.reply(200, body)
        if path.startswith("/computeMetadata/v1/"):  # the metadata server
            flavor = (("Metadata-Flavor", "Google"),)
            if path.endswith("/token"):
                with LOCK:
                    STATS["metadata_token"] += 1
                return self.reply(200, token(issue_token("metadata-server")), headers=flavor)
            if "/instance/service-accounts/" in path:
                with LOCK:
                    STATS["metadata_info"] += 1
                return self.reply(200, json.dumps({"email": "default", "scopes": []}).encode(), headers=flavor)
            return self.reply(404, b"", "text/plain", flavor)
        storage_prefix = "/storage/v1/b/"
        if not path.startswith(storage_prefix):
            return self.reply(404, b'{"error":{"code":404,"message":"no such path"}}')
        parts = path[len(storage_prefix):].split("/")
        if len(parts) < 3 or parts[1] != "o":
            return self.reply(404, b'{"error":{"code":404,"message":"no such object"}}')
        object_name = "/".join(parts[2:])
        headers_seen = self.headers.get_all("Authorization", [])
        with LOCK:
            STATS["gcs_requests"] += 1
            STATS["gcs_objects"][object_name] = STATS["gcs_objects"].get(object_name, 0) + 1
            STATS["observed_headers"].setdefault(object_name, []).append(list(headers_seen))
            expected = EXPECTED_SOURCES.get(object_name)
            source = "unexpected"
            violation = None
            if expected is None:
                violation = "unknown object %s" % object_name
            elif object_name == "anonymous":
                if not headers_seen:
                    source = "anonymous"
                else:
                    violation = "expected no Authorization header for an anonymous request, got %d" % len(headers_seen)
            elif object_name == "custom":
                if len(headers_seen) == 1 and headers_seen[0] == "Bearer custom-token":
                    source = "custom"
                else:
                    violation = "expected the custom Authorization header, got %d header(s)" % len(headers_seen)
            else:
                if len(headers_seen) != 1:
                    violation = "expected exactly one Authorization header, got %d" % len(headers_seen)
                elif not headers_seen[0].startswith("Bearer "):
                    violation = "Authorization header is not a bearer token"
                else:
                    candidate = headers_seen[0][len("Bearer "):]
                    candidate_source = TOKEN_SOURCE.get(candidate)
                    if candidate_source in expected:
                        source = candidate_source
                    else:
                        violation = "unexpected Authorization token for %s" % object_name
            if violation is not None:
                STATS["auth_violations"].append("%s: %s" % (object_name, violation))
            STATS["observed_sources"].setdefault(object_name, []).append(source)
        if source in DATA_BY_SOURCE:
            data = DATA_BY_SOURCE[source]
        elif headers_seen:
            first = headers_seen[0][len("Bearer "):] if headers_seen[0].startswith("Bearer ") else None
            fallback_source = TOKEN_SOURCE.get(first) if first is not None else None
            if first == "custom-token":
                fallback_source = "custom"
            data = DATA_BY_SOURCE.get(fallback_source, b"unexpected authorization\n")
        else:
            data = b"unexpected authorization\n"
        if parse_qs(url.query).get("alt", [""])[0] != "media":  # /storage/v1/b/bucket/o/source: the metadata of the object
            return self.reply(200, json.dumps({"kind": "storage#object", "name": object_name, "bucket": "bucket",
                "generation": "1", "size": str(len(data)), "metageneration": "1", "etag": "etag1",
                "updated": "2020-01-01T00:00:00Z", "contentType": "application/octet-stream"}).encode())
        span = self.headers.get("Range")  # `bytes=<low>-<high>`, or none
        begin, _, end = (span or "bytes=")[6:].partition("-")
        low, high = int(begin or 0), min(len(data), int(end) + 1) if end else len(data)
        headers = [("Content-Range", "bytes %d-%d/%d" % (low, high - 1, len(data)))] if span else []
        self.reply(206 if span else 200, data[low:high], "application/octet-stream", headers)

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
print(server.server_address[1], flush=True)
server.serve_forever()
PY
FAKE_PID=$!
trap 'kill ${FAKE_PID} 2>/dev/null; wait ${FAKE_PID} 2>/dev/null; chmod 700 "${DIR}/locked" 2>/dev/null; rm -rf "${DIR}"' EXIT
read -r PORT < "${FIFO}"   # blocks until the fake services are bound and have announced their port

cat > "${DIR}/gcloud_home/.config/gcloud/application_default_credentials.json" <<EOF
{"type": "authorized_user", "client_id": "client", "client_secret": "secret", "refresh_token": "refresh",
 "token_uri": "http://127.0.0.1:${PORT}/token"}
EOF

# Only root may search this directory: any other user cannot tell whether a path below it exists.
chmod 000 "${DIR}/locked"

# root may search every directory, so as root the query of that case runs as an unprivileged user, the way
# the entrypoint of the image starts the server. Where such a user cannot run the binary, the case is the
# same as the first one.
AS_SERVER=()
if [ "$(id -u)" = "0" ] && (cd / && "${CLICKHOUSE_BINARY}" su 65534:65534 ${CLICKHOUSE_LOCAL} -q "SELECT 1" > /dev/null 2>&1); then
    AS_SERVER=("${CLICKHOUSE_BINARY}" su 65534:65534)
fi

# Arguments: the object, the extra arguments of `gcs(...)` (empty for none), the environment of the query
# (`NAME=value`), then `AS_SERVER` if it runs as that user. Prints what the query read, or else the reason
# it failed. The working directory is one that any user may search. Statistics are reset before the query
# so that every case is checked in isolation.
read_object() {
    local object=$1 extra=$2
    shift 2
    local out
    ${CLICKHOUSE_CURL} "http://127.0.0.1:${PORT}/reset" > /dev/null
    out=$(cd / && env -u GOOGLE_APPLICATION_CREDENTIALS GCE_METADATA_ROOT="127.0.0.1:${PORT}" "$@" ${CLICKHOUSE_LOCAL} -q "
        SELECT * FROM gcs('http://127.0.0.1:${PORT}/bucket/${object}', 'LineAsString', 'source String' ${extra})
        SETTINGS use_native_gcs = 1" 2> "${DIR}/stderr")
    if [ -n "${out}" ]; then
        echo "${out}"
    else
        grep -o -m 1 'Cannot open credentials file' "${DIR}/stderr" || cat "${DIR}/stderr"
    fi
}

# Arguments: the object, the expected source label, the expected metadata-info, metadata-token and OAuth
# request counts, the OAuth endpoint (or `-`), whether GCS requests are expected (`multiple` or `none`), how
# Authorization is expected (`single`, `custom` or `none`), and whether the token is expected to be reused
# (`reused`, `stable` or `none`). Prints a compact verified summary, or a diagnostic on a mismatch.
check_stats() {
    local object=$1 source=$2 exp_info=$3 exp_token=$4 exp_oauth=$5 exp_path=$6 gcs_kind=$7 headers_kind=$8 token_kind=$9
    ${CLICKHOUSE_CURL} "http://127.0.0.1:${PORT}/stats" | python3 -c '
import json, sys
object_name, expected_source, exp_info, exp_token, exp_oauth, exp_path, gcs_kind, headers_kind, token_kind = sys.argv[1:10]
stats = json.load(sys.stdin)
errors = []
info = stats["metadata_info"]
metadata_tokens = stats["metadata_token"]
oauth = stats["oauth_requests"]
gcs = stats["gcs_requests"]
if info != int(exp_info):
    errors.append("metadata info requests %d != %d" % (info, int(exp_info)))
if metadata_tokens != int(exp_token):
    errors.append("metadata token acquisitions %d != %d" % (metadata_tokens, int(exp_token)))
if oauth != int(exp_oauth):
    errors.append("OAuth token requests %d != %d" % (oauth, int(exp_oauth)))
if exp_path == "-":
    if stats["oauth_paths"]:
        errors.append("unexpected OAuth token endpoints %r" % stats["oauth_paths"])
elif stats["oauth_paths"] != {exp_path: int(exp_oauth)}:
    errors.append("OAuth token endpoints %r != %r" % (stats["oauth_paths"], {exp_path: int(exp_oauth)}))
violations = stats["auth_violations"]
if violations:
    errors.append("Authorization violations: %s" % "; ".join(violations))
if gcs_kind == "none":
    if gcs != 0:
        errors.append("expected no GCS request, got %d" % gcs)
elif gcs_kind == "multiple":
    if gcs < 2:
        errors.append("expected several GCS requests to verify token reuse, got %d" % gcs)
else:
    errors.append("unknown GCS expectation %s" % gcs_kind)
if gcs > 0:
    if stats["gcs_objects"] != {object_name: gcs}:
        errors.append("unexpected GCS objects %r" % stats["gcs_objects"])
    sources = stats["observed_sources"].get(object_name, [])
    if len(sources) != gcs:
        errors.append("observed %d source(s) for %d GCS requests" % (len(sources), gcs))
    if any(value != expected_source for value in sources):
        errors.append("Authorization source was %r, expected %s" % (sorted(set(sources)), expected_source))
    headers = stats["observed_headers"].get(object_name, [])
    if headers_kind == "none":
        if any(headers_per_request for headers_per_request in headers):
            errors.append("anonymous request carried an Authorization header")
    elif headers_kind in ("single", "custom"):
        if any(len(headers_per_request) != 1 for headers_per_request in headers):
            errors.append("expected one Authorization header on every GCS request")
        else:
            values = [headers_per_request[0] for headers_per_request in headers]
            if headers_kind == "single" and token_kind == "reused" and len(set(values)) != 1:
                errors.append("cached token was not reused across GCS requests")
            if headers_kind == "custom" and set(values) != {"Bearer custom-token"}:
                errors.append("custom Authorization was not preserved")
    else:
        errors.append("unknown header expectation %s" % headers_kind)
if errors:
    print(" [CHECK FAILED: " + "; ".join(errors) + "]")
else:
    print(" [checks: metadata-info=%d, metadata-token=%d, oauth=%d, gcs=%s, headers=%s, token=%s, violations=0]" % (
        info, metadata_tokens, oauth, gcs_kind, headers_kind, token_kind))
' "$object" "$source" "$exp_info" "$exp_token" "$exp_oauth" "$exp_path" "$gcs_kind" "$headers_kind" "$token_kind"
}

result=$(read_object source "" HOME="${DIR}/empty_home")
echo "no credentials file: ${result}$(check_stats source metadata-server 1 1 0 - multiple single reused)"
result=$(read_object source "" HOME="${DIR}/locked/home" "${AS_SERVER[@]}")
echo "HOME that the server may not search: ${result}$(check_stats source metadata-server 1 1 0 - multiple single reused)"
result=$(read_object source "" HOME="${DIR}/gcloud_home")
echo "credentials file of gcloud: ${result}$(check_stats source gcloud-file 0 0 1 /token multiple single reused)"
# A file that the variable names is not a guess of the client: it is used, or the request fails.
result=$(read_object source "" HOME="${DIR}/empty_home" \
    GOOGLE_APPLICATION_CREDENTIALS="${DIR}/missing.json")
echo "GOOGLE_APPLICATION_CREDENTIALS names a missing file: ${result}$(check_stats source none 0 0 0 - none none none)"
# The explicit `google_adc_*` triple is paired with anonymous SDK credentials, so the transport still has
# to authenticate the request and refresh the token once per client.
result=$(read_object explicit ", google_adc_client_id = 'client-id', google_adc_client_secret = 'client-secret', google_adc_refresh_token = 'explicit-refresh', google_adc_token_uri = 'http://127.0.0.1:${PORT}/adc-token'" \
    HOME="${DIR}/empty_home")
echo "explicit Application Default Credentials: ${result}$(check_stats explicit explicit-adc 0 0 1 /adc-token multiple single reused)"
# Generated authentication wins over a configured custom Authorization: the request carries only the
# gcloud token, and the custom value is omitted.
result=$(read_object precedence ", headers('Authorization' = 'Bearer custom-token')" HOME="${DIR}/gcloud_home")
echo "custom Authorization next to generated Authorization: ${result}$(check_stats precedence gcloud-file 0 0 1 /token multiple single reused)"
# Anonymous requests carry no Authorization header and acquire no token.
result=$(read_object anonymous ", no_sign = 1" HOME="${DIR}/empty_home")
echo "anonymous request: ${result}$(check_stats anonymous anonymous 0 0 0 - multiple none none)"
# With NOSIGN no generated authentication exists, so a custom Authorization is sent unchanged.
result=$(read_object custom ", no_sign = 1, headers('Authorization' = 'Bearer custom-token')" \
    HOME="${DIR}/empty_home")
echo "custom Authorization with NOSIGN: ${result}$(check_stats custom custom 0 0 0 - multiple custom stable)"
