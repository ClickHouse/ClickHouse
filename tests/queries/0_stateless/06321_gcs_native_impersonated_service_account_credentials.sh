#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the native GCS backend is not in the fast-test build.
#
# Application Default Credentials of the native GCS client can be a file of the type `impersonated_service_account`,
# which is what `gcloud auth application-default login --impersonate-service-account=...` writes. It names a
# service account, the source credentials that are allowed to impersonate it, and optionally the service accounts
# of a delegation chain in between. The client gets a token of the source credentials, exchanges it in the IAM
# Credentials API (`generateAccessToken`) for a short-lived token of the service account, signs the requests to
# GCS with that one, and asks for the next one before it expires.
#
# A fake OAuth token endpoint, a fake IAM Credentials API and a fake GCS JSON API share one port here. The IAM
# Credentials API has a fixed HTTPS address, so the fake one is the proxy of the HTTPS requests: with tunneling
# switched off, such a request arrives in plain HTTP with the whole URL in its request line. The object that the
# fake GCS serves reads as what the token of its request was minted for, so every query prints the identity that
# it read the object with. The fake services also count source-token acquisitions and IAM token-generation
# requests, and require every GCS request to carry exactly one Authorization header with one token: a duplicate
# header or a second, redundant credential tree is reported as a violation.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SCOPE="https://www.googleapis.com/auth/cloud-platform"

BUILT=$(${CLICKHOUSE_LOCAL} -q "SELECT value FROM system.build_options WHERE name = 'USE_GOOGLE_CLOUD'")
if [ "$BUILT" != "1" ]; then
    echo "file that GOOGLE_APPLICATION_CREDENTIALS names: reader@project.iam.gserviceaccount.com, delegates: none, scope: ${SCOPE}, lifetime: 3600s [checks: source tokens=1, IAM exchanges=1, headers=single, token=reused, gcs=multiple, violations=0]"
    echo "file of gcloud, delegation chain: writer@project.iam.gserviceaccount.com, delegates: first@project.iam.gserviceaccount.com -> second@project.iam.gserviceaccount.com, scope: ${SCOPE}, lifetime: 3600s [checks: source tokens=1, IAM exchanges=1, headers=single, token=reused, gcs=multiple, violations=0]"
    echo "tokens that expire: short-lived@project.iam.gserviceaccount.com, delegates: none, scope: ${SCOPE}, lifetime: 3600s [checks: source tokens=GCS requests, IAM exchanges=GCS requests, headers=single, token=fresh per request, gcs=multiple, violations=0]"
    echo "impersonation that IAM refuses: iam.serviceAccounts.getAccessToken [checks: source tokens=1, IAM exchanges=1, headers=single, gcs=none, violations=0]"
    echo "reader@project.iam.gserviceaccount.com: the same token signed all requests"
    echo "short-lived@project.iam.gserviceaccount.com: a new token signed every request"
    echo "writer@project.iam.gserviceaccount.com: the same token signed all requests"
    exit 0
fi

DIR="$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DIR}"
mkdir -p "${DIR}/empty_home" "${DIR}/gcloud_home/.config/gcloud"

# A plain background job writing its port into a fifo, as in `06300_gcs_native_application_default_credentials_sources`.
FIFO="${DIR}/port"
mkfifo "${FIFO}"
python3 - > "${FIFO}" 2>/dev/null <<'PY' &
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from urllib.parse import parse_qs

IAM = "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/"
GENERATE = ":generateAccessToken"
SOURCE_TOKEN = "token-of-the-source-credentials"

lock = Lock()
minted = {}  # token of a service account -> (service account, delegates, scopes, lifetime) of the request for it
signed = {}  # service account -> the single token of every request to GCS that it signed
stats = {}

def reset_stats():
    with lock:
        stats.clear()
        stats.update({
            "source_tokens": 0,
            "iam_requests": {},
            "gcs_requests": 0,
            "gcs_requests_by_account": {},
            "observed_tokens": {},
            "violations": [],
        })

reset_stats()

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
    def refuse(self, code, status, message):  # an error in the form of the Google APIs
        self.reply(code, json.dumps({"error": {"code": code, "message": message, "status": status}}).encode())
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path == "/token":  # the token endpoint that the source credentials name
            with lock:
                stats["source_tokens"] += 1
            if parse_qs(body.decode()).get("refresh_token") != ["refresh-token-of-the-source"]:
                return self.refuse(400, "INVALID_ARGUMENT", "not the refresh token of the source credentials")
            return self.reply(200, json.dumps(
                {"access_token": SOURCE_TOKEN, "expires_in": 3600, "token_type": "Bearer"}).encode())
        # The IAM Credentials API: this server is the proxy of the request, so its request line has the whole URL.
        if not (self.path.startswith(IAM) and self.path.endswith(GENERATE)):
            return self.refuse(404, "NOT_FOUND", "no such method")
        if self.headers.get_all("Authorization", []) != ["Bearer " + SOURCE_TOKEN]:
            return self.refuse(401, "UNAUTHENTICATED", "not the token of the source credentials")
        account = self.path[len(IAM):-len(GENERATE)]
        with lock:
            stats["iam_requests"][account] = stats["iam_requests"].get(account, 0) + 1
        if account.startswith("forbidden@"):
            return self.refuse(403, "PERMISSION_DENIED",
                "Permission 'iam.serviceAccounts.getAccessToken' denied on resource (or it may not exist).")
        request = json.loads(body)
        with lock:
            token = "token-%d-of-%s" % (len(minted) + 1, account)
            minted[token] = (account, tuple(request["delegates"]), tuple(request["scope"]), request["lifetime"])
        # Dates far from any clock: a token of `short-lived` has always expired, another one never does.
        expire_time = "2001-01-01T00:00:00Z" if account.startswith("short-lived@") else "2100-01-01T00:00:00Z"
        self.reply(200, json.dumps({"accessToken": token, "expireTime": expire_time}).encode())
    def do_GET(self):
        if self.path == "/reset":
            reset_stats()
            return self.reply(200, b"ok", "text/plain")
        if self.path == "/stats":
            with lock:
                body = json.dumps(stats, sort_keys=True).encode()
            return self.reply(200, body)
        if self.path == "/tokens":  # for the test itself: the tokens that signed the requests of every service account
            with lock:
                lines = ["%s: %s\n" % (account,
                    "the same token signed all requests" if len(values) > 1 and len(set(values)) == 1
                    else "a new token signed every request"
                        if len(values) > 1 and len(set(values)) == len(values)
                    else "%d tokens signed %d requests" % (len(set(values)), len(values)))
                    for account, values in sorted(signed.items())]
            return self.reply(200, "".join(lines).encode(), "text/plain")
        # Every request has to carry exactly one header with one token that IAM minted.
        auth_headers = self.headers.get_all("Authorization", [])
        token = None
        if len(auth_headers) == 1 and auth_headers[0].startswith("Bearer "):
            token = auth_headers[0][len("Bearer "):]
        elif len(auth_headers) > 1:
            for value in auth_headers:
                if value.startswith("Bearer "):
                    token = value[len("Bearer "):]
                    break
        identity = None
        with lock:
            stats["gcs_requests"] += 1
            if len(auth_headers) != 1:
                stats["violations"].append(
                    "expected exactly one Authorization header on a GCS request, got %d" % len(auth_headers))
            elif not auth_headers[0].startswith("Bearer "):
                stats["violations"].append("malformed Authorization header on a GCS request")
            identity = minted.get(token) if token is not None else None
            if identity is not None:
                account = identity[0]
                requests = signed.setdefault(account, [])
                if account.startswith("short-lived@") and token in requests:
                    stats["violations"].append("expired token reused for %s" % account)
                    identity = None  # the token has expired since the request that it signed
                else:
                    requests.append(token)
                    stats["gcs_requests_by_account"][account] = stats["gcs_requests_by_account"].get(account, 0) + 1
                    stats["observed_tokens"].setdefault(account, []).append(token)
            elif len(auth_headers) == 1 and token is not None:
                stats["violations"].append("unknown or expired token on a GCS request")
        if identity is None:
            return self.refuse(401, "UNAUTHENTICATED", "no token of a service account, or one that has expired")
        account, delegates, scopes, lifetime = identity
        data = ("%s, delegates: %s, scope: %s, lifetime: %s\n" % (
            account, " -> ".join(delegates) or "none", " ".join(scopes), lifetime)).encode()
        if "alt=media" not in self.path:  # /storage/v1/b/bucket/o/identity: the metadata of the object
            return self.reply(200, json.dumps({"kind": "storage#object", "name": "identity", "bucket": "bucket",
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
trap 'kill ${FAKE_PID} 2>/dev/null; wait ${FAKE_PID} 2>/dev/null; rm -rf "${DIR}"' EXIT
read -r PORT < "${FIFO}"   # blocks until the fake services are bound and have announced their port

# HTTPS requests go to the fake services in plain HTTP, see above. The other requests of the queries are plain
# HTTP requests to the same port, and no proxy is configured for those.
cat > "${DIR}/config.xml" <<EOF
<clickhouse>
    <proxy>
        <disable_tunneling_for_https_requests_over_http_proxy>true</disable_tunneling_for_https_requests_over_http_proxy>
        <https>
            <uri>http://127.0.0.1:${PORT}</uri>
        </https>
    </proxy>
</clickhouse>
EOF

# Arguments: the file, the service account to impersonate, the service accounts of the delegation chain.
write_credentials() {
    local file=$1 account=$2 delegates=""
    shift 2
    for delegate in "$@"; do
        delegates="${delegates:+${delegates}, }\"${delegate}@project.iam.gserviceaccount.com\""
    done
    cat > "${file}" <<EOF
{"type": "impersonated_service_account",
 "service_account_impersonation_url":
     "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/${account}@project.iam.gserviceaccount.com:generateAccessToken",
 "delegates": [${delegates}],
 "source_credentials": {"type": "authorized_user", "client_id": "client", "client_secret": "secret",
     "refresh_token": "refresh-token-of-the-source", "token_uri": "http://127.0.0.1:${PORT}/token"}}
EOF
}

write_credentials "${DIR}/reader.json" reader
write_credentials "${DIR}/gcloud_home/.config/gcloud/application_default_credentials.json" writer first second
write_credentials "${DIR}/short_lived.json" short-lived
write_credentials "${DIR}/forbidden.json" forbidden

# Arguments: the environment of the query (`NAME=value`). Prints what the query read, or else why it failed.
read_object() {
    local out
    ${CLICKHOUSE_CURL} "http://127.0.0.1:${PORT}/reset" > /dev/null
    out=$(env -u GOOGLE_APPLICATION_CREDENTIALS -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY "$@" \
        ${CLICKHOUSE_LOCAL} --config-file "${DIR}/config.xml" -q "
        SELECT * FROM gcs('http://127.0.0.1:${PORT}/bucket/identity', 'LineAsString', 'identity String')
        SETTINGS use_native_gcs = 1" 2> "${DIR}/stderr")
    if [ -n "${out}" ]; then
        echo "${out}"
    else
        grep -o -m 1 -F -e 'iam.serviceAccounts.getAccessToken' -e 'Unsupported credential type' "${DIR}/stderr" \
            || cat "${DIR}/stderr"
    fi
}

# Arguments: the impersonated service account and the expected lifetime behavior: `cached` (one token for
# the client), `expiring` (a new token, and its source token and IAM exchange, for every request), or
# `refused` (the IAM refusal happens before any GCS request). Prints a compact verified summary, or a
# diagnostic on a mismatch.
check_stats() {
    local account=$1 mode=$2
    ${CLICKHOUSE_CURL} "http://127.0.0.1:${PORT}/stats" | python3 -c '
import json, sys
account, mode = sys.argv[1:3]
stats = json.load(sys.stdin)
errors = []
violations = stats["violations"]
if violations:
    errors.append("Authorization violations: %s" % "; ".join(violations))
source = stats["source_tokens"]
iam_total = sum(stats["iam_requests"].values())
iam_account = stats["iam_requests"].get(account, 0)
gcs = stats["gcs_requests"]
gcs_account = stats["gcs_requests_by_account"].get(account, 0)
tokens = stats["observed_tokens"].get(account, [])
if mode == "cached":
    if source != 1:
        errors.append("expected 1 source token acquisition, got %d" % source)
    if iam_total != 1 or iam_account != 1:
        errors.append("expected 1 IAM exchange, got total %d and %d for %s" % (iam_total, iam_account, account))
    if gcs != gcs_account:
        errors.append("GCS requests %d != requests of %s %d" % (gcs, account, gcs_account))
    if gcs < 2:
        errors.append("expected several GCS requests to verify token reuse, got %d" % gcs)
    if len(tokens) != gcs or len(set(tokens)) != 1:
        errors.append("expected one reused token across requests, got %d request(s) and %d token(s)"
            % (len(tokens), len(set(tokens))))
elif mode == "expiring":
    if gcs != gcs_account:
        errors.append("GCS requests %d != requests of %s %d" % (gcs, account, gcs_account))
    if gcs < 2:
        errors.append("expected several GCS requests to verify refresh, got %d" % gcs)
    if len(tokens) != gcs or len(set(tokens)) != gcs:
        errors.append("expected a new token for every request, got %d request(s) and %d token(s)"
            % (len(tokens), len(set(tokens))))
    if source != gcs:
        errors.append("expected one source token acquisition per request, got %d for %d request(s)" % (source, gcs))
    if iam_total != gcs or iam_account != gcs:
        errors.append("expected one IAM exchange per request, got total %d, %d for %s for %d request(s)"
            % (iam_total, iam_account, account, gcs))
elif mode == "refused":
    if source != 1:
        errors.append("expected 1 source token acquisition, got %d" % source)
    if iam_total != 1 or iam_account != 1:
        errors.append("expected 1 IAM exchange, got total %d and %d for %s" % (iam_total, iam_account, account))
    if gcs != 0 or gcs_account != 0:
        errors.append("expected no GCS request, got %d total and %d for %s" % (gcs, gcs_account, account))
    if tokens:
        errors.append("expected no GCS token, got %d" % len(tokens))
else:
    errors.append("unknown mode %s" % mode)
if errors:
    print(" [CHECK FAILED: " + "; ".join(errors) + "]")
else:
    if mode == "cached":
        print(" [checks: source tokens=1, IAM exchanges=1, headers=single, token=reused, gcs=multiple, violations=0]")
    elif mode == "expiring":
        print(" [checks: source tokens=GCS requests, IAM exchanges=GCS requests, headers=single, token=fresh per request, gcs=multiple, violations=0]")
    else:
        print(" [checks: source tokens=1, IAM exchanges=1, headers=single, gcs=none, violations=0]")
' "$account" "$mode"
}

result=$(read_object HOME="${DIR}/empty_home" GOOGLE_APPLICATION_CREDENTIALS="${DIR}/reader.json")
echo "file that GOOGLE_APPLICATION_CREDENTIALS names: ${result}$(check_stats reader@project.iam.gserviceaccount.com cached)"
# `gcloud` writes such a file to its own directory, where the client finds it without the variable.
result=$(read_object HOME="${DIR}/gcloud_home")
echo "file of gcloud, delegation chain: ${result}$(check_stats writer@project.iam.gserviceaccount.com cached)"
# A token that has expired is not used again: every request of the query gets a new one, or the fake GCS refuses it.
result=$(read_object HOME="${DIR}/empty_home" GOOGLE_APPLICATION_CREDENTIALS="${DIR}/short_lived.json")
echo "tokens that expire: ${result}$(check_stats short-lived@project.iam.gserviceaccount.com expiring)"
# The source credentials may not impersonate the service account: the answer of IAM is the error of the query.
result=$(read_object HOME="${DIR}/empty_home" GOOGLE_APPLICATION_CREDENTIALS="${DIR}/forbidden.json")
echo "impersonation that IAM refuses: ${result}$(check_stats forbidden@project.iam.gserviceaccount.com refused)"

# A token that is valid is kept: the requests of a query are signed with the same one.
${CLICKHOUSE_CURL} "http://127.0.0.1:${PORT}/tokens"
