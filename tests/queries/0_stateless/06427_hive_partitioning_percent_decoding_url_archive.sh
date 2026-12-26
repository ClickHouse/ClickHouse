#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: archives need libarchive, disabled in the fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Hive partition value read through `url` from a file in an archive (`<archive>::<path in archive>`) is decoded once from
# the URI escaping of the archive's URL path, and the literal path in the archive only once from the Hive escaping: the
# member `inner/p=a%2Fb/data.jsonl` reads as `a/b`, `?` and `#` in a member are not a query or fragment, and the archive
# under the directory `q=a%20b`, requested as `q=a%2520b`, reads `q` as `a b`. A `%` in a member that is not an escape is read as it
# is, and does not break schema inference, with or without Hive partitioning.

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
PORT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_port"
rm -rf "$DATA_DIR" "$PORT_FILE"
python3 -u - "$PORT_FILE" "$DATA_DIR" <<'PYEOF' &
import io
import os
import sys
import tarfile
import urllib.parse
from functools import partial
from http.server import SimpleHTTPRequestHandler
from socketserver import ThreadingTCPServer

def make_tar(path, members):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with tarfile.open(path, "w") as archive:
        for name in members:
            data = b'{"rid":1}\n'
            info = tarfile.TarInfo(name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))

make_tar(os.path.join(sys.argv[2], "data.tar"), ["inner/p=a%2Fb/data.jsonl", "inner/p=c d/data.jsonl"])
make_tar(os.path.join(sys.argv[2], "odd", "data.tar"), ["inner/p=x?y#z/data.jsonl"])
make_tar(os.path.join(sys.argv[2], "q=a%20b", "data.tar"), ["inner/p=a%2Fb/data.jsonl"])
make_tar(os.path.join(sys.argv[2], "pct", "data.tar"), ["inner/p=100%/data.jsonl"])

class Handler(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass

    # The default index page escapes `=` in its links, which the wildcard expansion does not match, and its links are
    # relative, which resolve without one escaping layer under a directory with `%` in its name: absolute links instead.
    def list_directory(self, path):
        base = f"http://{self.headers['Host']}{self.path}"
        links = "".join(
            f'<a href="{base}{urllib.parse.quote(name, safe="=")}{"/" if os.path.isdir(os.path.join(path, name)) else ""}">{name}</a>\n'
            for name in sorted(os.listdir(path)))
        body = links.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        return io.BytesIO(body)

# Not `ThreadingHTTPServer`: it looks up the host name of its address, which can take long.
server = ThreadingTCPServer(("127.0.0.1", 0), partial(Handler, directory=sys.argv[2]))
with open(sys.argv[1], "w") as f:
    print(server.server_address[1], file=f)
server.serve_forever()
PYEOF
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null; rm -rf "$DATA_DIR"' EXIT

for _ in {1..300}; do [ -s "$PORT_FILE" ] && break; sleep 0.1; done
BASE="http://127.0.0.1:$(cat "$PORT_FILE")"
rm -f "$PORT_FILE"

for enable_url_encoding in 0 1; do
    echo "--- enable_url_encoding = ${enable_url_encoding}"
    # The reads ask for a range, which the server ignores, and warn about it.
    $CLICKHOUSE_CLIENT --send_logs_level=error --query "
        SET use_hive_partitioning = 1, enable_url_encoding = ${enable_url_encoding}, schema_inference_use_cache_for_url = 0,
            allow_url_wildcard_from_index_pages = 1, allow_archive_path_syntax = 1;
        SELECT 'schema', p FROM url('${BASE}/data*.tar::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String') ORDER BY p;
        SELECT 'virtual', p FROM url('${BASE}/data*.tar::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64') ORDER BY p;
        SELECT 'filter', count() FROM url('${BASE}/data*.tar::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String') WHERE p = 'a/b';
        SELECT 'virtual filter', count() FROM url('${BASE}/data*.tar::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64') WHERE p = 'a/b';
        SELECT 'inferred', toTypeName(p), p FROM url('${BASE}/data*.tar::inner/p=*/data.jsonl', JSONEachRow) ORDER BY p;
        SELECT 'default', d FROM url('${BASE}/data*.tar::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String, d String DEFAULT concat(p, \'!\')') ORDER BY d;
        SELECT 'query and fragment characters', p FROM url('${BASE}/odd/data*.tar::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String');
        SELECT 'archive in partition', q, p FROM url('${BASE}/q=a%2520b/data*.tar::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64, q String, p String');
        SELECT 'archive in partition filter', count() FROM url('${BASE}/q=a%2520b/data*.tar::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64, q String, p String') WHERE q = 'a b' AND p = 'a/b';
        SELECT 'literal percent in member';
        DESCRIBE TABLE url('${BASE}/pct/data*.tar::inner/p=100%/data.jsonl', JSONEachRow);
        SELECT 'literal percent in member', p FROM url('${BASE}/pct/data*.tar::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String');
        SET use_hive_partitioning = 0;
        SELECT 'literal percent in member without Hive partitioning';
        DESCRIBE TABLE url('${BASE}/pct/data*.tar::inner/p=100%/data.jsonl', JSONEachRow);
    "
done
