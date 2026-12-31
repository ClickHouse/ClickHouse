#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds; the test also needs a local HTTP server

# With `enable_url_encoding = 1` the listed path `d/a%2Fb.vortex` names `/d/a/b.vortex`, without it `/d/a%2Fb.vortex`.
# These are different files with the same strong `ETag`, so each read must get its own footer from the metadata cache,
# in both orders of the queries. The page cache pins the reads of `Web` to the `ETag`, which the CI server does not
# configure, so everything runs in a private clickhouse-local that has one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_vortex"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"

echo "<clickhouse><page_cache_max_size>134217728</page_cache_max_size></clickhouse>" > "${work_dir}/config.xml"

# The hashes do not compress, so the files are over the 64 KiB that Vortex reads to find its footer.
for rows in 20000 30000; do
    ${CLICKHOUSE_LOCAL} --query "SELECT number AS x, cityHash64(number) AS h FROM numbers(${rows}) FORMAT Vortex" > "${work_dir}/${rows}.vortex"
done

# The server binds an ephemeral port itself and reports it in a file: picking a free port first and binding it later
# races with other tests that take the same port in between.
port_file="${work_dir}/port"

python3 -c "
import os
import sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

files = {'/d/a%2Fb.vortex': open(sys.argv[2], 'rb').read(), '/d/a/b.vortex': open(sys.argv[3], 'rb').read()}

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def respond(self, with_body):
        path = self.path.split('?')[0]
        etag = None
        if path == '/d/':
            data = ('<a href=\"http://127.0.0.1:%d/d/a%%2Fb.vortex\">a%%2Fb.vortex</a>\n' % port).encode()
        elif path in files:
            data, etag = files[path], '\"v1\"'
        else:
            self.send_response(404)
            self.end_headers()
            return
        rng = self.headers.get('Range')
        status = 200
        if rng and etag is not None:
            begin, end = rng.split('=')[1].split('-')
            begin = int(begin)
            end = min(int(end), len(data) - 1) if end else len(data) - 1
            content_range = 'bytes %d-%d/%d' % (begin, end, len(data))
            data = data[begin:end + 1]
            status = 206
        self.send_response(status)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Accept-Ranges', 'bytes')
        if status == 206:
            self.send_header('Content-Range', content_range)
        if etag is not None:
            self.send_header('ETag', etag)
        self.end_headers()
        if with_body:
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def do_HEAD(self):
        self.respond(False)

    def do_GET(self):
        self.respond(True)

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
port = server.server_address[1]
with open(sys.argv[1] + '.tmp', 'w') as f:
    f.write(str(port))
os.rename(sys.argv[1] + '.tmp', sys.argv[1])
server.serve_forever()
" "${port_file}" "${work_dir}/20000.vortex" "${work_dir}/30000.vortex" &
HTTP_PID=$!
trap "kill $HTTP_PID 2>/dev/null; wait $HTTP_PID 2>/dev/null" EXIT

for _ in $(seq 1 100); do
    [ -s "${port_file}" ] && break
    sleep 0.1
done
HTTP_PORT=$(cat "${port_file}")

for _ in $(seq 1 50); do
    curl -s "http://127.0.0.1:$HTTP_PORT/d/" -o /dev/null 2>/dev/null && break
    sleep 0.1
done

settings="use_vortex_metadata_cache = 1, use_page_cache_for_object_storage = 1, use_cache_for_count_from_files = 0, http_max_tries = 1"

for order in "0 1" "1 0"; do
    rm -rf "${work_dir}/db"
    query=""
    # The second read of each file is a hit.
    for encoding in $order $order; do
        query+="SELECT 'enable_url_encoding = ${encoding}', count() FROM url('http://127.0.0.1:${HTTP_PORT}/d/*.vortex', 'Vortex', 'x UInt64, h UInt64') SETTINGS ${settings}, enable_url_encoding = ${encoding};"
    done
    query+="SELECT event, value FROM system.events WHERE event IN ('VortexMetadataCacheHits', 'VortexMetadataCacheMisses') ORDER BY event;"
    ${CLICKHOUSE_LOCAL} --path "${work_dir}/db" --config-file "${work_dir}/config.xml" --max_threads 2 --query "${query}"
done

rm -rf "${work_dir}"
