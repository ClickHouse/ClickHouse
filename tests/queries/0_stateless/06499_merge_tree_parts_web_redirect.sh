#!/usr/bin/env bash
# Tags: no-fasttest, no-object-storage, no-replicated-database, no-shared-merge-tree
# no-fasttest: the test starts an HTTP server, and on macOS it then takes longer than a new test may in the fast test
# no-shared-merge-tree: custom disk

# A filtered `READ ON URL` grant is matched against the `endpoint` of a `web` disk, and the disk reads below it.
# A server can redirect a request to a URL outside of the endpoint, so the `web` disk of `mergeTreeParts` does not
# follow redirects, whatever `max_http_get_redirects` says.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_ROOT="${CLICKHOUSE_TMP}/mtp_web_redirect_${CLICKHOUSE_DATABASE}"
SOURCE_ROOT="${BASE_ROOT}/source"
WEB_ROOT="${BASE_ROOT}/http"
USER="user_mtpr_${CLICKHOUSE_DATABASE}"
INDEX_GRANULARITY_BYTES=10485760

# Writes a part with the rows from $2 to $2 + $3 - 1 and puts its files into the directory $1 of the web server.
# The part is written by `clickhouse-local` into a directory of the test itself, so that the test does not touch
# any part of the server.
function make_part()
{
    local part_path
    part_path=$(${CLICKHOUSE_LOCAL} --path "${SOURCE_ROOT}/$1" --query "
        CREATE TABLE mtp_web_source (id UInt64)
        ENGINE = MergeTree ORDER BY id
        SETTINGS index_granularity = 512,
            index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
            min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
        INSERT INTO mtp_web_source SELECT $2 + number FROM numbers($3);
        SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_web_source' AND active")
    mkdir -p "${WEB_ROOT}/$1"
    cp -r "${part_path}" "${WEB_ROOT}/$1/all_1_1_0"
}

rm -rf "${BASE_ROOT}"
make_part allowed/direct 0 10
make_part private 1000 20
mkdir -p "${WEB_ROOT}/allowed/redirected/all_1_1_0"

# The files as a static web server has them: an `.index` file with the names and the sizes of the files in every
# directory. The directory `allowed/redirected/all_1_1_0/` has only the `.index` file, with the files of the part
# in `private/`.
python3 -c "
import os, sys
for directory, subdirectories, files in os.walk(sys.argv[1]):
    with open(os.path.join(directory, '.index'), 'w') as index:
        for name in sorted(subdirectories):
            index.write(name + '\t1\n')
        for name in sorted(files):
            index.write(name + '\t0\t' + str(os.path.getsize(os.path.join(directory, name))) + '\n')
" "${WEB_ROOT}"
cp "${WEB_ROOT}/private/all_1_1_0/.index" "${WEB_ROOT}/allowed/redirected/all_1_1_0/.index"

HTTP_PORT=$(python3 -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()")

# The server redirects the requests for the files of `allowed/redirected/all_1_1_0/` to `private/all_1_1_0/`.
python3 -c "
import os, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

root = sys.argv[1]

class Handler(BaseHTTPRequestHandler):
    def respond(self, with_body):
        path = self.path.split('?')[0]
        if path.startswith('/allowed/redirected/all_1_1_0/') and not path.endswith('/.index'):
            self.send_response(302)
            self.send_header('Location', path.replace('/allowed/redirected/', '/private/', 1))
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        file_path = os.path.join(root, path.lstrip('/'))
        if not os.path.isfile(file_path):
            self.send_response(404)
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        with open(file_path, 'rb') as file:
            data = file.read()
        self.send_response(200)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        if with_body:
            self.wfile.write(data)

    def do_GET(self):
        self.respond(True)

    def do_HEAD(self):
        self.respond(False)

    def log_message(self, *args):
        pass

ThreadingHTTPServer(('127.0.0.1', int(sys.argv[2])), Handler).serve_forever()
" "${WEB_ROOT}" "${HTTP_PORT}" > /dev/null 2>&1 &
HTTP_PID=$!
trap 'kill ${HTTP_PID} 2>/dev/null; wait ${HTTP_PID} 2>/dev/null' EXIT

for _ in $(seq 1 100)
do
    ${CLICKHOUSE_CURL} -o /dev/null "http://127.0.0.1:${HTTP_PORT}/.index" && break
    sleep 0.1
done

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${USER};
    CREATE USER ${USER};
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${USER};
    GRANT READ ON URL('http://127.0.0.1:${HTTP_PORT}/allowed/.*') TO ${USER};"

# Prints what the user reads from the part at the path $1 of the disk with `allowed/` as its endpoint: the count
# and the sum of the rows, or the name of the error.
function read_part()
{
    ${CLICKHOUSE_CLIENT} --user "${USER}" --max_http_get_redirects 5 --query "
        SELECT count(), sum(id) FROM mergeTreeParts(
            structure('id UInt64'),
            parts(Wide(path = '$1', marks_count = 2, ranges = [(0, 1)], has_lightweight_delete = 0)),
            disk(type = web, endpoint = 'http://127.0.0.1:${HTTP_PORT}/allowed/'),
            table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))" 2>&1 \
        | grep -o -m 1 -E '^[0-9]+\s+[0-9]+$|TOO_MANY_REDIRECTS|ACCESS_DENIED|BAD_ARGUMENTS' | head -n 1
}

echo "-- a part below the granted endpoint"
read_part 'direct/all_1_1_0/'

echo "-- a part whose files the server redirects to a directory that is not granted"
read_part 'redirected/all_1_1_0/'

${CLICKHOUSE_CLIENT} --query "DROP USER ${USER}"
rm -rf "${BASE_ROOT}"
