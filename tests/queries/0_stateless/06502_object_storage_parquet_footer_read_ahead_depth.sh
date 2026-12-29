#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

# Each stream reads the footers of several next Parquet files at once, for `count()`, `min` / `max` from statistics and filters.
# The server answers no GET of a query until the footers of enough files are requested at the same time.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}" && mkdir -p "${WORK_DIR}"
trap 'kill ${SERVER_PID} 2>/dev/null; wait ${SERVER_PID} 2>/dev/null; rm -rf "${WORK_DIR}"' EXIT

${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers(100) INTO OUTFILE '${WORK_DIR}/data.parquet' FORMAT Parquet"

# Keys are <case>/<want>/<i>.parquet, all with the same content. The port is reported through a fifo.
mkfifo "${WORK_DIR}/port"
python3 - "${WORK_DIR}/data.parquet" "${WORK_DIR}/port" <<'PYEOF' &
import re, sys, threading
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DATA = open(sys.argv[1], "rb").read()
condition = threading.Condition()
held = defaultdict(set)  # by case; a retry of a request is not one more file
released = set()

def hold(case, want, key):
    with condition:
        if case not in released:
            held[case].add(key)
            if len(held[case]) < want:
                condition.wait_for(lambda: case in released, timeout=10)
            released.add(case)
            condition.notify_all()

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, code, length, body=b"", **headers):
        self.send_response(code)
        self.send_header("Content-Length", str(length))
        self.send_header("ETag", '"1"')
        self.send_header("Connection", "close")  # the client would keep the connection in the pool of the whole server
        for name, value in headers.items():
            self.send_header(name.replace("_", "-"), value)
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self):
        self.reply(200, len(DATA))

    def do_GET(self):
        _, bucket, case, *key = self.path.split("/")
        if bucket == "stats":
            body = str(len(held[case])).encode()
            return self.reply(200, len(body), body)
        hold(case, int(key[0]), key[1])
        begin, end = map(int, re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers["Range"]).groups())
        body = DATA[begin : end + 1]
        self.reply(206, len(body), body, Content_Range=f"bytes {begin}-{begin + len(body) - 1}/{len(DATA)}")

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[2], "w") as fifo:
    fifo.write(f"{server.server_address[1]}\n")
server.serve_forever()
PYEOF
SERVER_PID=$!
read -r PORT < "${WORK_DIR}/port"

# run <case> <files whose footers are read at once> <max_threads> <columns> [<filter>]
# s3_use_adaptive_timeouts = 0: the first attempt of a request would time out while the server holds it.
function run()
{
    echo "$1"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT $4 FROM s3('http://127.0.0.1:${PORT}/bucket/$1/$2/{0,1,2,3,4,5,6,7,8,9,10,11}.parquet', NOSIGN, 'Parquet', 'x UInt64') $5
        SETTINGS max_threads = $3, max_threads_min_free_memory_per_thread = 0, enable_parallel_replicas = 0,
            use_cache_for_count_from_files = 0, use_parquet_metadata_cache = 0, use_query_condition_cache = 0,
            optimize_count_from_files = 1, optimize_trivial_count_query = 1, optimize_min_max_from_files = 1,
            input_format_parquet_filter_push_down = 1, remote_filesystem_read_prefetch = 0,
            use_page_cache_for_object_storage = 0, table_engine_read_through_distributed_cache = 0,
            s3_use_adaptive_timeouts = 0"
    echo $(($(${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/stats/$1") >= $2))
}

# With one file ahead per stream, 2, 2 and 4 footers are read at once.
run count 4 1 "count()"
run minmax 4 1 "min(x), max(x)"
run filter 6 2 "count()" "WHERE x > 1000"
