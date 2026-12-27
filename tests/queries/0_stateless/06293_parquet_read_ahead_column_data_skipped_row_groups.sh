#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: starts a python3 HTTP server and reads Parquet over the url() table function.

# Read-ahead of Parquet column data (ReadManager::readAheadColumnData) runs only on a remote
# filesystem, hence url(). Two of its paths are driven: a row group that PREWHERE fully matches
# reads no column at the filter step (input_format_parquet_skip_prewhere_for_matching_row_groups in
# docs/en/operations/settings/settings-formats.md), so read-ahead finds nothing to prefetch for it;
# and a row group whose requests do not continue the current run of adjacent requests starts its own
# read. Grouping must not change the result: both runs print the same sum, as does the data.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}" && mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT

# 24 row groups of 1000 rows. `p` is read by PREWHERE only, `v` is the output column.
# Row groups 0..9 hold p = 0..9999, so their min/max prove that every row passes p < 20000.
# Row groups 10..23 hold p alternating between 1 and 50000, so PREWHERE is evaluated there and
# exactly the rows with an even `v` pass. Expected sum: sum(0..9999) plus the sum of the even
# numbers in [10000, 23999] = 49995000 + 7000 * 16999 = 168988000.
${CLICKHOUSE_LOCAL} --query "
    SELECT
        if(intDiv(number, 1000) < 10, number, if(number % 2 = 0, 1, 50000))::UInt64 AS p,
        number::UInt64 AS v
    FROM numbers(24000)
    INTO OUTFILE '${WORK_DIR}/data.parquet' TRUNCATE FORMAT Parquet
    SETTINGS
        output_format_parquet_row_group_size = 1000, output_format_parquet_write_page_index = 0,
        output_format_parquet_row_group_size_bytes = 1000000000,
        output_format_parquet_data_page_size = 1000000, output_format_parquet_use_alp_encoding = 0,
        output_format_parquet_write_bloom_filter = 0, output_format_parquet_use_data_page_v2 = 0,
        output_format_parquet_max_dictionary_size = 0,
        output_format_parquet_compression_method = 'none'"

# A range-capable static file server: the reader reads ahead only when it can issue independent
# range requests, which needs a HEAD with the size and 206 answers to Range requests. It binds an
# ephemeral port and reports it through a fifo, so reading the port also waits for the bind.
PORT_FIFO="${WORK_DIR}/port"
mkfifo "${PORT_FIFO}"
python3 - "${WORK_DIR}" "${PORT_FIFO}" <<'PYEOF' &
import os, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = sys.argv[1]

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def send(self, code, length, extra=None):
        self.send_response(code)
        self.send_header("Content-Length", str(length))
        self.send_header("Accept-Ranges", "bytes")
        if extra:
            self.send_header(*extra)
        self.end_headers()

    def open_file(self):
        path = os.path.join(ROOT, os.path.basename(self.path))
        return (path, os.path.getsize(path)) if os.path.isfile(path) else (None, 0)

    def do_HEAD(self):
        path, size = self.open_file()
        self.send(200 if path else 404, size)

    def do_GET(self):
        path, size = self.open_file()
        if not path:
            return self.send(404, 0)
        begin, end, header = 0, size - 1, self.headers.get("Range")
        if header and header.startswith("bytes="):
            first, _, last = header[6:].partition("-")
            begin = int(first) if first else 0
            end = min(int(last), size - 1) if last else size - 1
            self.send(206, end - begin + 1, ("Content-Range", f"bytes {begin}-{end}/{size}"))
        else:
            self.send(200, size)
        with open(path, "rb") as f:
            f.seek(begin)
            self.wfile.write(f.read(end - begin + 1))

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[2], "w") as fifo:
    fifo.write(f"{server.server_address[1]}\n")
server.serve_forever()
PYEOF
SERVER_PID=$!
trap 'kill ${SERVER_PID} 2>/dev/null; wait ${SERVER_PID} 2>/dev/null; rm -rf "${WORK_DIR}"' EXIT
read -r HTTP_PORT < "${PORT_FIFO}"

READ_SETTINGS="
    max_download_threads = 4, max_threads = 4,
    input_format_parquet_filter_push_down = 1, input_format_parquet_use_offset_index = 1,
    input_format_parquet_skip_prewhere_for_matching_row_groups = 1,
    input_format_parquet_page_filter_push_down = 0, input_format_parquet_verify_checksums = 0,
    input_format_parquet_bloom_filter_push_down = 0, input_format_parquet_preserve_order = 0,
    input_format_parquet_dictionary_filter_push_down = 0,
    input_format_parquet_enable_row_group_prefetch = 1,
    input_format_parquet_memory_high_watermark = 4294967296,
    remote_read_min_bytes_for_seek = 4194304, use_page_cache_for_object_storage = 0,
    remote_filesystem_read_method = 'threadpool', parallel_replicas_for_cluster_engines = 0"

# One parsing thread and a low memory watermark leave a free read-ahead slot after admission.
# parallel_replicas_for_cluster_engines = 0: the cluster wrapper of url() does not accept PREWHERE.
echo -n 'read ahead '
${CLICKHOUSE_CLIENT} --query "
    SELECT sum(v) FROM url('http://127.0.0.1:${HTTP_PORT}/data.parquet', Parquet) PREWHERE p < 20000
    SETTINGS max_parsing_threads = 1, input_format_parquet_memory_low_watermark = 1, ${READ_SETTINGS}"

echo -n 'no read ahead '
${CLICKHOUSE_CLIENT} --query "
    SELECT sum(v) FROM url('http://127.0.0.1:${HTTP_PORT}/data.parquet', Parquet) PREWHERE p < 20000
    SETTINGS max_parsing_threads = 4, input_format_parquet_memory_low_watermark = 2097152, ${READ_SETTINGS}"
