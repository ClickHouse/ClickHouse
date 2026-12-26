#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Protobuf

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
work_dir=$(mktemp -d "${CLICKHOUSE_TMP}/protobuf_registry.XXXXXX")
query_id="protobuf_registry_${CLICKHOUSE_DATABASE}_kill"
out="$work_dir/query.out"

# A SQL handler interprets the registry's ?format=serialized as a ClickHouse output format.
# Serve the actual registry URLs on a private port instead.
python3 - "$work_dir" <<'PY' &
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys
import time

work_dir = Path(sys.argv[1])

class Registry(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path == "/schemas/ids/1?format=serialized":
            # The first byte takes longer than the default timeout.
            time.sleep(1.5)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"schemaType":"PROTOBUF","schema":"CgtldmVudC5wcm90byIXCgVFdmVudBIOCgJpZBgBIAEoBFICaWRiBnByb3RvMw=="}')
        elif self.path in ("/schemas/ids/2?format=serialized", "/schemas/ids/3?format=serialized"):
            self.send_response(200)
            self.end_headers()
            # Keep the socket active past the query deadline.
            try:
                for i in range(40):
                    self.wfile.write(b"\n")
                    if i == 0:
                        (work_dir / "streaming").touch()
                    time.sleep(0.5)
            except (BrokenPipeError, ConnectionResetError):
                pass
        else:
            self.send_error(404)

server = ThreadingHTTPServer(("127.0.0.1", 0), Registry)
(work_dir / "port").write_text(str(server.server_port))
server.serve_forever()
PY
registry_pid=$!
cleanup() {
    kill "$registry_pid" 2>/dev/null || :
    wait "$registry_pid" 2>/dev/null || :
    rm -rf "$work_dir"
}
trap cleanup EXIT
for _ in {1..100}; do
    [[ -s "$work_dir/port" ]] && break
    sleep 0.1
done
registry="http://127.0.0.1:$(cat "$work_dir/port")"
query="SELECT id FROM format(ProtobufSingle, 'id UInt64', unhex('0807'))
    SETTINGS format_schema_source = 'schema_registry', format_schema_message_name = 'Event',
    format_protobuf_schema_registry_url = '$registry', format_protobuf_schema_registry_receive_timeout = 15"
$CLICKHOUSE_CLIENT -q "$query, format_schema = '1'"

timeout 12 $CLICKHOUSE_CLIENT --query_id "$query_id" -q "$query, format_schema = '3'" >"$out" 2>&1 &
pid=$!
for _ in {1..100}; do
    [[ -e "$work_dir/streaming" ]] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$query_id' ASYNC FORMAT Null"
wait "$pid" || :
[[ -e "$work_dir/streaming" ]] || { echo "registry did not start streaming"; exit 1; }
grep -om1 QUERY_WAS_CANCELLED "$out"

timeout 12 $CLICKHOUSE_CLIENT -q "$query, format_schema = '2', max_execution_time = 1, timeout_overflow_mode = 'throw'" >"$out" 2>&1 || :
grep -om1 TIMEOUT_EXCEEDED "$out"
