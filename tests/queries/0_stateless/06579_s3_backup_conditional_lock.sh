#!/usr/bin/env bash
# Tags: no-fasttest
# the fast build has no S3 support.

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 - "$CLICKHOUSE_LOCAL" <<'PY'
import shlex
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

foreign_lock = "/bucket/busy/.lock"
objects = {foreign_lock: b"another backup"}
lock_writes = []


class S3(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def reply(self, status, data=b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("ETag", '"test"')
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def do_HEAD(self):
        self.reply(200 if self.path in objects else 404, objects.get(self.path, b""))

    do_GET = do_HEAD

    def do_PUT(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path.endswith("/.lock"):
            condition = self.headers.get("If-None-Match")
            lock_writes.append(condition)
            if condition:
                self.reply(501, b"<Error><Code>NotImplemented</Code></Error>")
                return
            if self.path.endswith("/ambiguous/.lock"):
                # the write committed but the response reports failure.
                objects[self.path] = data
                self.reply(400, b"<Error><Code>InvalidRequest</Code></Error>")
                return
        objects[self.path] = data
        self.reply(200)

    def do_DELETE(self):
        objects.pop(self.path, None)
        self.reply(204)


with ThreadingHTTPServer(("127.0.0.1", 0), S3) as server:
    threading.Thread(target=server.serve_forever, daemon=True).start()
    bucket = f"http://127.0.0.1:{server.server_port}/bucket"
    dest = f"S3('{bucket}/backup', 'test', 'test')"
    busy = f"S3('{bucket}/busy', 'test', 'test')"
    ambiguous = f"S3('{bucket}/ambiguous', 'test', 'test')"
    opt_out = "SETTINGS s3_backup_lock_file_use_conditional_write = 0"
    sql = f"""
        CREATE TABLE t (i UInt64) ENGINE = Memory;
        INSERT INTO t VALUES (42);
        BACKUP TABLE t TO {dest} FORMAT Null; -- {{ serverError S3_ERROR }}
        BACKUP TABLE t TO {dest} {opt_out} FORMAT Null;
        RESTORE TABLE t AS restored FROM {dest} FORMAT Null;
        SELECT * FROM restored;
        BACKUP TABLE t TO {dest} {opt_out} FORMAT Null; -- {{ serverError BACKUP_ALREADY_EXISTS }}
        BACKUP TABLE t TO {busy} {opt_out} FORMAT Null; -- {{ serverError BACKUP_ALREADY_EXISTS }}
        BACKUP TABLE t TO {ambiguous} {opt_out} FORMAT Null; -- {{ serverError BACKUP_ALREADY_EXISTS }}
    """
    subprocess.run([*shlex.split(sys.argv[1]), "--backup_restore_s3_retry_attempts=0", "-q", sql], check=True)
    server.shutdown()

assert lock_writes == ["*", None, None], lock_writes
locks = {path: data for path, data in objects.items() if path.endswith("/.lock")}
assert locks == {foreign_lock: b"another backup"}, locks
PY
