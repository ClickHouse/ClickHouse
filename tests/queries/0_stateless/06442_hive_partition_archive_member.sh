#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 - "$CLICKHOUSE_LOCAL" <<'PY'
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from zipfile import ZipFile
import shlex
import subprocess
import sys


class Handler(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


with TemporaryDirectory() as root:
    with ZipFile(Path(root) / "data.zip", "w") as archive:
        archive.writestr("inner/p=abc/data.jsonl", '{"rid":1}\n')
        archive.writestr("inner/p=def/data.jsonl", '{"rid":2}\n')

    with ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=root)) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}/data.zip"
        query = f"""
            SET allow_archive_path_syntax = 1, use_hive_partitioning = 1, allow_url_wildcard_from_index_pages = 1;
            SELECT rid, p FROM url('{url}::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String') ORDER BY rid;
            SELECT count() FROM url('{url}::inner/p=*/data.jsonl', JSONEachRow, 'rid UInt64, p String') WHERE p = 'abc';
            SELECT rid, p FROM url('{url}::inner/p=def/*.jsonl', JSONEachRow, 'rid UInt64, p String');
        """
        try:
            subprocess.run(shlex.split(sys.argv[1]) + ["--multiquery", "--query", query], check=True)
        finally:
            server.shutdown()
PY
