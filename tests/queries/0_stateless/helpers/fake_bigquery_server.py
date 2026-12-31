#!/usr/bin/env python3
"""A fake BigQuery endpoint for the tests of the `bigquery` table function and of the `BigQuery` table engine.

It answers the requests of a read through the REST API from the tables described in a JSON file:

    {"<table>": {"fields": [<TableFieldSchema>, ...], "rows": [[<value>, ...], ...]}, ...}

`tables.get` returns the fields as they are written in the file, and `tabledata.list` returns the values of the fields
named in `selectedFields` (of all fields without it), in the order of the schema, all rows in one page.
Nothing is validated, so a test can describe a response that the real BigQuery never returns.

Usage: fake_bigquery_server.py --dir DIR --tables FILE

It listens on 127.0.0.1. The port is written to DIR/port.
"""

import argparse
import http.server
import json
import os
import re
import socketserver
import urllib.parse

TABLES = {}


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):  # pylint: disable=redefined-builtin
        pass

    def send_json(self, code, value):
        body = json.dumps(value).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_error_json(self, code, message):
        self.send_json(code, {"error": {"code": code, "message": message}})

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        params = dict(urllib.parse.parse_qsl(parsed.query))

        match = re.fullmatch(
            r"/bigquery/v2/projects/[^/]+/datasets/[^/]+/tables/([^/]+)(/data)?",
            parsed.path,
        )
        table = TABLES.get(urllib.parse.unquote(match.group(1))) if match else None
        if table is None:
            self.send_error_json(404, f"Not found: {parsed.path}")
            return

        fields = table["fields"]
        if not match.group(2):
            self.send_json(200, {"type": "TABLE", "schema": {"fields": fields}})
            return

        positions = range(len(fields))
        if "selectedFields" in params:
            # The real API returns the selected fields in the order of the schema of the table.
            selected = params["selectedFields"].split(",")
            positions = [i for i in positions if fields[i]["name"] in selected]

        rows = [{"f": [{"v": row[i]} for i in positions]} for row in table["rows"]]
        self.send_json(200, {"totalRows": str(len(rows)), "rows": rows})


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True

    # Without the lookup of the name of the host that HTTPServer does here: on macOS in CI it takes
    # 35 seconds, longer than a test waits for the port.
    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", required=True)
    parser.add_argument("--tables", required=True)
    args = parser.parse_args()

    with open(args.tables, encoding="utf-8") as tables_file:
        TABLES.update(json.load(tables_file))

    httpd = Server(("127.0.0.1", 0), Handler)

    # The test waits for the file, so it appears with the port already in it.
    port_path = os.path.join(args.dir, "port")
    with open(port_path + ".tmp", "w", encoding="utf-8") as port_file:
        port_file.write(str(httpd.server_address[1]))
    os.rename(port_path + ".tmp", port_path)

    httpd.serve_forever()


if __name__ == "__main__":
    main()
