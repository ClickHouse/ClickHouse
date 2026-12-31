import http.client
import http.server
import json
import socketserver
import sys
import threading

# A proxy in front of the moto Glue mock that fails `GetTables` for some databases and checks the
# `VersionId` of `UpdateTable` for others, because moto ignores it.
# `GET /injected/<database>` returns how many faults were injected for that database.
UPSTREAM = ("glue", 3000)

# Database name prefix -> (HTTP status, exception name, message, number of requests to fail or None for all).
FAULTS = {
    "transient_": (500, "InternalServiceException", "Unknown exception occurred.", 2),
    "denied_": (400, "AccessDeniedException", "Injected access denied", None),
}

# Database name prefix whose `UpdateTable` is rejected with `ConcurrentModificationException` on a stale `VersionId`.
VERSION_CHECKED_PREFIX = "cas_"

# A database whose name starts with this prefix and contains no dot is denied for `GetDatabase`,
# `GetTable`, `GetTables` and `UpdateTable`, simulating an IAM role scoped to a dotted database
# `scoped_*.x` only: the proper prefixes of its composite names are outside the role's scope, and
# AWS denies them without revealing whether they exist. The dotted database itself contains a dot,
# so it is not denied.
SCOPED_DENIED_PREFIX = "scoped_"

DROPPED_HEADERS = {"connection", "keep-alive", "transfer-encoding", "content-length", "host", "server", "date"}

injected = {}
rejected_get_tables = set()
rejected_update_tables = set()
truncated_update_tables = set()
lock = threading.Lock()
update_lock = threading.Lock()


def take_fault(database):
    for prefix, (status, name, message, limit) in FAULTS.items():
        if not database.startswith(prefix):
            continue
        with lock:
            count = injected.get(database, 0)
            if limit is not None and count >= limit:
                return None
            injected[database] = count + 1
        return status, name, message
    return None


def count_fault(database):
    with lock:
        injected[database] = injected.get(database, 0) + 1


class RequestHandler(http.server.BaseHTTPRequestHandler):
    def reply(self, status, body, headers):
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/":
            self.reply(200, b"OK", [("Content-Type", "text/plain")])
        elif self.path.startswith("/injected/"):
            with lock:
                count = injected.get(self.path[len("/injected/") :], 0)
            self.reply(200, str(count).encode(), [("Content-Type", "text/plain")])
        else:
            self.forward(None)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path.startswith("/truncate_update_table/"):
            database = self.path[len("/truncate_update_table/") :]
            with lock:
                truncated_update_tables.add(database)
            self.reply(200, b"{}", [("Content-Type", "application/json")])
            return
        if self.path.startswith(("/reject_get_table/", "/reject_update_table/")):
            _, action, database = self.path.split("/", 2)
            with lock:
                rejected = (
                    rejected_get_tables
                    if action == "reject_get_table"
                    else rejected_update_tables
                )
                rejected.add(database)
            self.reply(200, b"{}", [("Content-Type", "application/json")])
            return
        target = self.headers.get("X-Amz-Target")
        if target in ("AWSGlue.GetTable", "AWSGlue.GetTables", "AWSGlue.GetDatabase", "AWSGlue.UpdateTable"):
            request = json.loads(body) if body else {}
            # Real Glue requires database and table names to have 1 to 255 characters; moto does
            # not check, so enforce it here to catch requests built from impossible name splits.
            names = [value for key, value in request.items() if key in ("DatabaseName", "Name")]
            if any(not 1 <= len(value) <= 255 for value in names):
                payload = json.dumps(
                    {"__type": "InvalidInputException", "message": "Names must contain 1 to 255 characters"}
                ).encode()
                self.reply(400, payload, [("Content-Type", "application/x-amz-json-1.1")])
                return
            database = request.get("Name", "") if target == "AWSGlue.GetDatabase" else request.get("DatabaseName", "")
            if database.startswith(SCOPED_DENIED_PREFIX) and "." not in database:
                count_fault(database)
                operation = target.split(".")[1]
                payload = json.dumps(
                    {"__type": "AccessDeniedException", "message": f"Injected scoped-role denial for {operation}"}
                ).encode()
                self.reply(400, payload, [("Content-Type", "application/x-amz-json-1.1")])
                return
        if target in ("AWSGlue.GetTable", "AWSGlue.UpdateTable"):
            database = json.loads(body).get("DatabaseName", "")
            with lock:
                rejected = (
                    rejected_get_tables
                    if target == "AWSGlue.GetTable"
                    else rejected_update_tables
                )
                reject = database in rejected
                rejected.discard(database)
            if reject:
                count_fault(database)
                operation = target.split(".")[1]
                payload = json.dumps(
                    {"__type": "AccessDeniedException", "message": f"Injected {operation} rejection"}
                ).encode()
                self.reply(400, payload, [("Content-Type", "application/x-amz-json-1.1")])
                return
        if target == "AWSGlue.GetTables":
            fault = take_fault(json.loads(body).get("DatabaseName", ""))
            if fault is not None:
                status, name, message = fault
                payload = json.dumps({"__type": name, "message": message}).encode()
                self.reply(status, payload, [("Content-Type", "application/x-amz-json-1.1")])
                return
        if target == "AWSGlue.UpdateTable":
            request = json.loads(body)
            database = request.get("DatabaseName", "")
            if database.startswith(VERSION_CHECKED_PREFIX) and "VersionId" in request:
                with update_lock:
                    if self.current_version_id(database, request["TableInput"]["Name"]) != request["VersionId"]:
                        count_fault(database)
                        payload = json.dumps(
                            {"__type": "ConcurrentModificationException", "message": "Stale VersionId"}
                        ).encode()
                        self.reply(400, payload, [("Content-Type", "application/x-amz-json-1.1")])
                        return
                    self.forward(body)
                return
        self.forward(body)

    def forwarded_headers(self):
        return {k: v for k, v in self.headers.items() if k.lower() not in DROPPED_HEADERS}

    def upstream(self, body, headers):
        connection = http.client.HTTPConnection(*UPSTREAM)
        try:
            connection.request(self.command, self.path, body=body, headers=headers)
            response = connection.getresponse()
            return response.status, response.read(), response.getheaders()
        finally:
            connection.close()

    def current_version_id(self, database, table):
        headers = {k: v for k, v in self.forwarded_headers().items() if k.lower() != "x-amz-target"}
        headers["X-Amz-Target"] = "AWSGlue.GetTable"
        _, content, _ = self.upstream(json.dumps({"DatabaseName": database, "Name": table}).encode(), headers)
        return json.loads(content)["Table"]["VersionId"]

    def forward(self, body):
        status, content, headers = self.upstream(body, self.forwarded_headers())
        kept = [(k, v) for k, v in headers if k.lower() not in DROPPED_HEADERS]
        if self.headers.get("X-Amz-Target") == "AWSGlue.UpdateTable" and status == 200:
            database = json.loads(body).get("DatabaseName", "")
            with lock:
                truncate = database in truncated_update_tables
                truncated_update_tables.discard(database)
            if truncate:
                count_fault(database)
                # Commit first, then end the response before its declared body length.
                self.send_response(200)
                for name, value in kept:
                    self.send_header(name, value)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{")
                self.wfile.flush()
                self.close_connection = True
                return
        self.reply(status, content, kept)


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


ThreadedHTTPServer(("0.0.0.0", int(sys.argv[1])), RequestHandler).serve_forever()
