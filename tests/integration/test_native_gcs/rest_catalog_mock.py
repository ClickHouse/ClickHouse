"""Iceberg REST catalog that serves two empty tables: one in the GCS bucket, one in Azure.

Only the endpoints `DataLakeCatalog` needs to resolve a table are implemented.
The command line gives the port and the GCS bucket.
"""

import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse

PORT = int(sys.argv[1])
BUCKET = sys.argv[2]
NAMESPACE = "ns"


def table_response(location, table_uuid):
    return {
        "metadata-location": f"{location}/metadata/00000-{table_uuid}.metadata.json",
        "metadata": {
            "format-version": 2,
            "table-uuid": table_uuid,
            "location": location,
            "last-sequence-number": 0,
            "last-updated-ms": 1700000000000,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [
                {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{"id": 1, "name": "x", "required": True, "type": "int"}],
                }
            ],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "snapshots": [],
            "snapshot-log": [],
            "metadata-log": [],
        },
        "config": {},
    }


ROUTES = {
    "/": "OK",
    "/v1/config": {"defaults": {}, "overrides": {}},
    f"/v1/namespaces/{NAMESPACE}/tables/t": table_response(
        f"gs://{BUCKET}/catalog/{NAMESPACE}/t",
        "6f1c2d3e-4a5b-4c6d-8e7f-901a2b3c4d5e",
    ),
    f"/v1/namespaces/{NAMESPACE}/tables/on_azure": table_response(
        f"abfss://container@account.dfs.core.windows.net/{NAMESPACE}/on_azure",
        "7a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
    ),
}


class RequestHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = ROUTES.get(urlparse(self.path).path)
        if body is None:
            self.send_response(404)
            self.end_headers()
            return
        if isinstance(body, str):
            payload = body.encode()
            content_type = "text/plain"
        else:
            payload = json.dumps(body).encode()
            content_type = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


HTTPServer(("0.0.0.0", PORT), RequestHandler).serve_forever()
