#!/usr/bin/env python3
"""A backend that runs the plan on CPU in DataFusion. It tests the ClickHouse side of the offload without a GPU.

Usage: datafusion_backend.py <port>
"""

import sys
import traceback
from http.server import BaseHTTPRequestHandler, HTTPServer

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from datafusion import SessionContext
from datafusion import substrait as ss
from datafusion.catalog import Schema, Table
from substrait.proto import Plan

PARQUET_SCHEMA = "parquet"


def read_relations(message):
    """Every `ReadRel` inside a protobuf message, at any depth."""
    if message.DESCRIPTOR.full_name == "substrait.ReadRel":
        yield message
    for field, value in message.ListFields():
        if field.message_type is None:
            continue
        children = value if field.is_repeated else [value]
        for child in children:
            yield from read_relations(child)


def execute(plan_bytes):
    """Runs the plan in DataFusion. Returns the result schema and record batches."""
    plan = Plan()
    plan.ParseFromString(plan_bytes)

    ctx = SessionContext()
    schema = Schema.memory_schema()
    ctx.catalog().register_schema(PARQUET_SCHEMA, schema)

    # DataFusion resolves a read of files by table name, not by path. So each Parquet file becomes
    # a registered table and the read is pointed at it by name.
    for number, read in enumerate(read_relations(plan)):
        if not read.HasField("local_files"):
            continue
        items = read.local_files.items
        if len(items) != 1 or not items[0].uri_file:
            raise ValueError("a read must name exactly one file by `uri_file`")
        path = items[0].uri_file.removeprefix("file://")
        table = f"t{number}"
        schema.register_table(table, Table(ds.dataset(pq.read_table(path))))
        read.named_table.names[:] = [PARQUET_SCHEMA, table]

    logical_plan = ss.Consumer.from_substrait_plan(ctx, ss.Serde.deserialize_bytes(plan.SerializeToString()))
    frame = ctx.create_dataframe_from_logical_plan(logical_plan)
    return frame.schema(), frame.collect()


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            plan_bytes = self.rfile.read(int(self.headers["Content-Length"]))
            print(f"query {self.headers.get('X-ClickHouse-Query-Id', '')}: plan of {len(plan_bytes)} bytes", file=sys.stderr)
            schema, batches = execute(plan_bytes)
        except Exception as e:
            traceback.print_exc()
            message = f"{type(e).__name__}: {e}".encode()
            self.send_response(500)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(message)))
            self.end_headers()
            self.wfile.write(message)
            return

        body = pa.BufferOutputStream()
        with pa.ipc.new_stream(body, schema) as writer:
            for batch in batches:
                writer.write_batch(batch)
        body = body.getvalue()

        self.send_response(200)
        self.send_header("Content-Type", "application/vnd.apache.arrow.stream")
        self.send_header("Content-Length", str(body.size))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    port = int(sys.argv[1])
    print(f"listening on 127.0.0.1:{port}", file=sys.stderr)
    HTTPServer(("127.0.0.1", port), Handler).serve_forever()
