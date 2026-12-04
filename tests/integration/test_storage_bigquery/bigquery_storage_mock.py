#!/usr/bin/env python3
"""A mock of the BigQuery Storage Read API (the gRPC service
`google.cloud.bigquery.storage.v1.BigQueryRead`) for the tests of the `bigquery` table function with
the setting `bigquery_use_storage_read_api`:
  - CreateReadSession   the selected fields, the row restriction, the streams, the Arrow schema
  - ReadRows            the Arrow record batches of a stream, from an offset

It serves the tables of `bigquery_mock_server.py`: their rows, which are stored in the wire format of
`tabledata.list`, are converted to Arrow the way BigQuery does
(https://cloud.google.com/bigquery/docs/reference/storage#arrow_schema_details), so a table has the same
content through both APIs.

The row restriction is recorded and not applied: ClickHouse evaluates the whole filter anyway.
"""

import base64
import datetime
import decimal
import os
import sys
import threading
from concurrent import futures

import grpc
import pyarrow as pa

script_dir = os.path.dirname(os.path.realpath(__file__))
if script_dir not in sys.path:
    sys.path.append(script_dir)

import bigquery_mock_server as rest_mock

# Compiles the protocol at import time; needs `grpcio-tools`.
protos, services = grpc.protos_and_services("bigquery_storage_mock.proto")

LOCATION = "us"

# A parent project the caller may not create read sessions in.
DENIED_PROJECT = "denied-project"


def arrow_value_type(field):
    """The Arrow type of a value of the field, without the list of a REPEATED field."""
    type_ = field["type"]
    if type_ in ("STRING", "GEOGRAPHY", "JSON"):
        return pa.utf8()
    if type_ == "BYTES":
        return pa.binary()
    if type_ in ("INTEGER", "INT64"):
        return pa.int64()
    if type_ in ("FLOAT", "FLOAT64"):
        return pa.float64()
    if type_ in ("BOOLEAN", "BOOL"):
        return pa.bool_()
    if type_ == "DATE":
        return pa.date32()
    if type_ == "TIME":
        return pa.time64("us")
    if type_ == "DATETIME":
        return pa.timestamp("us")
    if type_ == "TIMESTAMP":
        return pa.timestamp("us", tz="UTC")
    if type_ == "NUMERIC":
        if "precision" in field:
            return pa.decimal128(int(field["precision"]), int(field.get("scale", 0)))
        return pa.decimal128(38, 9)
    if type_ == "BIGNUMERIC":
        if "precision" in field:
            return pa.decimal256(int(field["precision"]), int(field.get("scale", 0)))
        return pa.decimal256(76, 38)
    if type_ in ("RECORD", "STRUCT"):
        return pa.struct([arrow_field(child) for child in field["fields"]])
    raise ValueError(f"The mock does not serve the type {type_}")


def arrow_field(field):
    mode = field.get("mode", "NULLABLE")
    value_type = arrow_value_type(field)
    if mode == "REPEATED":
        return pa.field(field["name"], pa.list_(pa.field("item", value_type)), nullable=False)
    return pa.field(field["name"], value_type, nullable=(mode != "REQUIRED"))


def arrow_scalar(field, value):
    """Converts the "v" of a `tabledata.list` cell that is not an array."""
    if value is None:
        return None
    type_ = field["type"]
    if type_ in ("STRING", "GEOGRAPHY", "JSON"):
        return value
    if type_ == "BYTES":
        return base64.b64decode(value)
    if type_ in ("INTEGER", "INT64"):
        return int(value)
    if type_ in ("FLOAT", "FLOAT64"):
        return float(value)
    if type_ in ("BOOLEAN", "BOOL"):
        return value == "true"
    if type_ == "DATE":
        return datetime.date.fromisoformat(value)
    if type_ == "TIME":
        return datetime.time.fromisoformat(value)
    if type_ == "DATETIME":
        return datetime.datetime.fromisoformat(value)
    if type_ == "TIMESTAMP":
        # Microseconds since the epoch, as `tabledata.list` serves them with `useInt64Timestamp`.
        return int(value)
    if type_ in ("NUMERIC", "BIGNUMERIC"):
        return decimal.Decimal(value)
    if type_ in ("RECORD", "STRUCT"):
        cells = value["f"]
        return {
            child["name"]: arrow_value(child, cell["v"])
            for child, cell in zip(field["fields"], cells)
        }
    raise ValueError(f"The mock does not serve the type {type_}")


def arrow_value(field, value):
    if field.get("mode", "NULLABLE") == "REPEATED":
        # A NULL array and an empty array are the same in BigQuery.
        return [arrow_scalar(field, element["v"]) for element in (value or [])]
    return arrow_scalar(field, value)


class Session:
    def __init__(self, name, schema, streams):
        self.name = name
        self.schema = schema
        # For every stream, its record batches.
        self.streams = streams


class BigQueryStorageMock(services.BigQueryReadServicer):
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        with self.lock:
            rest_mock.reset_tables()
            self.tables = rest_mock.TABLES
            self.sessions = {}
            # What was received: tests look at it.
            self.create_requests = []
            self.read_requests = []
            # The tokens that are accepted.
            self.tokens = {rest_mock.ACCESS_TOKEN, rest_mock.SA_TOKEN, rest_mock.ADC_TOKEN}
            # How many streams a session is split into at most, and how many rows a record batch has.
            self.max_streams = 3
            self.batch_rows = 2
            # The streams (by name) that break with UNAVAILABLE after their first response, once.
            self.break_streams_once = False
            self.broken_streams = set()
            # All the streams of a session but the first one send nothing until the client gives them up, and
            # the first one sends its rows when the others are being read.
            self.hold_streams = False
            self.held_streams = 0
            self.all_streams_held = threading.Event()
            # The column that the row restriction has to have a condition on, as the partitioning column of a
            # table with `require_partition_filter` has.
            self.required_filter_column = None

    def add_table(self, name, schema, rows):
        with self.lock:
            self.tables[name] = {"type": "TABLE", "schema": schema, "rows": rows}

    def set_schema(self, name, schema):
        with self.lock:
            self.tables[name]["schema"] = schema

    def check_token(self, context):
        metadata = dict(context.invocation_metadata())
        authorization = metadata.get("authorization", "")
        if not authorization.startswith("Bearer ") or authorization[len("Bearer "):] not in self.tokens:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "Request had invalid authentication credentials")
        return metadata

    def CreateReadSession(self, request, context):
        metadata = self.check_token(context)

        with self.lock:
            self.create_requests.append(
                {
                    "parent": request.parent,
                    "table": request.read_session.table,
                    "data_format": request.read_session.data_format,
                    "selected_fields": list(request.read_session.read_options.selected_fields),
                    "row_restriction": request.read_session.read_options.row_restriction,
                    "max_stream_count": request.max_stream_count,
                    "request_params": metadata.get("x-goog-request-params"),
                    "user_project": metadata.get("x-goog-user-project"),
                }
            )

        if request.parent == f"projects/{DENIED_PROJECT}":
            context.abort(
                grpc.StatusCode.PERMISSION_DENIED,
                f"the user does not have 'bigquery.readsessions.create' permission for '{request.parent}'",
            )

        if request.read_session.data_format != protos.DataFormat.ARROW:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "The mock serves only the Arrow format")

        prefix = f"projects/{rest_mock.PROJECT}/datasets/{rest_mock.DATASET}/tables/"
        table_name = request.read_session.table[len(prefix):]
        with self.lock:
            table = self.tables.get(table_name)
        if not request.read_session.table.startswith(prefix) or table is None:
            context.abort(grpc.StatusCode.NOT_FOUND, f"Table {request.read_session.table} is not found")
        if table["type"] != "TABLE":
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"Table {request.read_session.table} is a view, which cannot be read directly",
            )
        with self.lock:
            required_filter_column = self.required_filter_column
        if (
            required_filter_column
            and f"`{required_filter_column}`" not in request.read_session.read_options.row_restriction
        ):
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"request failed: Query error: Cannot query over table '{table_name}' without a filter over "
                f"column(s) '{required_filter_column}' that can be used for partition elimination",
            )

        fields = table["schema"]
        positions = {field["name"]: position for position, field in enumerate(fields)}
        selected = list(request.read_session.read_options.selected_fields) or [field["name"] for field in fields]
        for name in selected:
            if name not in positions:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"The field {name} is not in the table")

        schema = pa.schema([arrow_field(fields[positions[name]]) for name in selected])
        rows = [
            [arrow_value(fields[positions[name]], row["f"][positions[name]]["v"]) for name in selected]
            for row in table["rows"]
        ]

        # An empty table has no streams. Otherwise the rows are dealt to the streams in turn.
        stream_count = 0
        if rows:
            stream_count = min(len(rows), self.max_streams, request.max_stream_count or self.max_streams)
        streams = []
        for stream in range(stream_count):
            stream_rows = rows[stream::stream_count]
            batches = []
            for start in range(0, len(stream_rows), self.batch_rows):
                chunk = stream_rows[start:start + self.batch_rows]
                columns = [
                    pa.array([row[position] for row in chunk], type=schema.field(position).type)
                    for position in range(len(selected))
                ]
                batches.append(pa.record_batch(columns, schema=schema))
            streams.append(batches)

        with self.lock:
            session_name = f"projects/{request.parent.split('/')[1]}/locations/{LOCATION}/sessions/session{len(self.sessions)}"
            self.sessions[session_name] = Session(session_name, schema, streams)

        return protos.ReadSession(
            name=session_name,
            data_format=protos.DataFormat.ARROW,
            arrow_schema=protos.ArrowSchema(serialized_schema=schema.serialize().to_pybytes()),
            table=request.read_session.table,
            streams=[protos.ReadStream(name=f"{session_name}/streams/{stream}") for stream in range(stream_count)],
            estimated_total_bytes_scanned=1000 * len(rows),
            estimated_row_count=len(rows),
        )

    def ReadRows(self, request, context):
        metadata = self.check_token(context)

        session_name, _, stream = request.read_stream.rpartition("/streams/")
        with self.lock:
            self.read_requests.append(
                {
                    "read_stream": request.read_stream,
                    "offset": request.offset,
                    "request_params": metadata.get("x-goog-request-params"),
                }
            )
            session = self.sessions.get(session_name)
        if session is None or not stream.isdigit() or int(stream) >= len(session.streams):
            context.abort(grpc.StatusCode.NOT_FOUND, f"Stream {request.read_stream} is not found")

        with self.lock:
            hold_streams = self.hold_streams
            all_streams_held = self.all_streams_held
        if hold_streams and int(stream) > 0:
            # As a stream whose rows are all rejected by the row restriction so far.
            with self.lock:
                self.held_streams += 1
                if self.held_streams == len(session.streams) - 1:
                    all_streams_held.set()
            terminated = threading.Event()
            if context.add_callback(terminated.set):
                terminated.wait()
            return
        if hold_streams:
            # The timeout is for a query that does not read the streams in parallel: it must not hang.
            all_streams_held.wait(timeout=30)

        position = 0
        sent = 0
        for batch in session.streams[int(stream)]:
            # The offset is in rows, and ClickHouse continues a stream at the boundary of a response.
            if position < request.offset:
                position += batch.num_rows
                continue
            position += batch.num_rows

            with self.lock:
                break_now = self.break_streams_once and sent == 1 and request.read_stream not in self.broken_streams
                if break_now:
                    self.broken_streams.add(request.read_stream)
            if break_now:
                context.abort(grpc.StatusCode.UNAVAILABLE, "The connection is closed (injected by the mock)")

            yield protos.ReadRowsResponse(
                arrow_record_batch=protos.ArrowRecordBatch(serialized_record_batch=batch.serialize().to_pybytes()),
                row_count=batch.num_rows,
            )
            sent += 1


def start_server(address="0.0.0.0:0"):
    """Starts the mock on a free port. Returns the server, the mock and the port."""
    mock = BigQueryStorageMock()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=32))
    services.add_BigQueryReadServicer_to_server(mock, server)
    port = server.add_insecure_port(address)
    server.start()
    return server, mock, port


if __name__ == "__main__":
    server, mock, port = start_server(f"0.0.0.0:{sys.argv[1] if len(sys.argv) > 1 else 0}")
    print(f"Listening on the port {port}", flush=True)
    server.wait_for_termination()
