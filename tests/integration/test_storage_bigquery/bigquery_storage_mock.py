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

The row restriction is parsed and applied, as BigQuery does: only the rows it is true for are returned, and
a restriction that is not valid is refused. ClickHouse evaluates the whole filter anyway, so a restriction that
means something else than the filter of the query shows as rows that are missing from the result.
"""

import base64
import datetime
import decimal
import operator
import os
import re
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


class RestrictionError(Exception):
    """What BigQuery refuses a row restriction for."""


RESTRICTION_TOKEN = re.compile(
    r"""\s*(?:
        (?P<identifier>`[^`]+`)
      | (?P<string>'(?:[^'\\]|\\.)*')
      | (?P<number>-?\d+)
      | (?P<symbol><=|>=|!=|=|<|>|\(|\)|,)
      | (?P<word>[A-Za-z_][A-Za-z_0-9]*)
    )""",
    re.VERBOSE,
)

RESTRICTION_COMPARISONS = {
    "=": operator.eq,
    "!=": operator.ne,
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
}

# The types whose values are compared, by the names of both dialects.
RESTRICTION_TYPES = {
    "INTEGER": "INT64",
    "INT64": "INT64",
    "FLOAT": "FLOAT64",
    "FLOAT64": "FLOAT64",
    "BOOLEAN": "BOOL",
    "BOOL": "BOOL",
    "STRING": "STRING",
    "DATE": "DATE",
    "DATETIME": "DATETIME",
    "TIMESTAMP": "TIMESTAMP",
    "NUMERIC": "NUMERIC",
    "BIGNUMERIC": "BIGNUMERIC",
}


def unescape_string_literal(literal):
    body = literal[1:-1]
    result = []
    position = 0
    while position < len(body):
        if body[position] != "\\":
            result.append(body[position])
            position += 1
        elif body[position + 1] in "\\'":
            result.append(body[position + 1])
            position += 2
        elif body[position + 1] == "x":
            result.append(chr(int(body[position + 2:position + 4], 16)))
            position += 4
        else:
            raise RestrictionError(f"Illegal escape sequence: \\{body[position + 1]}")
    return "".join(result)


class RowRestriction:
    """A row restriction of the Storage Read API: the subset of GoogleSQL that ClickHouse sends (comparisons of
    a column with a literal, IN, IS NULL, a BOOL column, AND, OR, NOT), with its three-valued logic. `matches`
    tells whether a row is returned, which is when the restriction is true for it, and not when it is NULL."""

    def __init__(self, text, fields):
        self.text = text
        self.fields = {field["name"]: field for field in fields}
        # The names of the columns it reads.
        self.columns = set()
        self.tokens = []
        position = 0
        text = text.rstrip()
        while position < len(text):
            match = RESTRICTION_TOKEN.match(text, position)
            if not match:
                raise RestrictionError(f"Syntax error: Unexpected {text[position:position + 20]!r}")
            self.tokens.append((match.lastgroup, match.group(match.lastgroup)))
            position = match.end()
        self.position = 0
        self.condition = self.parse_or()
        if self.position != len(self.tokens):
            raise RestrictionError(f"Syntax error: Unexpected {self.tokens[self.position][1]!r}")

    def matches(self, row):
        return self.condition(row) is True

    def peek(self):
        return self.tokens[self.position] if self.position < len(self.tokens) else (None, None)

    def accept(self, kind, value):
        token_kind, token_value = self.peek()
        if token_kind == kind and token_value.upper() == value:
            self.position += 1
            return True
        return False

    def expect(self, kind, value):
        if not self.accept(kind, value):
            raise RestrictionError(f"Syntax error: Expected {value!r} but got {self.peek()[1]!r}")

    def parse_or(self):
        operands = [self.parse_and()]
        while self.accept("word", "OR"):
            operands.append(self.parse_and())
        if len(operands) == 1:
            return operands[0]

        def evaluate(row):
            result = False
            for operand in operands:
                value = operand(row)
                if value is True:
                    return True
                if value is None:
                    result = None
            return result

        return evaluate

    def parse_and(self):
        operands = [self.parse_not()]
        while self.accept("word", "AND"):
            operands.append(self.parse_not())
        if len(operands) == 1:
            return operands[0]

        def evaluate(row):
            result = True
            for operand in operands:
                value = operand(row)
                if value is False:
                    return False
                if value is None:
                    result = None
            return result

        return evaluate

    def parse_not(self):
        if not self.accept("word", "NOT"):
            return self.parse_predicate()
        operand = self.parse_not()

        def evaluate(row):
            value = operand(row)
            return None if value is None else not value

        return evaluate

    def parse_predicate(self):
        if self.accept("symbol", "("):
            result = self.parse_or()
            self.expect("symbol", ")")
            return result

        kind, token = self.peek()
        if kind != "identifier":
            raise RestrictionError(f"Syntax error: Unexpected {token!r}")
        self.position += 1
        name = token[1:-1]
        field = self.fields.get(name)
        if field is None:
            raise RestrictionError(f"Unrecognized name: {name}")
        self.columns.add(name)
        repeated = field.get("mode", "NULLABLE") == "REPEATED"
        type_ = None if repeated else RESTRICTION_TYPES.get(field["type"])
        # A collation such as `und:ci` compares without regard to case.
        key = str.casefold if field.get("collation") else (lambda value: value)

        if self.accept("word", "IS"):
            negated = self.accept("word", "NOT")
            self.expect("word", "NULL")
            return lambda row: (row[name] is None) != negated

        negated = self.accept("word", "NOT")
        if self.accept("word", "IN"):
            self.expect("symbol", "(")
            values = [key(self.parse_literal(name, type_))]
            while self.accept("symbol", ","):
                values.append(key(self.parse_literal(name, type_)))
            self.expect("symbol", ")")

            def evaluate_in(row):
                value = row[name]
                if value is None:
                    return None
                return any(key(value) == element for element in values) != negated

            return evaluate_in
        if negated:
            raise RestrictionError(f"Syntax error: Expected 'IN' but got {self.peek()[1]!r}")

        kind, token = self.peek()
        if kind == "symbol" and token in RESTRICTION_COMPARISONS:
            self.position += 1
            compare = RESTRICTION_COMPARISONS[token]
            literal = key(self.parse_literal(name, type_))
            return lambda row: None if row[name] is None else compare(key(row[name]), literal)

        if type_ != "BOOL":
            raise RestrictionError(f"The column {name} of the type {field['type']} is not a condition")
        return lambda row: row[name]

    def parse_literal(self, name, column_type):
        """The value of a literal, as `arrow_scalar` represents a value of the column."""
        kind, token = self.peek()
        self.position += 1
        if kind == "number":
            type_, value = "INT64", int(token)
        elif kind == "string":
            type_, value = "STRING", unescape_string_literal(token)
        elif kind == "word" and token.upper() in ("TRUE", "FALSE"):
            type_, value = "BOOL", token.upper() == "TRUE"
        elif kind == "word" and token.upper() == "CAST":
            self.expect("symbol", "(")
            text = self.parse_string()
            self.expect("word", "AS")
            self.expect("word", "FLOAT64")
            self.expect("symbol", ")")
            type_, value = "FLOAT64", float(text)
        elif kind == "word" and token.upper() in ("DATE", "DATETIME", "TIMESTAMP", "NUMERIC", "BIGNUMERIC"):
            type_ = token.upper()
            text = self.parse_string()
            try:
                if type_ == "DATE":
                    value = datetime.date.fromisoformat(text)
                elif type_ == "DATETIME":
                    value = datetime.datetime.fromisoformat(text)
                elif type_ == "TIMESTAMP":
                    # ClickHouse writes a time in UTC. The value of the column is in microseconds since the epoch.
                    if not text.endswith("+00"):
                        raise ValueError("the mock takes a timestamp in UTC only")
                    since_epoch = datetime.datetime.fromisoformat(text[:-3]) - datetime.datetime(1970, 1, 1)
                    value = since_epoch // datetime.timedelta(microseconds=1)
                else:
                    value = decimal.Decimal(text)
            except (ValueError, decimal.InvalidOperation) as error:
                raise RestrictionError(f"Invalid {type_} literal {text!r}: {error}")
        else:
            raise RestrictionError(f"Syntax error: Unexpected {token!r}")

        if type_ != column_type:
            raise RestrictionError(
                f"No matching signature for a comparison of the column {name} "
                f"({self.fields[name]['type']}) with a literal of the type {type_}"
            )
        return value

    def parse_string(self):
        kind, token = self.peek()
        if kind != "string":
            raise RestrictionError(f"Syntax error: Expected a string literal but got {token!r}")
        self.position += 1
        return unescape_string_literal(token)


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

    def set_collation(self, name, column, collation):
        """Gives a STRING column a collation: its comparisons in a row restriction disregard the case then."""
        with self.lock:
            # A copy: the schemas of the tables are shared with the definitions of the REST mock.
            schema = [dict(field) for field in self.tables[name]["schema"]]
            for field in schema:
                if field["name"] == column:
                    field["collation"] = collation
            self.tables[name]["schema"] = schema

    def check_token(self, context):
        metadata = dict(context.invocation_metadata())
        authorization = metadata.get("authorization", "")
        if not authorization.startswith("Bearer ") or authorization[len("Bearer "):] not in self.tokens:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "Request had invalid authentication credentials")
        return metadata

    def CreateReadSession(self, request, context):
        metadata = self.check_token(context)

        record = {
            "parent": request.parent,
            "table": request.read_session.table,
            "data_format": request.read_session.data_format,
            "selected_fields": list(request.read_session.read_options.selected_fields),
            "row_restriction": request.read_session.read_options.row_restriction,
            "max_stream_count": request.max_stream_count,
            "request_params": metadata.get("x-goog-request-params"),
            "user_project": metadata.get("x-goog-user-project"),
            # The number of rows that the row restriction is true for; set when the session is created.
            "matched_rows": None,
        }
        with self.lock:
            self.create_requests.append(record)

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

        # The row restriction may read any column of the table, not only the selected ones.
        table_rows = table["rows"]
        if request.read_session.read_options.row_restriction:
            try:
                restriction = RowRestriction(request.read_session.read_options.row_restriction, fields)
            except RestrictionError as error:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"request failed: Query error: {error}")
            table_rows = [
                row
                for row in table_rows
                if restriction.matches(
                    {
                        name: arrow_value(fields[positions[name]], row["f"][positions[name]]["v"])
                        for name in restriction.columns
                    }
                )
            ]

        schema = pa.schema([arrow_field(fields[positions[name]]) for name in selected])
        rows = [
            [arrow_value(fields[positions[name]], row["f"][positions[name]]["v"]) for name in selected]
            for row in table_rows
        ]
        with self.lock:
            record["matched_rows"] = len(rows)

        # An empty table has no streams. Otherwise the rows are dealt to the streams in turn; when the row
        # restriction is true for no row, there is still a stream, which returns nothing.
        stream_count = 0
        if table["rows"]:
            stream_count = max(1, min(len(rows), self.max_streams, request.max_stream_count or self.max_streams))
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
            # The estimates are of what is scanned, not of what the row restriction lets through.
            estimated_total_bytes_scanned=1000 * len(table["rows"]),
            estimated_row_count=len(table["rows"]),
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


def start_server(address="0.0.0.0:0", tls_key=None, tls_certificate=None):
    """Starts the mock on a free port, and on another one with TLS if a key and a certificate (in the PEM
    format, as bytes) are given. Returns the server, the mock, the port, and the port with TLS or None."""
    mock = BigQueryStorageMock()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=32))
    services.add_BigQueryReadServicer_to_server(mock, server)
    port = server.add_insecure_port(address)
    tls_port = None
    if tls_key and tls_certificate:
        tls_port = server.add_secure_port(
            address.rpartition(":")[0] + ":0", grpc.ssl_server_credentials([(tls_key, tls_certificate)])
        )
    server.start()
    return server, mock, port, tls_port


if __name__ == "__main__":
    # The arguments: the port, and the files of a key and a certificate for a second port with TLS.
    key = certificate = None
    if len(sys.argv) > 3:
        with open(sys.argv[2], "rb") as key_file, open(sys.argv[3], "rb") as certificate_file:
            key, certificate = key_file.read(), certificate_file.read()
    server, mock, port, tls_port = start_server(
        f"0.0.0.0:{sys.argv[1] if len(sys.argv) > 1 else 0}", key, certificate
    )
    print(f"Listening on the port {port}", flush=True)
    if tls_port:
        print(f"Listening with TLS on the port {tls_port}", flush=True)
    server.wait_for_termination()
