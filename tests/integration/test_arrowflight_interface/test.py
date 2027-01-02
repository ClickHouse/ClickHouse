# coding: utf-8

import grpc
import os
import pytest
import pyarrow as pa
import pyarrow.flight as flight
import random
import string

from helpers.cluster import ClickHouseCluster, get_docker_compose_path
from helpers.test_tools import TSV

from .flight_sql_client import FlightSQLClient

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
DOCKER_COMPOSE_PATH = get_docker_compose_path()

# Overrides the hostname checked by TLS, see certs/server-ext.cnf
SSL_HOST = "integration-tests.clickhouse.com"

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/flight_port.xml",
        "configs/enable_ssl.xml",
        "configs/named_collection.xml",
        "certs/server-cert.pem",
        "certs/server-key.pem",
        "certs/ca-cert.pem",
    ],
    user_configs=["configs/users.xml"],
)


def get_client(username="user1", password="qwe123"):
    with open(os.path.join(SCRIPT_DIR, "certs/ca-cert.pem"), "rb") as file:
        tls_root_certs = file.read()
    client = flight.FlightClient(
        f"grpc+tls://{node.ip_address}:8888",
        tls_root_certs=tls_root_certs,
        override_hostname=SSL_HOST,
    )
    token = client.authenticate_basic_token(username, password)
    options = flight.FlightCallOptions(headers=[token])
    return client, options


def get_sql_client(username, password):
    with open(os.path.join(SCRIPT_DIR, "certs/ca-cert.pem"), "rb") as file:
        tls_root_certs = file.read()
    return FlightSQLClient(
        host=node.ip_address,
        port=8888,
        tls_root_certs=tls_root_certs,
        override_hostname=SSL_HOST,
        username=username,
        password=password,
    )


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        node.wait_until_port_is_ready(8888, timeout=10)
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def cleanup_after_test():
    try:
        yield
    finally:
        node.query("DROP TABLE IF EXISTS mytable SYNC")


def test_doput():
    node.query(
        """
        CREATE TABLE mytable (
            id Int64,
            name String
        )
        ORDER BY id
        """
    )
    client, options = get_client()
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("name", pa.string()),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([1, 2, 3], type=pa.int64()),
            pa.array(["Alice", "Bob", "Charlie"], type=pa.string()),
        ],
        schema=schema,
    )
    descriptor = flight.FlightDescriptor.for_path("mytable")
    writer, _ = client.do_put(descriptor, schema, options)
    writer.write_batch(batch)
    writer.close()

    result = node.query("SELECT * FROM mytable")
    assert result == TSV([[1, 'Alice'], [2, 'Bob'], [3, 'Charlie']])


@pytest.mark.parametrize("table_name", ["function", "copy.target`name"])
def test_doput_quoted_target(table_name):
    quoted_name = "`" + table_name.replace("`", "\\`") + "`"
    client, options = get_client()
    batch = pa.record_batch([pa.array([42], type=pa.int64())], names=["id"])
    try:
        node.query(f"CREATE TABLE {quoted_name} (id Int64) ENGINE = Memory")
        descriptor = flight.FlightDescriptor.for_path(table_name)
        writer, _ = client.do_put(descriptor, batch.schema, options)
        writer.write_batch(batch)
        writer.close()
        assert node.query(f"SELECT id FROM {quoted_name}") == "42\n"
    finally:
        node.query(f"DROP TABLE IF EXISTS {quoted_name} SYNC")
        client.close()


def test_doput_nonexisting_table():
    client, options = get_client()
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("name", pa.string()),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([1, 2, 3], type=pa.int64()),
            pa.array(["Alice", "Bob", "Charlie"], type=pa.string()),
        ],
        schema=schema,
    )

    descriptor = flight.FlightDescriptor.for_path("nonexisting_table")

    try:
        writer, _ = client.do_put(descriptor, schema, options)
        writer.write_batch(batch)
        writer.close()
        assert False, "Expected error but query succeeded: insert into nonexisting table"
    except flight.FlightServerError as e:
        assert "Table default.nonexisting_table does not exist" in str(e)


def test_doput_cmd_insert():
    node.query(
        """
        CREATE TABLE mytable (
            id   Int64,
            name String
        ) ORDER BY id
    """
    )

    client, options = get_client()

    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("name", pa.string()),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([1, 2, 3], type=pa.int64()),
            pa.array(["Alice", "Bob", "Charlie"], type=pa.string()),
        ],
        schema=schema,
    )

    descriptor = flight.FlightDescriptor.for_command("INSERT INTO mytable FORMAT Arrow")
    writer, _ = client.do_put(descriptor, schema, options)
    writer.write_batch(batch)
    writer.close()

    result = node.query("SELECT * FROM mytable ORDER BY id")
    assert result == TSV([[1, 'Alice'], [2, 'Bob'], [3, 'Charlie']])


# INSERT queries with any format different from "Arrow" cannot be executed.
def test_doput_cmd_insert_invalid_format():
    node.query(
        """
        CREATE TABLE mytable (
            id   Int64,
            name String
        ) ORDER BY id
    """
    )

    client, options = get_client()

    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("name", pa.string()),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([1, 2, 3], type=pa.int64()),
            pa.array(["Alice", "Bob", "Charlie"], type=pa.string()),
        ],
        schema=schema,
    )

    descriptor = flight.FlightDescriptor.for_command("INSERT INTO mytable FORMAT JSON")

    try:
        writer, _ = client.do_put(descriptor, schema, options)
        writer.write_batch(batch)
        writer.close()
        assert False, "Expected to fail because of a wrong format but succeeded"
    except flight.FlightServerError as e:
        assert "Invalid format (JSON), only 'Arrow' format is supported" in str(e)


# INSERT queries without the FORMAT clause are considered invalid.
def test_doput_cmd_insert_no_format():
    node.query(
        """
        CREATE TABLE mytable (
            id   Int64,
            name String
        ) ORDER BY id
    """
    )

    client, options = get_client()

    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("name", pa.string()),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([1, 2, 3], type=pa.int64()),
            pa.array(["Alice", "Bob", "Charlie"], type=pa.string()),
        ],
        schema=schema,
    )

    descriptor = flight.FlightDescriptor.for_command("INSERT INTO mytable")

    try:
        writer, _ = client.do_put(descriptor, schema, options)
        writer.write_batch(batch)
        writer.close()
        assert False, "Expected to fail because of no format but succeeded"
    except flight.FlightServerError as e:
        assert "Syntax error" in str(e)


# INSERT SELECT queries can be executed via method doput.
def test_doput_cmd_insert_select():
    node.query(
        """
        CREATE TABLE mytable (
            id   Int64,
            name String DEFAULT 'unknown'
        ) ORDER BY id
    """
    )

    client, options = get_client()

    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("name", pa.string()),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([1, 2, 3], type=pa.int64()),
            pa.array(["Alice", "Bob", "Charlie"], type=pa.string()),
        ],
        schema=schema,
    )

    # While inserting we set only column 'id', and column 'name' is set by default to 'unknown'.
    descriptor = flight.FlightDescriptor.for_command(
        "INSERT INTO mytable (id) SELECT number FROM numbers(3)"
    )
    writer, _ = client.do_put(descriptor, schema, options)
    writer.write_batch(batch)
    writer.close()

    result = node.query("SELECT * FROM mytable ORDER BY id")
    assert result == TSV([[0, 'unknown'], [1, 'unknown'], [2, 'unknown']])


# It's allowed to read only some columns from arrow table while inserting.
def test_doput_cmd_insert_from_smaller_schema():
    node.query(
        """
        CREATE TABLE mytable (
            id   Int64,
            name String DEFAULT 'unknown'
        ) ORDER BY id
    """
    )

    client, options = get_client()

    # This arrow schema doesn't contain field 'name', so the 'name' column will be set by default to 'unknown'.
    schema = pa.schema(
        [
            ("id", pa.int64()),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([10, 20, 30], type=pa.int64()),
        ],
        schema=schema,
    )

    descriptor = flight.FlightDescriptor.for_command(
        "INSERT INTO mytable (id) FORMAT Arrow"
    )
    writer, _ = client.do_put(descriptor, schema, options)
    writer.write_batch(batch)
    writer.close()

    result = node.query("SELECT * FROM mytable ORDER BY id")
    assert result == TSV([[10, 'unknown'], [20, 'unknown'], [30, 'unknown']])


# It's allowed to read only some columns from arrow table while inserting.
def test_doput_cmd_insert_from_bigger_schema():
    node.query(
        """
        CREATE TABLE mytable (
            id   Int64,
        ) ORDER BY id
    """
    )

    client, options = get_client()

    # This arrow schema doesn't contain field 'name', so the 'name' column will be set by default to 'unknown'.
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("name", pa.string()),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([1, 2, 3], type=pa.int64()),
            pa.array(["Alice", "Bob", "Charlie"], type=pa.string()),
        ],
        schema=schema,
    )

    descriptor = flight.FlightDescriptor.for_command(
        "INSERT INTO mytable (id) FORMAT Arrow"
    )
    writer, _ = client.do_put(descriptor, schema, options)
    writer.write_batch(batch)
    writer.close()

    result = node.query("SELECT * FROM mytable ORDER BY id")
    assert result == TSV([1, 2, 3])


# Method doput allows SELECT queries, but doesn't return any results (i.e. it works like SELECT ... FORMAT NULL).
def test_doput_cmd_select():
    client, options = get_client()

    name = "".join(
        random.choice(string.ascii_uppercase + string.digits) for _ in range(4)
    )

    query = f"SELECT '{name}'"
    escaped_query = query.replace("'", "\\'")

    descriptor = flight.FlightDescriptor.for_command(query)
    writer, _ = client.do_put(descriptor, pa.schema([]), options)
    writer.close()

    node.query("SYSTEM FLUSH LOGS query_log")

    print(
        node.query(
            f"""
        SELECT * FROM system.query_log WHERE query = '{escaped_query}'
        """
        )
    )

    assert 2 == int(
        node.query(
            f"""
        SELECT count() FROM system.query_log WHERE query = '{escaped_query}'
        """
        )
    )


# Invalid queries are handled too.
def test_doput_invalid_query():
    client, options = get_client()
    descriptor = flight.FlightDescriptor.for_command("BAD QUERY")
    writer, _ = client.do_put(descriptor, pa.schema([]), options)
    try:
        writer.close()
        assert False, "Expected error but query succeeded"
    except flight.FlightServerError as e:
        assert "Syntax error: failed at position 1 (BAD): BAD QUERY" in str(e)


def test_doget():
    node.query("CREATE TABLE mytable (id Int64, name String) ORDER BY id")
    node.query("INSERT INTO mytable VALUES (10, 'abc'), (20, 'cde')")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_path("mytable")
    flight_info = client.get_flight_info(descriptor, options)
    assert len(flight_info.endpoints) == 1
    ticket = flight_info.endpoints[0].ticket

    reader = client.do_get(ticket, options)
    actual = reader.read_all()

    expected_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string(), nullable=False),
        ]
    )
    expected_ids = pa.chunked_array([pa.array([10, 20], type=pa.int64())])
    expected_names = pa.chunked_array([pa.array(["abc", "cde"], type=pa.string())])

    assert actual.schema == expected_schema
    assert actual.column("id").equals(expected_ids)
    assert actual.column("name").equals(expected_names)


def test_doget_nonexisting_table():
    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_path("nonexisting_table")

    try:
        client.get_flight_info(descriptor, options)
        assert False, "Expected error but query succeeded: select from nonexisting table"
    except flight.FlightServerError as e:
        assert "Unknown table expression identifier 'nonexisting_table'" in str(e)


def test_doget_cmd_select():
    node.query("CREATE TABLE mytable (id Int64, name String) ORDER BY id")
    node.query("INSERT INTO mytable VALUES (10, 'abc'), (20, 'cde')")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_command("SELECT * FROM mytable")
    flight_info = client.get_flight_info(descriptor, options)
    assert len(flight_info.endpoints) == 1
    ticket = flight_info.endpoints[0].ticket

    reader = client.do_get(ticket, options)
    actual = reader.read_all()

    expected_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string(), nullable=False),
        ]
    )
    expected_ids = pa.chunked_array([pa.array([10, 20], type=pa.int64())])
    expected_names = pa.chunked_array([pa.array(["abc", "cde"], type=pa.string())])

    assert actual.schema == expected_schema
    assert actual.column("id").equals(expected_ids)
    assert actual.column("name").equals(expected_names)


# Tickets can be either returned by method get_flight_info or built directly from a query,
# see flight.Ticket(b"SELECT * FROM mytable") in this test.
def test_doget_ticket_from_select():
    node.query("CREATE TABLE mytable (id Int64, name String) ORDER BY id")
    node.query("INSERT INTO mytable VALUES (10, 'abc'), (20, 'cde')")

    client, options = get_client()

    ticket = flight.Ticket(b"SELECT * FROM mytable")
    reader = client.do_get(ticket, options)
    actual = reader.read_all()

    expected_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string(), nullable=False),
        ]
    )
    expected_ids = pa.chunked_array([pa.array([10, 20], type=pa.int64())])
    expected_names = pa.chunked_array([pa.array(["abc", "cde"], type=pa.string())])

    assert actual.schema == expected_schema
    assert actual.column("id").equals(expected_ids)
    assert actual.column("name").equals(expected_names)


def test_doget_ticket_from_select_empty_result():
    client, options = get_client()

    reader = client.do_get(
        flight.Ticket(b"SELECT number FROM system.numbers LIMIT 0"), options
    )
    actual = reader.read_all()

    assert actual.schema == pa.schema([pa.field("number", pa.uint64(), nullable=False)])
    assert actual.num_rows == 0


# If a query outputs multiple chunks the method get_flight_info returns multiple tickets.
def test_doget_multiple_chunks():
    node.query("CREATE TABLE mytable (id Int64, name String) ORDER BY id")
    node.query("SYSTEM STOP MERGES mytable")
    node.query("INSERT INTO mytable VALUES (10, 'abc')")
    node.query("INSERT INTO mytable VALUES (20, 'cde')")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_command("SELECT * FROM mytable ORDER BY id")
    flight_info = client.get_flight_info(descriptor, options)
    assert len(flight_info.endpoints) == 2
    tickets = [endpoint.ticket for endpoint in flight_info.endpoints]

    readers = [client.do_get(ticket, options) for ticket in tickets]
    actual = [reader.read_all() for reader in readers]

    expected_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string(), nullable=False),
        ]
    )

    assert actual[0].schema == expected_schema
    assert actual[1].schema == expected_schema
    assert actual[0].column("id").equals(pa.chunked_array([pa.array([10], type=pa.int64())]))
    assert actual[1].column("id").equals(pa.chunked_array([pa.array([20], type=pa.int64())]))
    assert actual[0].column("name").equals(pa.chunked_array([pa.array(["abc"], type=pa.string())]))
    assert actual[1].column("name").equals(pa.chunked_array([pa.array(["cde"], type=pa.string())]))


# A result is split across several Arrow arrays only when it exceeds the 32-bit offsets of the
# String/Binary/List buffers, so a small one must arrive as a single chunk per column for every type.
def test_doget_single_chunk_per_column():
    node.query(
        """
        CREATE TABLE mytable (
            id Int64,
            s String,
            ns Nullable(String),
            lc LowCardinality(String),
            arr Array(String),
            m Map(String, String),
            t Tuple(String, String),
            fs FixedString(3)
        ) ORDER BY id
        """
    )
    node.query(
        """
        INSERT INTO mytable SELECT
            number, toString(number), if(number % 2, NULL, toString(number)), toString(number % 2),
            [toString(number)], map('k', toString(number)), (toString(number), 'x'), toFixedString('abc', 3)
        FROM numbers(4)
        """
    )

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_command("SELECT * FROM mytable ORDER BY id")
    flight_info = client.get_flight_info(descriptor, options)
    table = client.do_get(flight_info.endpoints[0].ticket, options).read_all()

    assert table.num_rows == 4
    for name, column in zip(table.schema.names, table.columns):
        assert column.num_chunks == 1, f"column {name} was split into {column.num_chunks} chunks"


# We don't support any formats different from "Arrow".
def test_doget_cmd_select_invalid_format():
    node.query("CREATE TABLE mytable (id Int64, name String) ORDER BY id")
    node.query("INSERT INTO mytable VALUES (10, 'abc'), (20, 'cde')")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_command("SELECT * FROM mytable FORMAT JSON")
    try:
        client.get_flight_info(descriptor, options)
        assert False, "Expected to fail because of a wrong format but succeeded"
    except flight.FlightServerError as e:
        assert "Invalid format, only 'Arrow' format is supported" in str(e)

    ticket = flight.Ticket(b"SELECT * FROM mytable FORMAT JSON")
    try:
        client.do_get(ticket, options)
        assert False, "Expected to fail because of a wrong format but succeeded"
    except flight.FlightServerError as e:
        assert "Invalid format, only 'Arrow' format is supported" in str(e)


def test_doget_cmd_select_arrow_format():
    node.query("CREATE TABLE mytable (id Int64, name String) ORDER BY id")
    node.query("INSERT INTO mytable VALUES (10, 'abc'), (20, 'cde')")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_command("SELECT * FROM mytable FORMAT Arrow")
    flight_info = client.get_flight_info(descriptor, options)
    assert len(flight_info.endpoints) == 1
    ticket = flight_info.endpoints[0].ticket

    reader = client.do_get(ticket, options)
    actual = reader.read_all()

    expected_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string(), nullable=False),
        ]
    )
    expected_ids = pa.chunked_array([pa.array([10, 20], type=pa.int64())])
    expected_names = pa.chunked_array([pa.array(["abc", "cde"], type=pa.string())])

    assert actual.schema == expected_schema
    assert actual.column("id").equals(expected_ids)
    assert actual.column("name").equals(expected_names)

    ticket = flight.Ticket(b"SELECT * FROM mytable")
    reader = client.do_get(ticket, options)
    actual = reader.read_all()

    assert actual.schema == expected_schema
    assert actual.column("id").equals(expected_ids)
    assert actual.column("name").equals(expected_names)


def test_doget_sparse_columns():
    node.query(
        "CREATE TABLE mytable (id UInt64, x UInt64, n Nullable(Int64), s Nullable(String), t Tuple(a UInt64, b String)) "
        "ENGINE = MergeTree ORDER BY id "
        "SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, nullable_serialization_version = 'allow_sparse'"
    )
    node.query(
        "INSERT INTO mytable SELECT number, if(number % 10 = 0, number, 0), if(number % 10 = 0, number, NULL), "
        "if(number % 10 = 0, toString(number), NULL), (if(number % 10 = 0, number, 0), if(number % 10 = 0, toString(number), '')) "
        "FROM numbers(100)"
    )
    assert node.query(
        "SELECT column, serialization_kind, subcolumns.serializations FROM system.parts_columns "
        "WHERE database = currentDatabase() AND table = 'mytable' AND active ORDER BY column"
    ) == TSV(
        [
            ["id", "Default", "[]"],
            ["n", "Sparse", "[]"],
            ["s", "Sparse", "['Sparse']"],
            ["t", "Default", "['Sparse','Sparse','Sparse']"],
            ["x", "Sparse", "[]"],
        ]
    )

    # No ORDER BY: sorting would materialize the sparse columns before they reach the Arrow Flight server.
    query = "SELECT id, x, n, s, s.null, s.size, t FROM mytable"
    client, options = get_client()
    raw = client.do_get(flight.Ticket(query.encode()), options).read_all()
    flight_info = client.get_flight_info(
        flight.FlightDescriptor.for_command(query), options
    )
    via_info = pa.concat_tables(
        [client.do_get(e.ticket, options).read_all() for e in flight_info.endpoints]
    )

    with open(os.path.join(SCRIPT_DIR, "certs/ca-cert.pem"), "rb") as file:
        tls_root_certs = file.read()
    sql_client = FlightSQLClient(
        host=node.ip_address,
        port=8888,
        tls_root_certs=tls_root_certs,
        override_hostname=SSL_HOST,
        username="user1",
        password="qwe123",
    )
    poll = sql_client.poll_flight_info(flight.FlightDescriptor.for_command(query))
    while poll.flight_descriptor is not None:
        poll = sql_client.poll_flight_info(poll.flight_descriptor)
    via_poll = pa.concat_tables(
        [sql_client.do_get(e.ticket).read_all() for e in poll.info.endpoints]
    )

    rows = range(100)
    expected = {
        "id": list(rows),
        "x": [i if i % 10 == 0 else 0 for i in rows],
        "n": [i if i % 10 == 0 else None for i in rows],
        "s": [str(i) if i % 10 == 0 else None for i in rows],
        "s.null": [0 if i % 10 == 0 else 1 for i in rows],
        "s.size": [len(str(i)) if i % 10 == 0 else None for i in rows],
        "t": [
            {"a": i if i % 10 == 0 else 0, "b": str(i) if i % 10 == 0 else ""}
            for i in rows
        ],
    }
    assert raw.sort_by("id").to_pydict() == expected
    assert via_info.sort_by("id").to_pydict() == expected
    assert via_poll.sort_by("id").to_pydict() == expected


# A type with no Arrow mapping (here `JSON`) is served as an opaque column holding one serialized value
# per row, per `output_format_arrow_unsupported_types` (`binary` by default), so that a `SELECT *` over a
# table carrying such a column still succeeds. The field carries the `clickhouse.opaque` extension name and
# the ClickHouse type name, so a client can tell it apart from a genuine binary column.
def test_doget_unsupported_type_as_opaque_column():
    node.query("CREATE TABLE mytable (id Int64, j JSON, plain String) ORDER BY id")
    node.query("""INSERT INTO mytable VALUES (10, '{"a":1}', 'hello')""")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_path("mytable")
    flight_info = client.get_flight_info(descriptor, options)
    ticket = flight_info.endpoints[0].ticket

    reader = client.do_get(ticket, options)
    actual = reader.read_all()

    assert actual.schema.field("id").metadata is None
    assert actual.schema.field("plain").type == pa.string()
    assert actual.schema.field("plain").metadata is None

    field = actual.schema.field("j")
    assert field.type == pa.binary()
    assert field.metadata[b"ARROW:extension:name"] == b"clickhouse.opaque"
    assert field.metadata[b"ARROW:extension:metadata"] == b"JSON"
    assert len(actual.column("j").to_pylist()[0]) > 0


# `text` serves the same column as the string a client can display.
def test_doget_unsupported_type_as_text_column():
    node.query("CREATE TABLE mytable (id Int64, j JSON) ORDER BY id")
    node.query("""INSERT INTO mytable VALUES (10, '{"a":1}')""")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_command(
        "SELECT j FROM mytable SETTINGS output_format_arrow_unsupported_types = 'text'"
    )
    flight_info = client.get_flight_info(descriptor, options)
    ticket = flight_info.endpoints[0].ticket

    reader = client.do_get(ticket, options)
    actual = reader.read_all()

    field = actual.schema.field("j")
    assert field.type == pa.string()
    assert field.metadata[b"ARROW:extension:name"] == b"clickhouse.opaque"
    assert field.metadata[b"ARROW:extension:metadata"] == b"JSON"
    assert actual.column("j").to_pylist() == ['{"a":1}']


# An opaque type nested in a container is tagged on its own child field, so a client can recognize it
# wherever it appears rather than only at the top level.
def test_doget_nested_unsupported_type_is_tagged():
    node.query("CREATE TABLE mytable (id Int64, a Array(JSON), t Tuple(j JSON)) ORDER BY id")
    node.query("""INSERT INTO mytable VALUES (10, ['{"a":1}'], tuple('{"b":2}'))""")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_path("mytable")
    flight_info = client.get_flight_info(descriptor, options)
    ticket = flight_info.endpoints[0].ticket

    reader = client.do_get(ticket, options)
    schema = reader.read_all().schema

    for child in [schema.field("a").type.field(0), schema.field("t").type.field(0)]:
        assert child.type == pa.binary()
        assert child.metadata[b"ARROW:extension:name"] == b"clickhouse.opaque"
        assert child.metadata[b"ARROW:extension:metadata"] == b"JSON"


# A map key can be an opaque type too (`DataTypeMap::isValidKeyType` allows it), so it carries the tag on its
# own field rather than only the value.
def test_doget_unsupported_map_key_is_tagged():
    node.query("CREATE TABLE mytable (id Int64, m Map(JSON, UInt8)) ORDER BY id")
    node.query("""INSERT INTO mytable VALUES (10, map('{"a":1}', 7))""")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_path("mytable")
    flight_info = client.get_flight_info(descriptor, options)
    ticket = flight_info.endpoints[0].ticket

    reader = client.do_get(ticket, options)
    entries = reader.read_all().schema.field("m").type.field(0).type

    key, value = entries.field(0), entries.field(1)
    assert key.name == "key" and not key.nullable
    assert key.type == pa.binary()
    assert key.metadata[b"ARROW:extension:name"] == b"clickhouse.opaque"
    assert key.metadata[b"ARROW:extension:metadata"] == b"JSON"
    assert value.type == pa.uint8()
    assert value.metadata is None


# `serializeText` of an aggregate state writes its raw state bytes, which are not valid UTF-8, so the column
# stays Arrow `binary` even in `text` mode rather than being advertised as a string.
#
# That decision reads the column's declared type, so it cannot reach the same state held in a `Dynamic`: the
# Arrow schema is fixed before any value is seen and `Dynamic` says nothing about what its rows hold. Such a
# state is therefore lossy in `text` mode and whole in `binary`.
def test_doget_aggregate_state_is_binary_in_text_mode():
    node.query(
        "CREATE TABLE mytable (id Int64, s AggregateFunction(sum, UInt64), n Dynamic) ORDER BY id"
    )
    node.query("INSERT INTO mytable SELECT 10, sumState(toUInt64(128)), sumState(toUInt64(128))")

    client, options = get_client()

    def fetch(mode):
        descriptor = flight.FlightDescriptor.for_command(
            f"SELECT s, n FROM mytable SETTINGS output_format_arrow_unsupported_types = '{mode}'"
        )
        flight_info = client.get_flight_info(descriptor, options)
        return client.do_get(flight_info.endpoints[0].ticket, options).read_all()

    as_text = fetch("text")
    field = as_text.schema.field("s")
    assert field.type == pa.binary()
    assert field.metadata[b"ARROW:extension:name"] == b"clickhouse.opaque"
    # The high bit of the leading byte is what makes this payload invalid UTF-8.
    assert as_text.column("s").to_pylist() == [b"\x80\x00\x00\x00\x00\x00\x00\x00"]

    # Carried by a `Dynamic` the same state lands in `utf8`, so its leading byte becomes U+FFFD.
    assert as_text.schema.field("n").type == pa.string()
    assert as_text.column("n").to_pylist() == ["\ufffd" + "\x00" * 7]

    as_binary = fetch("binary")
    assert as_binary.column("s").to_pylist() == [b"\x80\x00\x00\x00\x00\x00\x00\x00"]
    assert as_binary.schema.field("n").type == pa.binary()
    assert b"\x80\x00\x00\x00\x00\x00\x00\x00" in as_binary.column("n").to_pylist()[0]


# A type whose text form can carry arbitrary bytes still has to fit an Arrow `utf8` column, which the
# specification requires to hold valid UTF-8. Arrow Flight pins `output_format_arrow_string_as_string`, so
# `text` here always means `utf8` and there is no byte-exact variant of it to fall back to: the invalid
# sequence is replaced by U+FFFD. `binary` mode is the byte-exact one and keeps the original byte.
def test_doget_text_mode_replaces_invalid_utf8():
    node.query("CREATE TABLE mytable (id Int64, d Dynamic) ORDER BY id")
    node.query("INSERT INTO mytable SELECT 10, unhex('FF')::Dynamic")

    client, options = get_client()

    def fetch(mode):
        descriptor = flight.FlightDescriptor.for_command(
            f"SELECT d FROM mytable SETTINGS output_format_arrow_unsupported_types = '{mode}'"
        )
        flight_info = client.get_flight_info(descriptor, options)
        return client.do_get(flight_info.endpoints[0].ticket, options).read_all()

    as_text = fetch("text")
    assert as_text.schema.field("d").type == pa.string()
    assert as_text.column("d").to_pylist() == ["\ufffd"]

    as_binary = fetch("binary")
    assert as_binary.schema.field("d").type == pa.binary()
    assert b"\xff" in as_binary.column("d").to_pylist()[0]


# `throw` rejects the query rather than inventing a representation, and says both which column was at fault
# and how to accept it. A container child carries an Arrow field name fixed by the format - `item` for a
# list, `key`/`value` for a map - which says nothing about where the offending type came from, so quoting it
# would leave the user of a `SELECT *` guessing. A tuple element is qualified, matching how the values are
# named while being written. The hint is worded exactly as the native Arrow IPC writer words it.
def test_doget_throw_mode_names_the_query_column():
    node.query(
        "CREATE TABLE mytable (id Int64, plain Array(JSON), nested Tuple(j JSON)) ORDER BY id"
    )
    node.query("""INSERT INTO mytable VALUES (10, ['{"a":1}'], tuple('{"b":2}'))""")

    client, options = get_client()

    def rejected(column):
        descriptor = flight.FlightDescriptor.for_command(
            f"SELECT {column} FROM mytable SETTINGS output_format_arrow_unsupported_types = 'throw'"
        )
        with pytest.raises(flight.FlightServerError) as caught:
            client.get_flight_info(descriptor, options)
        return str(caught.value)

    hint = (
        "Set output_format_arrow_unsupported_types to 'text' or 'binary' to write it as an opaque column"
    )
    for column, expected in [("plain", "column 'plain'"), ("nested", "column 'nested.j'")]:
        message = rejected(column)
        assert expected in message, message
        assert hint in message, message


# The opaque payload is produced by the query's own format settings, so a setting that changes how a value
# serializes is honored and the bytes are the ones `FORMAT Arrow` would write for the same query. Here
# `output_format_binary_write_json_as_string` turns the binary encoding of `JSON` into a length-prefixed
# string, the same encoding `RowBinary` uses.
def test_doget_unsupported_type_honors_format_settings():
    node.query("CREATE TABLE mytable (id Int64, j JSON) ORDER BY id")
    node.query("""INSERT INTO mytable VALUES (10, '{"a":1}')""")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_command(
        "SELECT j FROM mytable SETTINGS output_format_binary_write_json_as_string = 1"
    )
    flight_info = client.get_flight_info(descriptor, options)
    ticket = flight_info.endpoints[0].ticket

    reader = client.do_get(ticket, options)
    actual = reader.read_all()

    assert actual.column("j").to_pylist() == [b'\x07{"a":1}']


# Invalid queries are handled too.
def test_doget_invalid_query():
    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_command("BAD QUERY")
    try:
        client.get_flight_info(descriptor, options)
        assert False, "Expected error but query succeeded"
    except flight.FlightServerError as e:
        assert "Syntax error: failed at position 1 (BAD): BAD QUERY" in str(e)

    ticket = flight.Ticket(b"BAD QUERY")
    try:
        client.do_get(ticket, options)
        assert False, "Expected error but query succeeded"
    except flight.FlightServerError as e:
        assert "Syntax error: failed at position 1 (BAD): BAD QUERY" in str(e)


# Method doget doesn't work with INSERT queries.
def test_doget_invalid_query_insert():
    node.query("CREATE TABLE mytable (id Int64, name String) ORDER BY id")

    client, options = get_client()

    descriptor = flight.FlightDescriptor.for_command("INSERT INTO mytable FORMAT Arrow")
    try:
        client.get_flight_info(descriptor, options)
        assert False, "Expected error but query succeeded"
    except pa.lib.ArrowInvalid as e:
        assert "Query doesn't allow pulling data, use method doPut() with this kind of query" in str(e)

    ticket = flight.Ticket(b"INSERT INTO mytable FORMAT Arrow")
    try:
        client.do_get(ticket, options)
        assert False, "Expected error but query succeeded"
    except pa.lib.ArrowInvalid as e:
        assert "Query doesn't allow pulling data, use method doPut() with this kind of query" in str(e)


def test_invalid_user():
    client = flight.FlightClient(
        f"grpc+tls://{node.ip_address}:8888", disable_server_verification=True
    )
    try:
        token = client.authenticate_basic_token(b"invalid", b"password")
        options = flight.FlightCallOptions(headers=[token])
        ticket = flight.Ticket(b"SELECT * FROM mytable")
        client.do_get(ticket, options)
        assert False, "Expected authentication failure (login and password are not correct) but succeeded"
    except flight.FlightUnauthenticatedError as e:
        assert (
            "Authentication failed: password is incorrect, or there is no user with such name"
            in str(e)
        )


def test_table_function():
    node.query(
        """
        CREATE TABLE mytable (
            id Int64,
            name String
        )
        ENGINE=MergeTree
        ORDER BY id
        """
    )

    node.query("INSERT INTO mytable VALUES (1, 'a'), (2, 'b')")

    assert node.query(
        "SELECT * FROM arrowFlight(flight1, dataset = 'mytable') ORDER BY id"
    ) == TSV([[1, "a"], [2, "b"]])

    node.query(
        "INSERT INTO FUNCTION arrowFlight(flight1, dataset = 'mytable') VALUES (3, 'c')"
    )

    assert node.query(
        "SELECT * FROM arrowFlight(flight1, dataset = 'mytable') ORDER BY id"
    ) == TSV([[1, "a"], [2, "b"], [3, "c"]])


def test_ticket_and_poll_descriptor_not_usable_by_other_user():
    node.query("CREATE TABLE mytable (id Int64) ORDER BY id")
    node.query("INSERT INTO mytable VALUES (10), (20)")
    node.query("CREATE USER OR REPLACE flight_other IDENTIFIED BY 'p2'")
    try:
        query = "SELECT id FROM mytable ORDER BY id"
        client, options = get_client()
        other, other_options = get_client("flight_other", "p2")

        # The other user cannot read the table itself.
        with pytest.raises(flight.FlightServerError, match="ACCESS_DENIED"):
            other.do_get(flight.Ticket(query.encode()), other_options).read_all()

        ticket = client.get_flight_info(
            flight.FlightDescriptor.for_command(query), options
        ).endpoints[0].ticket
        with pytest.raises(pa.lib.ArrowKeyError, match="Ticket .* not found"):
            other.do_get(ticket, other_options).read_all()
        # The owner can use its ticket from another connection.
        new_client, new_options = get_client()
        assert new_client.do_get(ticket, new_options).read_all().column(
            "id"
        ).to_pylist() == [10, 20]

        owner_sql = get_sql_client("user1", "qwe123")
        poll = owner_sql.poll_flight_info(flight.FlightDescriptor.for_command(query))
        descriptor = poll.flight_descriptor
        with pytest.raises(grpc.RpcError) as error:
            get_sql_client("flight_other", "p2").poll_flight_info(descriptor)
        assert error.value.code() == grpc.StatusCode.NOT_FOUND
        with pytest.raises(pa.lib.ArrowKeyError, match="Poll descriptor .* not found"):
            other.get_schema(descriptor, other_options)
        assert new_client.get_schema(descriptor, new_options).schema.names == ["id"]

        while poll.flight_descriptor is not None:
            poll = owner_sql.poll_flight_info(poll.flight_descriptor)
        rows = pa.concat_tables(
            [owner_sql.do_get(e.ticket).read_all() for e in poll.info.endpoints]
        )
        assert rows.column("id").to_pylist() == [10, 20]
    finally:
        node.query("DROP USER IF EXISTS flight_other")


def test_ticket_of_dropped_user_not_usable_by_recreated_user():
    node.query("CREATE TABLE mytable (id Int64) ORDER BY id")
    node.query("INSERT INTO mytable VALUES (10), (20)")
    node.query("CREATE USER OR REPLACE flight_dropped IDENTIFIED BY 'p1'")
    node.query("GRANT SELECT ON mytable TO flight_dropped")
    try:
        client, options = get_client("flight_dropped", "p1")
        ticket = client.get_flight_info(
            flight.FlightDescriptor.for_command("SELECT id FROM mytable ORDER BY id"),
            options,
        ).endpoints[0].ticket
        assert client.do_get(ticket, options).read_all().column(
            "id"
        ).to_pylist() == [10, 20]

        node.query("DROP USER flight_dropped")
        node.query("CREATE USER flight_dropped IDENTIFIED BY 'p2'")
        new_client, new_options = get_client("flight_dropped", "p2")
        with pytest.raises(pa.lib.ArrowKeyError, match="Ticket .* not found"):
            new_client.do_get(ticket, new_options).read_all()
    finally:
        node.query("DROP USER IF EXISTS flight_dropped")


def test_ticket_and_poll_descriptor_not_usable_with_narrower_grants():
    node.query("CREATE TABLE mytable (id Int64) ORDER BY id")
    node.query("INSERT INTO mytable VALUES (10), (20)")
    node.query("CREATE TABLE other_table (id Int64) ORDER BY id")
    node.query(
        "CREATE USER OR REPLACE flight_limited IDENTIFIED WITH plaintext_password BY 'full', "
        "plaintext_password BY 'limited' GRANTS (SELECT ON default.other_table), "
        "plaintext_password BY 'limited_same' GRANTS (SELECT ON default.other_table), "
        "plaintext_password BY 'limited_other' GRANTS (SELECT ON default.mytable)"
    )
    node.query("GRANT SELECT ON default.mytable TO flight_limited")
    node.query("GRANT SELECT ON default.other_table TO flight_limited")
    try:
        query = "SELECT id FROM mytable ORDER BY id"
        full, full_options = get_client("flight_limited", "full")
        limited, limited_options = get_client("flight_limited", "limited")

        # The password limited by GRANTS cannot read the table itself.
        with pytest.raises(flight.FlightServerError, match="ACCESS_DENIED"):
            limited.do_get(flight.Ticket(query.encode()), limited_options).read_all()

        ticket = full.get_flight_info(
            flight.FlightDescriptor.for_command(query), full_options
        ).endpoints[0].ticket
        with pytest.raises(pa.lib.ArrowKeyError, match="Ticket .* not found"):
            limited.do_get(ticket, limited_options).read_all()
        assert full.do_get(ticket, full_options).read_all().column(
            "id"
        ).to_pylist() == [10, 20]

        full_sql = get_sql_client("flight_limited", "full")
        poll = full_sql.poll_flight_info(flight.FlightDescriptor.for_command(query))
        descriptor = poll.flight_descriptor
        with pytest.raises(grpc.RpcError) as error:
            get_sql_client("flight_limited", "limited").poll_flight_info(descriptor)
        assert error.value.code() == grpc.StatusCode.NOT_FOUND
        with pytest.raises(pa.lib.ArrowKeyError, match="Poll descriptor .* not found"):
            limited.get_schema(descriptor, limited_options)
        assert full.get_schema(descriptor, full_options).schema.names == ["id"]
        while poll.flight_descriptor is not None:
            poll = full_sql.poll_flight_info(poll.flight_descriptor)

        # The limited password can use its own ticket, and so can another password with the same GRANTS clause.
        own = limited.get_flight_info(
            flight.FlightDescriptor.for_command("SELECT count() AS c FROM other_table"),
            limited_options,
        ).endpoints[0].ticket
        assert limited.do_get(own, limited_options).read_all().column(
            "c"
        ).to_pylist() == [0]
        same, same_options = get_client("flight_limited", "limited_same")
        assert same.do_get(own, same_options).read_all().column("c").to_pylist() == [0]
        # A password with another GRANTS clause cannot.
        other, other_options = get_client("flight_limited", "limited_other")
        with pytest.raises(pa.lib.ArrowKeyError, match="Ticket .* not found"):
            other.do_get(own, other_options).read_all()
    finally:
        node.query("DROP USER IF EXISTS flight_limited")
        node.query("DROP TABLE IF EXISTS other_table SYNC")


def test_table_function_enum_check():
    node.query("CREATE TABLE mytable (x Int8) ENGINE = MergeTree ORDER BY x")
    node.query("INSERT INTO mytable VALUES (5), (7)")
    node.query(
        "CREATE TABLE enum_flight (x Enum8('a' = 5, 'b' = 6)) ENGINE = ArrowFlight(flight1, dataset = 'mytable')"
    )
    try:
        assert "UNKNOWN_ELEMENT_OF_ENUM" in node.query_and_get_error(
            "SELECT CAST(x, 'Int8') FROM enum_flight"
        )
        assert node.query(
            "SELECT CAST(x, 'Int8') AS v FROM enum_flight ORDER BY v",
            settings={"check_conversion_from_numbers_to_enum": 0},
        ) == TSV([[5], [7]])
    finally:
        node.query("DROP TABLE enum_flight")
