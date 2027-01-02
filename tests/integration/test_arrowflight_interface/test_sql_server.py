# coding: utf-8

import base64
import os
import pytest
import pyarrow as pa
import pyarrow.flight as flight
import random
import string
from google.protobuf import any_pb2
from .flight_sql_client import (
    FlightSQLClient,
    flight_descriptor,
    ActionCreatePreparedStatementRequest,
    CommandStatementUpdate,
    DoPutUpdateResult,
    CancelStatus,
    SetSessionOptionsResult,
    CommandStatementQuery,
    CommandStatementIngest,
    CommandGetSqlInfo,
)


from helpers.cluster import ClickHouseCluster, get_docker_compose_path


SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
DOCKER_COMPOSE_PATH = get_docker_compose_path()

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/flight_port.xml",
        "configs/display_secrets.xml",
    ],
)

session_id = ''.join(random.choices(string.ascii_letters + string.digits, k=16))

def get_client(session_id_override=None):
    return FlightSQLClient(
        host=node.ip_address,
        port=8888,
        insecure=True,
        disable_server_verification=True,
        metadata={'x-clickhouse-session-id': session_id_override or session_id},
        features={'metadata-reflection': 'true'}, # makes the client emit metadata retrieval commands upon connection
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
        node.query("DROP TABLE IF EXISTS mytable, map_test, large_test, bulk_test SYNC")


def test_select():
    client = get_client()
    flight_info = client.execute("SELECT 1, 'hello', 3.14")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()
    tsv_output = table.to_pandas().to_csv(sep='\t', index=False, header=False)

    assert tsv_output == "1\thello\t3.14\n"

def test_create_table_and_insert():
    client = get_client()

    # Create table
    client.execute_update("CREATE TABLE mytable (id UInt32, name String, value Float64) ENGINE = Memory")

    # Insert data
    client.execute_update("INSERT INTO mytable VALUES (1, 'test', 42.5), (2, 'hello', 3.14)")

    # Query and verify
    flight_info = client.execute("SELECT * FROM mytable ORDER BY id")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    pandas_df = table.to_pandas()
    tsv_output = pandas_df.to_csv(sep='\t', index=False, header=False)

    expected = "1\ttest\t42.5\n2\thello\t3.14\n"
    assert tsv_output == expected


def test_map_data_type():
    client = get_client()

    # Test Map data type handling
    client.execute_update("CREATE TABLE map_test (id UInt32, data Map(String, UInt64)) ENGINE = Memory")
    client.execute_update("INSERT INTO map_test VALUES (1, {'key1': 100, 'key2': 200})")

    flight_info = client.execute("SELECT * FROM map_test")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    # Verify we can read the map data without errors
    assert table.num_rows == 1
    assert table.num_columns == 2

    # Check that the map column has the correct Arrow type
    map_column = table.column(1)
    assert isinstance(map_column.type, pa.MapType)


def test_error_handling():
    client = get_client()

    # Test invalid SQL
    with pytest.raises(flight.FlightServerError):
        client.execute("INVALID SQL SYNTAX")

    # Test querying non-existent table
    with pytest.raises(flight.FlightServerError):
        client.execute("SELECT * FROM non_existent_table")


def test_large_result_set():
    client = get_client()

    # Create table with many rows to test streaming
    client.execute_update("CREATE TABLE large_test (id UInt32, value String) ENGINE = Memory")
    client.execute_update("INSERT INTO large_test SELECT number, toString(number) FROM numbers(10000)")

    flight_info = client.execute("SELECT COUNT(*) FROM large_test")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    count_value = table.column(0)[0].as_py()
    assert count_value == 10000


def test_streaming_insert():
    """
    Test bulk data insertion via Arrow Flight SQL.

    Note: This test uses a workaround due to Arrow Flight SQL version limitations.
    Arrow Flight SQL v11 lacks bulk ingestion functionality (CommandStatementIngest),
    which was introduced in v12. ClickHouse supports a non-standard approach using
    CommandStatementUpdate, but this is not supported by the flightsql-dbapi module.

    This implementation uses a mix of the underlying Flight API with the Flight SQL
    protobuf definitions. When upgrading to Arrow Flight SQL v12+, this test should
    be replaced with the standard CommandStatementIngest approach.
    """
    client = get_client()

    client.execute_update("CREATE TABLE bulk_test (id UInt32, str String) ENGINE = Memory")

    cmd = CommandStatementUpdate(query="INSERT INTO bulk_test FORMAT Arrow")
    descriptor = flight_descriptor(cmd)
    schema = pa.schema([
        ("id", pa.uint32()),
        ("str", pa.string()),
    ])

    writer, reader = client.client.do_put(descriptor, schema, client._flight_call_options())

    for n in range(1000):
        batch = pa.record_batch([
            pa.array([n*1, n*2, n*3, n*4, n*5, n*6, n*7], type=pa.uint32()),
            pa.array([str(n*1), str(n*2), str(n*3), str(n*4), str(n*5), str(n*6), str(n*7)], type=pa.string()),
        ], schema=schema)
        writer.write_batch(batch)

    writer.done_writing()

    result = reader.read()

    assert result is not None
    update_result = DoPutUpdateResult()
    update_result.ParseFromString(result.to_pybytes())
    assert update_result.record_count == 7000


#
# Flight SQL Metadata Commands
#

def test_get_sql_info():
    """CommandGetSqlInfo returns server metadata."""
    client = get_client()
    flight_info = client.get_sql_info()
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    # Should have info_name (uint32) and value (dense_union) columns
    assert table.num_columns == 2
    assert table.column_names == ["info_name", "value"]
    assert table.num_rows > 0

    # Convert to dict for easier assertions
    info = {}
    for i in range(table.num_rows):
        info[table.column("info_name")[i].as_py()] = table.column("value")[i].as_py()

    # FLIGHT_SQL_SERVER_NAME = 0
    assert info[0] == "ClickHouse"
    # FLIGHT_SQL_SERVER_READ_ONLY = 3
    assert info[3] == False
    # FLIGHT_SQL_SERVER_SQL = 4
    assert info[4] == True
    # FLIGHT_SQL_SERVER_SUBSTRAIT = 5
    assert info[5] == False
    # FLIGHT_SQL_SERVER_CANCEL = 9
    assert info[9] == True


def test_get_sql_info_filtered():
    """CommandGetSqlInfo with specific info IDs returns only requested items."""
    client = get_client()
    # Request only FLIGHT_SQL_SERVER_NAME (0) and FLIGHT_SQL_SERVER_VERSION (1)
    flight_info = client.get_sql_info(info_ids=[0, 1])
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 2


def test_get_catalogs():
    """CommandGetCatalogs returns empty result (ClickHouse has no catalogs)."""
    client = get_client()
    flight_info = client.get_catalogs()
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 0
    assert "catalog_name" in table.column_names


def test_get_db_schemas():
    """CommandGetDbSchemas returns database list."""
    client = get_client()
    flight_info = client.get_db_schemas()
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    schemas = [table.column("db_schema_name")[i].as_py() for i in range(table.num_rows)]
    assert "default" in schemas
    assert "system" in schemas


def test_get_db_schemas_with_filter():
    """CommandGetDbSchemas with filter pattern."""
    client = get_client()
    flight_info = client.get_db_schemas(db_schema_filter_pattern="def%")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    schemas = [table.column("db_schema_name")[i].as_py() for i in range(table.num_rows)]
    assert "default" in schemas
    assert "system" not in schemas


def test_get_tables():
    """CommandGetTables returns table list."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32) ENGINE = Memory")

    flight_info = client.get_tables(
        db_schema_filter_pattern="default",
        table_name_filter_pattern="mytable"
    )
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 1
    assert table.column("table_name")[0].as_py() == "mytable"


def test_get_tables_with_schema():
    """CommandGetTables with include_schema=True returns Arrow schema bytes."""
    client = get_client()
    client.execute_update(
        "CREATE TABLE mytable (id UInt32, name String, value Float64) ENGINE = Memory"
    )

    flight_info = client.get_tables(
        db_schema_filter_pattern="default",
        table_name_filter_pattern="mytable",
        include_schema=True
    )
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 1
    assert "table_schema" in table.column_names
    # table_schema column should contain serialized Arrow schema bytes
    schema_bytes = table.column("table_schema")[0].as_py()
    assert len(schema_bytes) > 0


def test_get_table_types():
    """CommandGetTableTypes returns engine types."""
    client = get_client()
    flight_info = client.get_table_types()
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    types = [table.column("table_type")[i].as_py() for i in range(table.num_rows)]
    assert "REMOTE TABLE" in types
    assert "VIEW" in types
    assert "UNKNOWN TABLE TYPE" not in types, \
        "Some engine(s) in system.table_engines are not mapped in engine_to_type (commandSelector.cpp)"


def test_get_primary_keys():
    """CommandGetPrimaryKeys returns primary key columns."""
    client = get_client()
    client.execute_update(
        "CREATE TABLE mytable (id UInt32, name String, value Float64) ENGINE = MergeTree ORDER BY (id, name)"
    )

    flight_info = client.get_primary_keys(table="mytable", db_schema="default")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 2
    columns = [table.column("column_name")[i].as_py() for i in range(table.num_rows)]
    assert columns == ["id", "name"]
    # key_seq should be 1-based sequential
    seqs = [table.column("key_seq")[i].as_py() for i in range(table.num_rows)]
    assert seqs == [1, 2]


#
# DoAction Tests
#

def test_set_session_options():
    """SetSessionOptions sets ClickHouse settings."""
    client = get_client()
    result = client.set_session_options({"max_threads": "4"})
    assert len(result.errors) == 0


def test_set_session_options_invalid_setting():
    """SetSessionOptions with unknown setting returns INVALID_NAME error."""
    client = get_client()
    result = client.set_session_options({"nonexistent_setting_xyz": "value"})
    assert "nonexistent_setting_xyz" in result.errors
    assert result.errors["nonexistent_setting_xyz"].value == SetSessionOptionsResult.INVALID_NAME


def test_get_session_options():
    """GetSessionOptions returns current settings."""
    client = get_client()
    result = client.get_session_options()
    assert "max_threads" in result.session_options
    assert result.session_options["max_threads"].string_value != ""


def test_close_session_without_named_session():
    """CloseSession succeeds as a no-op when no named session is used."""
    client = flight.FlightClient(f"grpc://{node.ip_address}:8888")
    token = client.authenticate_basic_token(b"default", b"")
    options = flight.FlightCallOptions(headers=[token])
    results = list(client.do_action(flight.Action("CloseSession", b""), options))
    assert len(results) == 1
    # CloseSessionResult{status=CLOSED} serializes as field 1 varint 1.
    assert results[0].body.to_pybytes() == b"\x08\x01"


def test_close_session_closes_named_session():
    """CloseSession tears down named-session state, not only prepared statements."""
    close_session_id = "close_session_" + "".join(random.choices(string.ascii_letters, k=8))
    client = FlightSQLClient(
        host=node.ip_address,
        port=8888,
        insecure=True,
        disable_server_verification=True,
        metadata={"x-clickhouse-session-id": close_session_id},
        features={"metadata-reflection": "true"},
    )
    default_threads = _query_setting(client, "max_threads")
    new_threads = "7" if default_threads != "7" else "5"
    result = client.set_session_options({"max_threads": new_threads})
    assert len(result.errors) == 0
    assert _query_setting(client, "max_threads") == new_threads
    client.execute_update(
        "CREATE TEMPORARY TABLE close_session_tmp (id UInt8) ENGINE = Memory"
    )
    stmt = client.prepare("SELECT 1")
    assert client.close_session() == b"\x08\x01"
    with pytest.raises(pa.lib.ArrowKeyError, match="Prepared statement handle not found"):
        client.execute(stmt)

    # The same session id must start a fresh named session (settings and temp tables gone).
    client2 = FlightSQLClient(
        host=node.ip_address,
        port=8888,
        insecure=True,
        disable_server_verification=True,
        metadata={"x-clickhouse-session-id": close_session_id},
        features={"metadata-reflection": "true"},
    )
    assert _query_setting(client2, "max_threads") == default_threads
    flight_info = client2.execute(
        "SELECT count() FROM system.tables WHERE name = 'close_session_tmp' AND is_temporary"
    )
    reader = client2.do_get(flight_info.endpoints[0].ticket)
    assert reader.read_all().column(0)[0].as_py() == 0


def test_close_session_not_closable_when_disabled():
    """CloseSession returns NOT_CLOSEABLE when enable_arrow_close_session is false."""
    config_path = "/etc/clickhouse-server/config.d/disable_arrow_close_session.xml"
    node.replace_config(
        config_path,
        "<clickhouse><enable_arrow_close_session>false</enable_arrow_close_session></clickhouse>",
    )
    try:
        node.query("SYSTEM RELOAD CONFIG")
        close_session_id = "close_session_disabled_" + "".join(
            random.choices(string.ascii_letters, k=8)
        )
        client = FlightSQLClient(
            host=node.ip_address,
            port=8888,
            insecure=True,
            disable_server_verification=True,
            metadata={"x-clickhouse-session-id": close_session_id},
            features={"metadata-reflection": "true"},
        )
        default_threads = _query_setting(client, "max_threads")
        new_threads = "7" if default_threads != "7" else "5"
        result = client.set_session_options({"max_threads": new_threads})
        assert len(result.errors) == 0
        # CloseSessionResult{status=NOT_CLOSEABLE} serializes as field 1 varint 3.
        # Varint 2 is CLOSING.
        assert client.close_session() == b"\x08\x03"
        assert _query_setting(client, "max_threads") == new_threads
    finally:
        node.exec_in_container(["rm", "-f", config_path])
        node.query("SYSTEM RELOAD CONFIG")


def _query_setting(client, name):
    """Read the current value of a setting via SQL query."""
    flight_info = client.execute(f"SELECT value FROM system.settings WHERE name = '{name}'")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()
    return table.column(0)[0].as_py()


def test_set_session_options_persistence():
    """SetSessionOptions changes persist and are visible in subsequent queries."""
    client = get_client()

    # Reset max_threads to default first (previous tests may have modified it)
    result = client.set_session_options({"max_threads": None})
    assert len(result.errors) == 0

    # Read the default value
    default_value = _query_setting(client, "max_threads")

    # Pick a value that differs from the default
    new_value = "7" if default_value != "7" else "5"

    # Set the setting via SetSessionOptions
    result = client.set_session_options({"max_threads": new_value})
    assert len(result.errors) == 0

    # Verify the setting persists via SQL query
    assert _query_setting(client, "max_threads") == new_value

    # Verify via GetSessionOptions as well
    options = client.get_session_options()
    assert options.session_options["max_threads"].string_value == new_value

    # Reset to default
    result = client.set_session_options({"max_threads": None})
    assert len(result.errors) == 0

    # Verify the setting was restored to the original default
    assert _query_setting(client, "max_threads") == default_value


def test_reset_session_option_respects_settings_constraints():
    constraint_session_id = 'settings_constraints_' + ''.join(
        random.choices(string.ascii_letters + string.digits, k=16)
    )
    client = get_client(constraint_session_id)

    result = client.set_session_options({"readonly": "2"})
    assert len(result.errors) == 0

    result = client.set_session_options({"readonly": None})
    assert "readonly" in result.errors

    assert _query_setting(client, "readonly") == "2"


def test_cancel_flight_info():
    client = get_client()

    descriptor = flight.FlightDescriptor.for_command(
        b"SELECT sleepEachRow(0.5) FROM numbers(100)"
    )
    poll_result = client.poll_flight_info(descriptor)
    assert poll_result.info is not None

    result = client.cancel_flight_info(poll_result.info_bytes)
    assert result.status == CancelStatus.Value('CANCEL_STATUS_CANCELLED')


def test_unsupported_action():
    """Unsupported action type returns error."""
    client = get_client()
    action = flight.Action("SomeUnsupportedAction", b"")
    with pytest.raises(pa.lib.ArrowNotImplementedError, match="not supported"):
        list(client.client.do_action(action, client._flight_call_options()))


#
# PollFlightInfo Tests
#

def test_poll_flight_info_basic():
    """PollFlightInfo streams results incrementally."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable SELECT number FROM numbers(100)")

    descriptor = flight.FlightDescriptor.for_command(b"SELECT * FROM mytable")

    poll_result = client.poll_flight_info(descriptor)
    assert poll_result.info is not None

    # Collect all FlightInfo bytes by polling until no next descriptor
    all_infos = [poll_result.info]
    while poll_result.flight_descriptor is not None:
        poll_result = client.poll_flight_info(poll_result.flight_descriptor)
        all_infos.append(poll_result.info)

    # Read all data via tickets
    total_rows = 0
    for endpoint in all_infos[-1].endpoints:
        reader = client.do_get(endpoint.ticket)
        table = reader.read_all()
        total_rows += table.num_rows

    assert total_rows == 100


def test_poll_flight_info_with_path_descriptor():
    """PollFlightInfo works with PATH descriptor (table name)."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32, name String) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, 'a'), (2, 'b')")

    descriptor = flight.FlightDescriptor.for_path("mytable")

    poll_result = client.poll_flight_info(descriptor)
    assert poll_result.info is not None
    assert poll_result.info.total_records >= 0

    # Cancel the running query so cleanup can drop the table
    client.cancel_flight_info(poll_result.info_bytes)


#
# GetSchema Tests
#

def test_get_schema():
    """GetSchema returns schema without executing the query."""
    client = get_client()

    client.execute_update(
        "CREATE TABLE mytable (id UInt32, name String, value Float64) ENGINE = Memory"
    )

    # GetSchema via Flight SQL CommandStatementQuery
    schema_result = client.get_schema("SELECT * FROM mytable")
    schema = schema_result.schema

    assert len(schema) == 3
    assert schema.field("id").type == pa.uint32()
    assert schema.field("name").type == pa.string()
    assert schema.field("value").type == pa.float64()


def test_get_schema_path_descriptor():
    """GetSchema works with PATH descriptor."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id Int64, name String) ENGINE = Memory")

    descriptor = flight.FlightDescriptor.for_path("mytable")
    options = client._flight_call_options()

    schema_result = client.client.get_schema(descriptor, options)
    schema = schema_result.schema

    assert schema.field("id").type == pa.int64()
    assert schema.field("name").type == pa.string()


#
# Data Type Coverage
#

def test_array_data_type():
    """Array type round-trip."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32, arr Array(UInt32)) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, [10, 20, 30])")

    flight_info = client.execute("SELECT * FROM mytable")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 1
    assert isinstance(table.column("arr").type, pa.ListType)
    assert table.column("arr")[0].as_py() == [10, 20, 30]


def test_tuple_data_type():
    """Tuple type round-trip."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32, t Tuple(String, UInt32)) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, ('hello', 42))")

    flight_info = client.execute("SELECT * FROM mytable")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 1
    # Tuple maps to Arrow struct
    assert isinstance(table.column("t").type, pa.StructType)


def test_nullable_data_type():
    """Nullable type round-trip."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32, val Nullable(String)) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, 'hello'), (2, NULL)")

    flight_info = client.execute("SELECT * FROM mytable ORDER BY id")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 2
    assert table.column("val")[0].as_py() == "hello"
    assert table.column("val")[1].as_py() is None


def test_datetime_data_types():
    """DateTime and DateTime64 round-trip."""
    client = get_client()
    client.execute_update(
        "CREATE TABLE mytable (id UInt32, dt DateTime, dt64 DateTime64(3)) ENGINE = Memory"
    )
    client.execute_update(
        "INSERT INTO mytable VALUES (1, '2024-01-15 10:30:00', '2024-01-15 10:30:00.123')"
    )

    flight_info = client.execute("SELECT * FROM mytable")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 1
    # DateTime maps to uint32 (unix timestamp)
    assert table.column("dt").type == pa.uint32()
    assert table.column("dt")[0].as_py() == 1705314600
    # DateTime64 maps to Arrow timestamp
    assert pa.types.is_timestamp(table.column("dt64").type)

def test_decimal_data_type():
    """Decimal type round-trip."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32, val Decimal(18, 4)) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, 123.4567)")

    flight_info = client.execute("SELECT * FROM mytable")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 1
    assert pa.types.is_decimal(table.column("val").type)


def test_uuid_data_type():
    """UUID type round-trip."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32, uid UUID) ENGINE = Memory")
    client.execute_update(
        "INSERT INTO mytable VALUES (1, '550e8400-e29b-41d4-a716-446655440000')"
    )

    flight_info = client.execute("SELECT * FROM mytable")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 1


def test_lowcardinality_data_type():
    """LowCardinality type round-trip."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32, val LowCardinality(String)) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, 'aaa'), (2, 'bbb'), (3, 'aaa')")

    flight_info = client.execute("SELECT * FROM mytable ORDER BY id")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 3
    vals = [table.column("val")[i].as_py() for i in range(3)]
    assert vals == ["aaa", "bbb", "aaa"]


def test_enum_data_type():
    """Enum type round-trip."""
    client = get_client()
    client.execute_update(
        "CREATE TABLE mytable (id UInt32, status Enum8('ok' = 1, 'error' = 2)) ENGINE = Memory"
    )
    client.execute_update("INSERT INTO mytable VALUES (1, 'ok'), (2, 'error')")

    flight_info = client.execute("SELECT * FROM mytable ORDER BY id")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 2


#
# Session Management
#

def test_session_state_persistence():
    """Session ID preserves state across requests (e.g., temp tables, settings)."""
    client = get_client()  # already uses x-clickhouse-session-id

    client.execute_update("SET max_threads = 2")

    flight_info = client.execute("SELECT value FROM system.settings WHERE name = 'max_threads'")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.column(0)[0].as_py() == "2"


def test_different_sessions_are_independent():
    """Different session IDs have independent state."""
    import random, string
    session_id_1 = ''.join(random.choices(string.ascii_letters, k=16))
    session_id_2 = ''.join(random.choices(string.ascii_letters, k=16))

    client1 = FlightSQLClient(
        host=node.ip_address, port=8888, insecure=True,
        disable_server_verification=True,
        metadata={'x-clickhouse-session-id': session_id_1},
    )
    client2 = FlightSQLClient(
        host=node.ip_address, port=8888, insecure=True,
        disable_server_verification=True,
        metadata={'x-clickhouse-session-id': session_id_2},
    )

    client1.execute_update("SET max_threads = 3")

    # client2 should still see the default
    flight_info = client2.execute("SELECT value FROM system.settings WHERE name = 'max_threads'")
    reader = client2.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    # Should NOT be "3" since it's a different session
    assert table.column(0)[0].as_py() != "3"


def test_session_execute_as():
    """After `EXECUTE AS` in a session, the following queries of that session run as the target user."""
    node.query("CREATE USER OR REPLACE ea_gw IDENTIFIED BY 'qwe123'")
    node.query("CREATE USER OR REPLACE ea_t")
    node.query("GRANT IMPERSONATE ON ea_t TO ea_gw")
    try:
        clients = [
            FlightSQLClient(
                host=node.ip_address, port=8888, insecure=True,
                disable_server_verification=True, username="ea_gw", password="qwe123",
                metadata={'x-clickhouse-session-id': ''.join(random.choices(string.ascii_letters, k=16))},
            )
            for _ in range(2)
        ]
        clients[0].execute_update("EXECUTE AS ea_t")
        users = []
        for client in clients:
            flight_info = client.execute("SELECT currentUser()")
            users.append(client.do_get(flight_info.endpoints[0].ticket).read_all().column(0)[0].as_py())
        # The second session has no `EXECUTE AS`.
        assert users == ["ea_t", "ea_gw"]
        # Cancelling finds the query of the session, which runs as the target user.
        poll_result = clients[0].poll_flight_info(
            flight.FlightDescriptor.for_command(b"SELECT sleepEachRow(0.5) FROM numbers(100)")
        )
        assert clients[0].cancel_flight_info(poll_result.info_bytes).status == CancelStatus.Value("CANCEL_STATUS_CANCELLED")
    finally:
        node.query("DROP USER IF EXISTS ea_gw, ea_t")


def test_cancel_flight_info_after_user_rename():
    """The query to cancel is found by the user ID: a renamed user can cancel its query, another user created later with the old name cannot."""
    node.query("DROP USER IF EXISTS cfi_old, cfi_new")
    node.query("CREATE USER cfi_old IDENTIFIED BY 'qwe123'")

    def new_client(user, password):
        return FlightSQLClient(
            host=node.ip_address, port=8888, insecure=True,
            disable_server_verification=True, username=user, password=password,
            metadata={'x-clickhouse-session-id': ''.join(random.choices(string.ascii_letters, k=16))},
        )

    try:
        owner = new_client("cfi_old", "qwe123")
        poll_result = owner.poll_flight_info(
            flight.FlightDescriptor.for_command(b"SELECT sleepEachRow(0.5) FROM numbers(100)")
        )
        node.query("ALTER USER cfi_old RENAME TO cfi_new")
        node.query("CREATE USER cfi_old IDENTIFIED BY 'qwe456'")
        # The other user with the old name may not cancel the query.
        assert new_client("cfi_old", "qwe456").cancel_flight_info(poll_result.info_bytes).status == CancelStatus.Value("CANCEL_STATUS_NOT_CANCELLABLE")
        # The renamed user may.
        assert new_client("cfi_new", "qwe123").cancel_flight_info(poll_result.info_bytes).status == CancelStatus.Value("CANCEL_STATUS_CANCELLED")
    finally:
        node.query("DROP USER IF EXISTS cfi_old, cfi_new")


#
# Bearer Token Authentication
#

def test_bearer_token_reuse():
    """After Basic auth, the returned Bearer token can authenticate subsequent requests."""
    client = flight.FlightClient(f"grpc://{node.ip_address}:8888")

    # First request with Basic auth returns a Bearer token
    token_pair = client.authenticate_basic_token("default", "")
    options = flight.FlightCallOptions(headers=[token_pair])

    # Use the Bearer token for a query
    ticket = flight.Ticket(b"SELECT 1")
    reader = client.do_get(ticket, options)
    table = reader.read_all()
    assert table.column(0)[0].as_py() == 1


def test_basic_auth_without_padding():
    """Some clients (e.g. the Go Flight client used by the ADBC Flight SQL driver)
    send the Base64-encoded Basic credentials without the '=' padding."""
    client = flight.FlightClient(f"grpc://{node.ip_address}:8888")

    credentials = base64.b64encode(b"default:").decode().rstrip("=")
    options = flight.FlightCallOptions(
        headers=[(b"authorization", f"Basic {credentials}".encode())]
    )

    reader = client.do_get(flight.Ticket(b"SELECT 1"), options)
    table = reader.read_all()
    assert table.column(0)[0].as_py() == 1


def test_basic_auth_malformed_base64():
    """A malformed 'authorization' header must produce a clean authentication error,
    not a generic 'Unexpected error in RPC handling' from an exception escaping into gRPC."""
    client = flight.FlightClient(f"grpc://{node.ip_address}:8888")

    options = flight.FlightCallOptions(
        headers=[(b"authorization", b"Basic !!!not-base64!!!")]
    )

    with pytest.raises(
        flight.FlightUnauthenticatedError,
        match="Cannot decode the Base64-encoded credentials",
    ):
        client.do_get(flight.Ticket(b"SELECT 1"), options)


def test_basic_auth_without_credentials_separator():
    """Basic credentials without a username/password separator must not authenticate."""
    client = flight.FlightClient(f"grpc://{node.ip_address}:8888")

    credentials = base64.b64encode(b"default").decode().rstrip("=")
    options = flight.FlightCallOptions(
        headers=[(b"authorization", f"Basic {credentials}".encode())]
    )

    with pytest.raises(
        flight.FlightUnauthenticatedError,
        match="Malformed credentials in the 'authorization' header",
    ):
        client.do_get(flight.Ticket(b"SELECT 1"), options)


def test_unsupported_authorization_header():
    """An unsupported 'authorization' header must not fall through to default authentication."""
    client = flight.FlightClient(f"grpc://{node.ip_address}:8888")

    options = flight.FlightCallOptions(
        headers=[(b"authorization", b"Digest credentials")]
    )

    with pytest.raises(
        flight.FlightUnauthenticatedError,
        match="Unsupported 'authorization' header",
    ):
        client.do_get(flight.Ticket(b"SELECT 1"), options)


#
# Edge Cases
#

def test_empty_result_set():
    """Query returning zero rows produces valid empty table."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32, name String) ENGINE = Memory")

    flight_info = client.execute("SELECT * FROM mytable")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 0
    assert table.num_columns == 2
    assert table.schema.field("id").type == pa.uint32()
    assert table.schema.field("name").type == pa.string()


def test_empty_query_in_command_statement():
    """CommandStatementQuery with empty query returns error."""
    client = get_client()
    # Construct a CommandStatementQuery with empty query string
    cmd = CommandStatementQuery(query="")
    desc = flight_descriptor(cmd)
    options = client._flight_call_options()

    with pytest.raises(pa.lib.ArrowInvalid, match="query must not be empty"):
        client.client.get_flight_info(desc, options)


def test_multiple_statements_via_execute_update():
    """Multiple DDL/DML via execute_update in sequence."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32, val String) ENGINE = Memory")

    for i in range(10):
        client.execute_update(f"INSERT INTO mytable VALUES ({i}, 'row_{i}')")

    flight_info = client.execute("SELECT count() FROM mytable")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.column(0)[0].as_py() == 10


def test_special_characters_in_data():
    """Data with special characters (unicode, quotes, newlines) round-trips correctly."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32, val String) ENGINE = Memory")
    client.execute_update(
        r"INSERT INTO mytable VALUES (1, 'hello\nworld'), (2, 'it''s \"quoted\"'), (3, '日本語テスト')"
    )

    flight_info = client.execute("SELECT * FROM mytable ORDER BY id")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 3
    assert table.column("val")[2].as_py() == '日本語テスト'


#
# CommandStatementIngest
#

def test_statement_ingest():
    """CommandStatementIngest inserts data into existing table."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32, name String) ENGINE = Memory")

    cmd = CommandStatementIngest()
    cmd.table = "mytable"
    cmd.table_definition_options.if_not_exist = (
        CommandStatementIngest.TableDefinitionOptions.TABLE_NOT_EXIST_OPTION_FAIL
    )
    cmd.table_definition_options.if_exists = (
        CommandStatementIngest.TableDefinitionOptions.TABLE_EXISTS_OPTION_APPEND
    )

    descriptor = flight_descriptor(cmd)
    schema = pa.schema([("id", pa.uint32()), ("name", pa.string())])

    writer, reader = client.client.do_put(descriptor, schema, client._flight_call_options())
    batch = pa.record_batch(
        [pa.array([1, 2, 3], type=pa.uint32()), pa.array(["a", "b", "c"], type=pa.string())],
        schema=schema,
    )
    writer.write_batch(batch)
    writer.done_writing()
    result = reader.read()
    writer.close()

    update_result = DoPutUpdateResult()
    update_result.ParseFromString(result.to_pybytes())
    assert update_result.record_count == 3

    # Verify data
    flight_info = client.execute("SELECT * FROM mytable ORDER BY id")
    r = client.do_get(flight_info.endpoints[0].ticket)
    t = r.read_all()
    assert t.num_rows == 3


def test_statement_ingest_with_schema():
    """CommandStatementIngest with database schema prefix."""
    client = get_client()
    client.execute_update("CREATE TABLE default.mytable (id UInt32) ENGINE = Memory")

    cmd = CommandStatementIngest()
    cmd.table = "mytable"
    cmd.schema = "default"
    cmd.table_definition_options.if_not_exist = (
        CommandStatementIngest.TableDefinitionOptions.TABLE_NOT_EXIST_OPTION_FAIL
    )
    cmd.table_definition_options.if_exists = (
        CommandStatementIngest.TableDefinitionOptions.TABLE_EXISTS_OPTION_APPEND
    )

    descriptor = flight_descriptor(cmd)
    schema = pa.schema([("id", pa.uint32())])
    writer, reader = client.client.do_put(descriptor, schema, client._flight_call_options())
    batch = pa.record_batch([pa.array([1], type=pa.uint32())], schema=schema)
    writer.write_batch(batch)
    writer.done_writing()
    reader.read()
    writer.close()


def test_statement_ingest_keyword_target():
    client = get_client()
    batch = pa.record_batch([pa.array([42], type=pa.uint32())], names=["id"])
    try:
        node.query("CREATE TABLE default.`function` (id UInt32) ENGINE = Memory")
        node.query("CREATE DATABASE `function`")
        node.query("CREATE TABLE `function`.target (id UInt32) ENGINE = Memory")

        # Cover a bare keyword target and a keyword in the database component.
        for database, table in [(None, "function"), ("function", "target")]:
            cmd = CommandStatementIngest(table=table)
            if database is not None:
                cmd.schema = database
            cmd.table_definition_options.if_not_exist = (
                CommandStatementIngest.TableDefinitionOptions.TABLE_NOT_EXIST_OPTION_FAIL
            )
            cmd.table_definition_options.if_exists = (
                CommandStatementIngest.TableDefinitionOptions.TABLE_EXISTS_OPTION_APPEND
            )
            writer, reader = client.client.do_put(
                flight_descriptor(cmd), batch.schema, client._flight_call_options()
            )
            writer.write_batch(batch)
            writer.done_writing()
            result = reader.read()
            writer.close()
            update_result = DoPutUpdateResult()
            update_result.ParseFromString(result.to_pybytes())
            assert update_result.record_count == 1

        assert node.query("SELECT id FROM default.`function`") == "42\n"
        assert node.query("SELECT id FROM `function`.target") == "42\n"
    finally:
        node.query("DROP TABLE IF EXISTS default.`function` SYNC")
        node.query("DROP DATABASE IF EXISTS `function` SYNC")
        client.client.close()


def test_statement_ingest_catalog_not_supported():
    """CommandStatementIngest with catalog returns NotImplemented."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32) ENGINE = Memory")

    cmd = CommandStatementIngest()
    cmd.table = "mytable"
    cmd.catalog = "some_catalog"

    descriptor = flight_descriptor(cmd)
    schema = pa.schema([("id", pa.uint32())])

    with pytest.raises(pa.lib.ArrowNotImplementedError, match="Catalogs are not supported"):
        writer, reader = client.client.do_put(descriptor, schema, client._flight_call_options())
        batch = pa.record_batch([pa.array([1], type=pa.uint32())], schema=schema)
        writer.write_batch(batch)
        writer.close()


def test_statement_ingest_temporary_not_supported():
    """CommandStatementIngest with temporary=True returns NotImplemented."""
    client = get_client()
    client.execute_update("CREATE TABLE mytable (id UInt32) ENGINE = Memory")

    cmd = CommandStatementIngest()
    cmd.table = "mytable"
    cmd.temporary = True

    descriptor = flight_descriptor(cmd)
    schema = pa.schema([("id", pa.uint32())])

    with pytest.raises(pa.lib.ArrowNotImplementedError, match="Implicit temporary tables are not supported"):
        writer, reader = client.client.do_put(descriptor, schema, client._flight_call_options())
        batch = pa.record_batch([pa.array([1], type=pa.uint32())], schema=schema)
        writer.write_batch(batch)
        writer.close()


def test_prepared_statement_create_and_close():
    """CreatePreparedStatement validates SQL and returns dataset schema; ClosePreparedStatement cleans up."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32, name String, value Float64) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, 'test', 42.5), (2, 'hello', 3.14)")

    stmt = client.prepare("SELECT id, name, value FROM mytable WHERE id = ?")

    # Schema should reflect the three result columns
    assert stmt.dataset_schema is not None
    assert len(stmt.dataset_schema) == 3
    assert stmt.dataset_schema.field(0).name == "id"
    assert stmt.dataset_schema.field(1).name == "name"
    assert stmt.dataset_schema.field(2).name == "value"

    # Handle should be non-empty
    assert len(stmt.handle) > 0

    # Close should not raise
    stmt.close()


def test_prepared_statement_invalid_sql():
    """CreatePreparedStatement with invalid SQL should return an error."""
    client = get_client()

    with pytest.raises(flight.FlightServerError):
        client.prepare("SELEKT invalid syntax !!!")


def test_prepared_statement_no_params():
    """CreatePreparedStatement works for a query without placeholders."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32) ENGINE = Memory")

    stmt = client.prepare("SELECT id FROM mytable")

    assert stmt.dataset_schema is not None
    assert len(stmt.dataset_schema) == 1
    assert stmt.dataset_schema.field(0).name == "id"

    stmt.close()


def test_prepared_statement_empty_query():
    """CreatePreparedStatement with empty query returns an error."""
    client = get_client()

    with pytest.raises(pa.lib.ArrowInvalid, match="query must not be empty"):
        client.prepare("")


def test_prepared_statement_execute_no_params():
    """Execute a prepared SELECT without parameters."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32, name String) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, 'alice'), (2, 'bob')")

    stmt = client.prepare("SELECT id, name FROM mytable ORDER BY id")
    table = stmt.execute()
    stmt.close()

    assert table.num_rows == 2
    assert table.column("id")[0].as_py() == 1
    assert table.column("name")[1].as_py() == "bob"


def test_prepared_statement_execute_with_params():
    """Execute a prepared SELECT with bound parameters."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32, name String) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')")

    stmt = client.prepare("SELECT id, name FROM mytable WHERE id = ?")

    params = pa.record_batch(
        [pa.array([2], type=pa.uint32())],
        names=["param_1"],
    )
    stmt.bind_parameters(params)
    table = stmt.execute()

    assert table.num_rows == 1
    assert table.column("id")[0].as_py() == 2
    assert table.column("name")[0].as_py() == "bob"

    stmt.close()


def test_prepared_statement_execute_with_string_param():
    """Execute a prepared SELECT with a string parameter."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32, name String) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, 'alice'), (2, 'bob')")

    stmt = client.prepare("SELECT id FROM mytable WHERE name = ?")

    params = pa.record_batch(
        [pa.array(["alice"], type=pa.string())],
        names=["param_1"],
    )
    stmt.bind_parameters(params)
    table = stmt.execute()

    assert table.num_rows == 1
    assert table.column("id")[0].as_py() == 1

    stmt.close()


def test_prepared_statement_rebind_and_reexecute():
    """Rebind parameters and re-execute a prepared statement."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32, name String) ENGINE = Memory")
    client.execute_update("INSERT INTO mytable VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')")

    stmt = client.prepare("SELECT name FROM mytable WHERE id = ?")

    # First execution: id = 1
    params = pa.record_batch([pa.array([1], type=pa.uint32())], names=["p"])
    stmt.bind_parameters(params)
    table = stmt.execute()
    assert table.column("name")[0].as_py() == "alice"

    # Second execution: id = 3
    params = pa.record_batch([pa.array([3], type=pa.uint32())], names=["p"])
    stmt.bind_parameters(params)
    table = stmt.execute()
    assert table.column("name")[0].as_py() == "charlie"

    stmt.close()


def test_prepared_statement_update():
    """Execute a prepared INSERT via CommandPreparedStatementUpdate with rebinding."""
    client = get_client()

    client.execute_update("CREATE TABLE mytable (id UInt32, name String) ENGINE = Memory")

    stmt = client.prepare("INSERT INTO mytable VALUES (?, ?)")

    # First insert
    params = pa.record_batch(
        [pa.array([1], type=pa.uint32()), pa.array(["alice"], type=pa.string())],
        names=["p1", "p2"],
    )
    stmt.bind_parameters(params)
    stmt.execute_update()

    # Rebind and insert again
    params = pa.record_batch(
        [pa.array([2], type=pa.uint32()), pa.array(["bob"], type=pa.string())],
        names=["p1", "p2"],
    )
    stmt.bind_parameters(params)
    stmt.execute_update()

    # Third insert
    params = pa.record_batch(
        [pa.array([3], type=pa.uint32()), pa.array(["charlie"], type=pa.string())],
        names=["p1", "p2"],
    )
    stmt.bind_parameters(params)
    stmt.execute_update()

    stmt.close()

    # Verify all rows were inserted
    flight_info = client.execute("SELECT * FROM mytable ORDER BY id")
    reader = client.do_get(flight_info.endpoints[0].ticket)
    table = reader.read_all()

    assert table.num_rows == 3
    assert [table.column("id")[i].as_py() for i in range(3)] == [1, 2, 3]
    assert [table.column("name")[i].as_py() for i in range(3)] == ["alice", "bob", "charlie"]


#
# Transaction ID rejection tests
#

def test_transaction_id_rejected_for_statement_query():
    """CommandStatementQuery with transaction_id should be rejected."""
    client = get_client()
    cmd = CommandStatementQuery(query="SELECT 1", transaction_id=b"fake-txn-id")
    with pytest.raises(pa.lib.ArrowNotImplementedError, match="transaction_id is not supported"):
        client.client.get_flight_info(flight_descriptor(cmd), client._flight_call_options())


def test_transaction_id_rejected_for_statement_update():
    """CommandStatementUpdate with transaction_id should be rejected."""
    client = get_client()
    cmd = CommandStatementUpdate(query="SELECT 1", transaction_id=b"fake-txn-id")
    desc = flight_descriptor(cmd)
    with pytest.raises(pa.lib.ArrowNotImplementedError, match="transaction_id is not supported"):
        writer, reader = client.client.do_put(desc, pa.schema([]), client._flight_call_options())
        reader.read()
        writer.close()


def test_transaction_id_rejected_for_statement_ingest():
    """CommandStatementIngest with transaction_id should be rejected."""
    client = get_client()
    cmd = CommandStatementIngest(table="t", transaction_id=b"fake-txn-id")
    desc = flight_descriptor(cmd)
    with pytest.raises(pa.lib.ArrowNotImplementedError, match="transaction_id is not supported"):
        writer, reader = client.client.do_put(desc, pa.schema([]), client._flight_call_options())
        reader.read()
        writer.close()


def test_transaction_id_rejected_for_create_prepared_statement():
    """CreatePreparedStatement with transaction_id should be rejected."""
    client = get_client()
    req = ActionCreatePreparedStatementRequest(query="SELECT 1", transaction_id=b"fake-txn-id")
    action = flight.Action("CreatePreparedStatement", req.SerializeToString())
    with pytest.raises(pa.lib.ArrowNotImplementedError, match="transaction_id is not supported"):
        list(client.client.do_action(action, client._flight_call_options()))


def test_query_text_is_not_logged():
    secret = "".join(random.choices(string.ascii_letters + string.digits, k=32))
    select = f"SELECT hex(encrypt('aes-256-ofb', 'plaintext', '{secret}'))"
    ddl = f"CREATE USER OR REPLACE u_arrowflight_log IDENTIFIED BY '{secret}'"
    shown = f"{select} SETTINGS format_display_secrets_in_show_and_select = 1"
    select_size = len(select.encode())
    ddl_size = len(ddl.encode())
    ticket_lookalike = "~TICKET-" + "".join(random.choices(string.ascii_letters + string.digits, k=36))
    poll_lookalike = "~POLL-" + "".join(random.choices(string.ascii_letters + string.digits, k=36))
    unknown_command = any_pb2.Any(type_url="type.googleapis.com/arrow.flight.protocol.sql.CommandDoesNotExist").SerializeToString()
    crafted_info = flight.FlightInfo(
        pa.schema([]),
        flight.FlightDescriptor.for_path("t_arrowflight_log"),
        [flight.FlightEndpoint(select.encode(), [f"grpc://localhost:1/{secret}"])],
    ).serialize()
    lines = [
        "GetFlightInfo is called for descriptor <FlightDescriptor cmd=arrow.flight.protocol.sql.CommandStatementQuery>",
        f"GetFlightInfo returns flight info <FlightInfo descriptor=<FlightDescriptor cmd=({select_size} bytes)>",
        f"GetSchema is called for descriptor <FlightDescriptor cmd=({select_size} bytes)>",
        "PollFlightInfo is called for descriptor <FlightDescriptor cmd=~POLL-",
        "PollFlightInfo returns <PollInfo info=<FlightInfo descriptor=<FlightDescriptor cmd=arrow.flight.protocol.sql.CommandGetSqlInfo>",
        f"PollFlightInfo returns <PollInfo info=<FlightInfo descriptor=<FlightDescriptor cmd=({select_size} bytes)>",
        "DoGet is called for ticket ~TICKET-",
        f"DoPut is called for descriptor <FlightDescriptor cmd=({ddl_size} bytes)>",
        f"CancelFlightInfo request <FlightInfo descriptor=<FlightDescriptor cmd=({select_size} bytes)>",
        f"DoGet is called for ticket ({len(ticket_lookalike)} bytes)",
        f"GetFlightInfo is called for descriptor <FlightDescriptor cmd=({len(poll_lookalike)} bytes)>",
        f"GetFlightInfo is called for descriptor <FlightDescriptor cmd=({len(unknown_command)} bytes)>",
        f"CancelFlightInfo request <FlightInfo descriptor=<FlightDescriptor path='t_arrowflight_log'> tickets=\\[({select_size} bytes)]",
        "GetSchema returns a schema with 1 fields",
    ]
    before = {line: int(node.count_in_log(line)) for line in lines}

    client = get_client()
    options = client._flight_call_options()
    descriptor = flight.FlightDescriptor.for_command(select)
    try:
        info = client.client.get_flight_info(descriptor, options)
        tickets = [endpoint.ticket.ticket.decode() for endpoint in info.endpoints]
        for endpoint in info.endpoints:
            client.do_get(endpoint.ticket).read_all()
        client.do_get(flight.Ticket(select.encode())).read_all()
        client.client.get_schema(descriptor, options)
        poll = client.poll_flight_info(descriptor)
        poll_ids = []
        while poll.flight_descriptor is not None:
            poll_ids.append(poll.flight_descriptor.command.decode())
            poll = client.poll_flight_info(poll.flight_descriptor)
        client.cancel_flight_info(poll.info_bytes)
        client.poll_flight_info(flight_descriptor(CommandGetSqlInfo()))
        writer, _ = client.client.do_put(flight.FlightDescriptor.for_command(ddl), pa.schema([]), options)
        writer.close()
        client.execute(select)
        client.get_schema(select)
        assert secret in client.get_schema(shown).schema.names[0]
        client.execute_update(ddl)
        with pytest.raises(pa.lib.ArrowKeyError, match="not found"):
            client.do_get(flight.Ticket(ticket_lookalike.encode())).read_all()
        with pytest.raises(pa.lib.ArrowInvalid, match="cannot be called with a flight descriptor returned by method PollFlightInfo"):
            client.client.get_flight_info(flight.FlightDescriptor.for_command(poll_lookalike), options)
        with pytest.raises(pa.lib.ArrowNotImplementedError, match="Command is not implemented"):
            client.client.get_flight_info(flight.FlightDescriptor.for_command(unknown_command), options)
        client.cancel_flight_info(crafted_info)
    finally:
        node.query("DROP USER IF EXISTS u_arrowflight_log")

    marker = "".join(random.choices(string.ascii_letters + string.digits, k=32))
    node.query(f"SELECT '{marker}'")
    node.wait_for_log_line(marker)
    for line in lines:
        assert int(node.count_in_log(line)) > before[line], line
    assert tickets and poll_ids
    ticket_list = ", ".join(tickets)
    generated = [f"GetFlightInfo returns flight info <FlightInfo descriptor=<FlightDescriptor cmd=({select_size} bytes)> tickets=\\[{ticket_list}]"]
    generated += [f"DoGet is called for ticket {ticket}" for ticket in tickets]
    generated += [f"PollFlightInfo is called for descriptor <FlightDescriptor cmd={poll_id}>" for poll_id in poll_ids]
    generated += [f"PollFlightInfo returns <PollInfo info=<FlightInfo descriptor=<FlightDescriptor cmd=({select_size} bytes)> tickets=.*> descriptor=<FlightDescriptor cmd={poll_id}>>" for poll_id in poll_ids]
    for line in generated:
        assert int(node.count_in_log(line)) > 0, line
    assert not node.contains_in_log(secret)
