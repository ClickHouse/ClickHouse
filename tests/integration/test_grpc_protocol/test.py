import gzip
import os
import sys
import time
import uuid
from threading import Event, Thread

import grpc
import lz4.frame
import pytest
import pytz
import snappy

from helpers.cluster import ClickHouseCluster

script_dir = os.path.dirname(os.path.realpath(__file__))
pb2_dir = os.path.join(script_dir, "pb2")
if pb2_dir not in sys.path:
    sys.path.append(pb2_dir)
import clickhouse_grpc_pb2  # Execute pb2/generate.py to generate these modules.
import clickhouse_grpc_pb2_grpc

GRPC_PORT = 9100
DEFAULT_ENCODING = "utf-8"


# Utilities

IPV6_ADDRESS = "2001:3984:3989::1:1111"

config_dir = os.path.join(script_dir, "./configs")
cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/config.xml"],
    # Bug in TSAN reproduces in this test https://github.com/grpc/grpc/issues/29550#issuecomment-1188085387
    env_variables={
        "TSAN_OPTIONS": "report_atomic_races=0 " + os.getenv("TSAN_OPTIONS", default="")
    },
    ipv6_address=IPV6_ADDRESS,
    stay_alive=True,
)
node_limits = cluster.add_instance(
    "node_limits",
    main_configs=["configs/config.xml", "configs/limits.xml"],
    env_variables={
        "TSAN_OPTIONS": "report_atomic_races=0 " + os.getenv("TSAN_OPTIONS", default="")
    },
    stay_alive=True,
)
main_channel = None


def create_channel(hostname=None):
    if not hostname:
        hostname = cluster.get_instance_ip("node")
    node_ip_with_grpc_port = hostname + ":" + str(GRPC_PORT)
    channel = grpc.insecure_channel(node_ip_with_grpc_port)
    grpc.channel_ready_future(channel).result(timeout=10)
    global main_channel
    if not main_channel:
        main_channel = channel
    return channel


def query_common(
    query_text,
    settings={},
    input_data=[],
    input_data_delimiter="",
    output_format="TabSeparated",
    send_output_columns=False,
    external_tables=[],
    user_name="",
    password="",
    query_id="123",
    session_id="",
    database="",
    stream_output=False,
    channel=None,
    query_params={},
):
    if type(input_data) is not list:
        input_data = [input_data]
    if type(input_data_delimiter) is str:
        input_data_delimiter = input_data_delimiter.encode(DEFAULT_ENCODING)
    if not channel:
        channel = main_channel
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)

    def query_info():
        input_data_part = input_data.pop(0) if input_data else b""
        if type(input_data_part) is str:
            input_data_part = input_data_part.encode(DEFAULT_ENCODING)
        return clickhouse_grpc_pb2.QueryInfo(
            query=query_text,
            settings=settings,
            input_data=input_data_part,
            input_data_delimiter=input_data_delimiter,
            output_format=output_format,
            send_output_columns=send_output_columns,
            external_tables=external_tables,
            user_name=user_name,
            password=password,
            query_id=query_id,
            session_id=session_id,
            database=database,
            next_query_info=bool(input_data),
        )

    def send_query_info():
        yield query_info()
        while input_data:
            input_data_part = input_data.pop(0)
            if type(input_data_part) is str:
                input_data_part = input_data_part.encode(DEFAULT_ENCODING)
            yield clickhouse_grpc_pb2.QueryInfo(
                input_data=input_data_part, next_query_info=bool(input_data)
            )

    def metadata():
        return [("param_" + param, value) for param, value in query_params.items()]

    stream_input = len(input_data) > 1
    if stream_input and stream_output:
        return list(
            stub.ExecuteQueryWithStreamIO(send_query_info(), metadata=metadata())
        )
    elif stream_input:
        return [
            stub.ExecuteQueryWithStreamInput(send_query_info(), metadata=metadata())
        ]
    elif stream_output:
        return list(
            stub.ExecuteQueryWithStreamOutput(query_info(), metadata=metadata())
        )
    else:
        return [stub.ExecuteQuery(query_info(), metadata=metadata())]


def query_no_errors(*args, **kwargs):
    results = query_common(*args, **kwargs)
    if results and results[-1].HasField("exception"):
        raise Exception(results[-1].exception.display_text)
    return results


def query(*args, **kwargs):
    output = b""
    for result in query_no_errors(*args, **kwargs):
        output += result.output
    return output.decode(DEFAULT_ENCODING)


def query_and_get_error(*args, **kwargs):
    results = query_common(*args, **kwargs)
    if not results or not results[-1].HasField("exception"):
        raise Exception("Expected to be failed but succeeded!")
    return results[-1].exception


def query_and_get_totals(*args, **kwargs):
    totals = b""
    for result in query_no_errors(*args, **kwargs):
        totals += result.totals
    return totals.decode(DEFAULT_ENCODING)


def query_and_get_extremes(*args, **kwargs):
    extremes = b""
    for result in query_no_errors(*args, **kwargs):
        extremes += result.extremes
    return extremes.decode(DEFAULT_ENCODING)


def query_and_get_logs(*args, **kwargs):
    logs = ""
    for result in query_no_errors(*args, **kwargs):
        for log_entry in result.logs:
            # print(log_entry)
            logs += log_entry.text + "\n"
    return logs


class QueryThread(Thread):
    def __init__(
        self, query_text, expected_output, query_id, use_separate_channel=False
    ):
        Thread.__init__(self)
        self.query_text = query_text
        self.expected_output = expected_output
        self.use_separate_channel = use_separate_channel
        self.query_id = query_id

    def run(self):
        if self.use_separate_channel:
            with create_channel() as channel:
                assert (
                    query(self.query_text, query_id=self.query_id, channel=channel)
                    == self.expected_output
                )
        else:
            assert (
                query(self.query_text, query_id=self.query_id) == self.expected_output
            )


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    cluster.start()
    try:
        with create_channel():
            yield cluster

    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def reset_after_test():
    yield
    node.query_with_retry("DROP TABLE IF EXISTS t")


# Actual tests


def test_select_one():
    assert query("SELECT 1") == "1\n"


def test_ipv6_select_one():
    with create_channel(f"[{IPV6_ADDRESS}]") as channel:
        assert query("SELECT 1", channel=channel) == "1\n"


def test_ordinary_query():
    assert query("SELECT count() FROM numbers(100)") == "100\n"


def test_insert_query():
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    query("INSERT INTO t VALUES (1),(2),(3)")
    query("INSERT INTO t FORMAT TabSeparated 4\n5\n6\n")
    query("INSERT INTO t VALUES", input_data="(7),(8)")
    query("INSERT INTO t FORMAT TabSeparated", input_data="9\n10\n")
    assert query("SELECT a FROM t ORDER BY a") == "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n"


def test_insert_query_streaming():
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    query(
        "INSERT INTO t VALUES",
        input_data=["(1),(2),(3),", "(5),(4),(6),", "(7),(8),(9)"],
    )
    assert query("SELECT a FROM t ORDER BY a") == "1\n2\n3\n4\n5\n6\n7\n8\n9\n"


def test_create_as_insert_streaming():
    query(
        "CREATE TABLE t (a UInt8) ENGINE = Memory AS INSERT FORMAT CSV\n1\n",
        input_data=["2\n", "3\n"],
    )
    query(
        "CREATE TABLE IF NOT EXISTS t AND INSERT FORMAT CSV",
        input_data=["4\n", "5\n"],
    )
    assert query("SELECT a FROM t ORDER BY a") == "1\n2\n3\n4\n5\n"


def test_create_as_insert_external_data():
    query(
        "CREATE TABLE t (a UInt8) ENGINE = Memory AS INSERT FORMAT CSV",
        input_data="7\n",
    )
    query(
        "CREATE TABLE IF NOT EXISTS t AND INSERT SELECT * FROM input('a UInt8') FORMAT CSV\n8\n",
        input_data="9\n",
    )
    assert query("SELECT a FROM t ORDER BY a") == "7\n8\n9\n"


def test_insert_query_delimiter():
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    query(
        "INSERT INTO t FORMAT CSV 1\n2",
        input_data=["3", "4\n5"],
        input_data_delimiter="\n",
    )
    assert query("SELECT a FROM t ORDER BY a") == "1\n2\n3\n4\n5\n"
    query("DROP TABLE t")
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    query("INSERT INTO t FORMAT CSV 1\n2", input_data=["3", "4\n5"])
    assert query("SELECT a FROM t ORDER BY a") == "1\n5\n234\n"


def test_insert_default_column():
    query(
        "CREATE TABLE t (a UInt8, b Int32 DEFAULT 100 - a, c String DEFAULT 'c') ENGINE = Memory"
    )
    query("INSERT INTO t (c, a) VALUES ('x',1),('y',2)")
    query("INSERT INTO t (a) FORMAT TabSeparated", input_data="3\n4\n")
    assert (
        query("SELECT * FROM t ORDER BY a") == "1\t99\tx\n"
        "2\t98\ty\n"
        "3\t97\tc\n"
        "4\t96\tc\n"
    )


def test_insert_split_row():
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    query("INSERT INTO t VALUES", input_data=["(1),(2),(", "3),(5),(4),(6)"])
    assert query("SELECT a FROM t ORDER BY a") == "1\n2\n3\n4\n5\n6\n"


def test_query_params():
    query(
        r"CREATE TABLE {table:Identifier} (a UInt8) ENGINE = Memory",
        query_params={"table": "t"},
    )
    query(
        r"INSERT INTO {table:Identifier} VALUES (1),(2),(3)",
        query_params={"table": "t"},
    )
    assert (
        query(
            r"SELECT {column:Identifier} FROM {table:Identifier} ORDER BY {column:Identifier}",
            query_params={"table": "t", "column": "a"},
        )
        == "1\n2\n3\n"
    )


def test_output_format():
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    query("INSERT INTO t VALUES (1),(2),(3)")
    assert (
        query("SELECT a FROM t ORDER BY a FORMAT JSONEachRow")
        == '{"a":1}\n{"a":2}\n{"a":3}\n'
    )
    assert (
        query("SELECT a FROM t ORDER BY a", output_format="JSONEachRow")
        == '{"a":1}\n{"a":2}\n{"a":3}\n'
    )


def test_format_settings():
    # The `format` / `input_format` / `output_format` settings are global format overrides that must
    # work on every protocol, including gRPC (the resolution mirrors the server query path).
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    query("INSERT INTO t VALUES (1),(2),(3)")
    # `output_format` overrides the gRPC `output_format` field (TabSeparated) and the query FORMAT clause.
    assert (
        query("SELECT a FROM t ORDER BY a", settings={"output_format": "JSONEachRow"})
        == '{"a":1}\n{"a":2}\n{"a":3}\n'
    )
    assert (
        query(
            "SELECT a FROM t ORDER BY a FORMAT TabSeparated",
            settings={"output_format": "JSONEachRow"},
        )
        == '{"a":1}\n{"a":2}\n{"a":3}\n'
    )
    # The generic `format` setting applies to output too.
    assert (
        query("SELECT a FROM t ORDER BY a", settings={"format": "JSONEachRow"})
        == '{"a":1}\n{"a":2}\n{"a":3}\n'
    )
    # `input_format` selects the INSERT input format, overriding the query FORMAT clause.
    query("DROP TABLE IF EXISTS t_in")
    query("CREATE TABLE t_in (a UInt8, b UInt8) ENGINE = Memory")
    query(
        "INSERT INTO t_in FORMAT TabSeparated",
        input_data="1,2\n3,4\n",
        settings={"input_format": "CSV"},
    )
    assert query("SELECT a, b FROM t_in ORDER BY a") == "1\t2\n3\t4\n"
    query("DROP TABLE t_in")
    # An in-query `SETTINGS` clause must take effect too: it is applied by `executeQuery` after the
    # `QueryInfo.settings`, so the formats are re-resolved from the final settings (otherwise the
    # pre-`SETTINGS` snapshot would win and the in-query setting would be ignored on gRPC).
    assert (
        query(
            "SELECT a FROM t ORDER BY a SETTINGS output_format = 'JSONEachRow' FORMAT TabSeparated"
        )
        == '{"a":1}\n{"a":2}\n{"a":3}\n'
    )
    query("DROP TABLE IF EXISTS t_in2")
    query("CREATE TABLE t_in2 (a UInt8, b UInt8) ENGINE = Memory")
    query(
        "INSERT INTO t_in2 SETTINGS input_format = 'CSV' FORMAT TabSeparated",
        input_data="5,6\n7,8\n",
    )
    assert query("SELECT a, b FROM t_in2 ORDER BY a") == "5\t6\n7\t8\n"
    query("DROP TABLE t_in2")
    query("DROP TABLE t")


def test_database_setting():
    # An explicit `QueryInfo.database` must win over a `database` value arriving via `QueryInfo.settings`
    # (or a user profile): gRPC mirrors it into the `database` setting so `executeQuery`'s
    # post-`SETTINGS` re-application of `database` does not switch the query back to the inherited one.
    query("DROP DATABASE IF EXISTS grpc_db1")
    query("DROP DATABASE IF EXISTS grpc_db2")
    query("CREATE DATABASE grpc_db1")
    query("CREATE DATABASE grpc_db2")
    query("CREATE TABLE grpc_db1.t (x String) ENGINE = Memory")
    query("CREATE TABLE grpc_db2.t (x String) ENGINE = Memory")
    query("INSERT INTO grpc_db1.t VALUES ('from_db1')")
    query("INSERT INTO grpc_db2.t VALUES ('from_db2')")
    # The explicit database field selects grpc_db2 even though the settings say grpc_db1.
    assert (
        query("SELECT x FROM t", database="grpc_db2", settings={"database": "grpc_db1"})
        == "from_db2\n"
    )
    # And it works on its own.
    assert query("SELECT x FROM t", database="grpc_db1") == "from_db1\n"
    query("DROP DATABASE grpc_db1")
    query("DROP DATABASE grpc_db2")


def test_input_function_format_settings():
    # The input() table function initializes its reader during planning (inside executeQuery), before any
    # post-execution step, so an in-query SETTINGS input_format must be applied before executeQuery. Here
    # the INSERT has no FORMAT clause (would default to Values), and input_format = 'CSV' must win.
    query("DROP TABLE IF EXISTS t_inp")
    query("CREATE TABLE t_inp (a UInt8) ENGINE = Memory")
    query(
        "INSERT INTO t_inp SELECT * FROM input('a UInt8') SETTINGS input_format = 'CSV'",
        input_data="1\n2\n3\n",
    )
    assert query("SELECT a FROM t_inp ORDER BY a") == "1\n2\n3\n"
    query("DROP TABLE t_inp")


def test_default_format_setting():
    # `default_format` is the output fallback when there is no output_format/format setting, no FORMAT
    # clause and no gRPC output_format field. It must be re-resolved from the final settings, so pass an
    # empty gRPC output_format here.
    query("DROP TABLE IF EXISTS t_df")
    query("CREATE TABLE t_df (a UInt8) ENGINE = Memory")
    query("INSERT INTO t_df VALUES (1),(2),(3)")
    assert (
        query(
            "SELECT a FROM t_df ORDER BY a SETTINGS default_format = 'JSONEachRow'",
            output_format="",
        )
        == '{"a":1}\n{"a":2}\n{"a":3}\n'
    )
    query("DROP TABLE t_df")


def test_totals_and_extremes():
    query("CREATE TABLE t (x UInt8, y UInt8) ENGINE = Memory")
    query("INSERT INTO t VALUES (1, 2), (2, 4), (3, 2), (3, 3), (3, 4)")
    assert (
        query("SELECT sum(x), y FROM t GROUP BY y WITH TOTALS") == "4\t2\n3\t3\n5\t4\n"
    )
    assert (
        query_and_get_totals("SELECT sum(x), y FROM t GROUP BY y WITH TOTALS")
        == "12\t0\n"
    )
    assert query("SELECT x, y FROM t") == "1\t2\n2\t4\n3\t2\n3\t3\n3\t4\n"
    assert (
        query_and_get_extremes("SELECT x, y FROM t", settings={"extremes": "1"})
        == "1\t2\n3\t4\n"
    )


def test_get_query_details():
    result = list(
        query_no_errors("CREATE TABLE t (a UInt8) ENGINE = Memory", query_id="123")
    )[0]
    assert result.query_id == "123"
    pytz.timezone(result.time_zone)
    assert result.output_format == ""
    assert len(result.output_columns) == 0
    assert result.output == b""
    #
    result = list(
        query_no_errors("SELECT 'a', 1", query_id="", output_format="TabSeparated")
    )[0]
    uuid.UUID(result.query_id)
    pytz.timezone(result.time_zone)
    assert result.output_format == "TabSeparated"
    assert len(result.output_columns) == 0
    assert result.output == b"a\t1\n"
    #
    result = list(
        query_no_errors(
            "SELECT 'a' AS x, 1 FORMAT JSONEachRow",
            query_id="",
            send_output_columns=True,
        )
    )[0]
    uuid.UUID(result.query_id)
    pytz.timezone(result.time_zone)
    assert result.output_format == "JSONEachRow"
    assert ([(col.name, col.type) for col in result.output_columns]) == [
        ("x", "String"),
        ("1", "UInt8"),
    ]
    assert result.output == b'{"x":"a","1":1}\n'


def test_errors_handling():
    e = query_and_get_error("")
    # print(e)
    assert "Empty query" in e.display_text
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    e = query_and_get_error("CREATE TABLE t (a UInt8) ENGINE = Memory")
    assert "Table default.t already exists" in e.display_text


def test_authentication():
    query("CREATE USER OR REPLACE john IDENTIFIED BY 'qwe123'")
    assert (
        query("SELECT currentUser()", user_name="john", password="qwe123") == "john\n"
    )
    query("DROP USER john")


def test_logs():
    query = "SELECT has(groupArray(number), 42) FROM numbers(1000000) SETTINGS max_block_size=100000"
    logs = query_and_get_logs(
        query,
        settings={"send_logs_level": "debug"},
    )
    assert query in logs
    assert "Read 1000000 rows" in logs
    assert "Query peak memory usage" in logs


def test_progress():
    results = query_no_errors(
        "SELECT number, sleep(0.31) FROM numbers(8) SETTINGS max_block_size=2, interactive_delay=100000",
        stream_output=True,
    )

    # Note: We can't compare results using a statement like `assert results == expected_results`
    # because `results` can come in slightly different order.
    # So we compare `outputs` and `progresses` separately and not `results` as a whole.

    outputs = [i.output for i in results if i.output]
    progresses = [i.progress for i in results if i.HasField("progress")]

    # print(outputs)
    # print(progresses)

    expected_outputs = [
        b"0\t0\n1\t0\n",
        b"2\t0\n3\t0\n",
        b"4\t0\n5\t0\n",
        b"6\t0\n7\t0\n",
    ]

    expected_progresses = [
        clickhouse_grpc_pb2.Progress(read_rows=2, read_bytes=16, total_rows_to_read=8),
        clickhouse_grpc_pb2.Progress(read_rows=2, read_bytes=16),
        clickhouse_grpc_pb2.Progress(read_rows=2, read_bytes=16),
        clickhouse_grpc_pb2.Progress(read_rows=2, read_bytes=16),
    ]

    assert outputs == expected_outputs
    assert progresses == expected_progresses


def test_session_settings():
    session_a = "session A"
    session_b = "session B"
    query("SET custom_x=1", session_id=session_a)
    query("SET custom_y=2", session_id=session_a)
    query("SET custom_x=3", session_id=session_b)
    query("SET custom_y=4", session_id=session_b)
    assert (
        query(
            "SELECT getSetting('custom_x'), getSetting('custom_y')",
            session_id=session_a,
        )
        == "1\t2\n"
    )
    assert (
        query(
            "SELECT getSetting('custom_x'), getSetting('custom_y')",
            session_id=session_b,
        )
        == "3\t4\n"
    )


def test_session_temp_tables():
    session_a = "session A"
    session_b = "session B"
    query("CREATE TEMPORARY TABLE my_temp_table(a Int8)", session_id=session_a)
    query("INSERT INTO my_temp_table VALUES (10)", session_id=session_a)
    assert query("SELECT * FROM my_temp_table", session_id=session_a) == "10\n"
    query("CREATE TEMPORARY TABLE my_temp_table(a Int8)", session_id=session_b)
    query("INSERT INTO my_temp_table VALUES (20)", session_id=session_b)
    assert query("SELECT * FROM my_temp_table", session_id=session_b) == "20\n"
    assert query("SELECT * FROM my_temp_table", session_id=session_a) == "10\n"


def test_session_execute_as():
    query("CREATE USER OR REPLACE ea_gw IDENTIFIED BY 'qwe123'")
    query("CREATE USER OR REPLACE ea_t")
    query("GRANT IMPERSONATE ON ea_t TO ea_gw")
    try:
        auth = {"user_name": "ea_gw", "password": "qwe123"}
        session = "session execute as"
        query("EXECUTE AS ea_t", session_id=session, **auth)
        assert query("SELECT currentUser()", session_id=session, **auth) == "ea_t\n"
        other = "session without execute as"
        assert query("SELECT currentUser()", session_id=other, **auth) == "ea_gw\n"
    finally:
        query("DROP USER IF EXISTS ea_gw, ea_t")


def test_no_session():
    e = query_and_get_error("SET custom_x=1")
    assert "There is no session" in e.display_text
    e = query_and_get_error("CREATE TEMPORARY TABLE my_temp_table(a Int8)")
    assert "There is no session" in e.display_text


def test_input_function():
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    query(
        "INSERT INTO t SELECT col1 * col2 FROM input('col1 UInt8, col2 UInt8') FORMAT CSV",
        input_data=["5,4\n", "8,11\n", "10,12\n"],
    )
    assert query("SELECT a FROM t ORDER BY a") == "20\n88\n120\n"
    query(
        "INSERT INTO t SELECT col1 * col2 FROM input('col1 UInt8, col2 UInt8') FORMAT CSV 11,13"
    )
    assert query("SELECT a FROM t ORDER BY a") == "20\n88\n120\n143\n"
    query(
        "INSERT INTO t SELECT col1 * col2 FROM input('col1 UInt8, col2 UInt8') FORMAT CSV 20,10\n",
        input_data="15,15\n",
    )
    assert query("SELECT a FROM t ORDER BY a") == "20\n88\n120\n143\n200\n225\n"


def test_external_table():
    columns = [
        clickhouse_grpc_pb2.NameAndType(name="UserID", type="UInt64"),
        clickhouse_grpc_pb2.NameAndType(name="UserName", type="String"),
    ]
    ext1 = clickhouse_grpc_pb2.ExternalTable(
        name="ext1",
        columns=columns,
        data=b"1\tAlex\n2\tBen\n3\tCarl\n",
        format="TabSeparated",
    )
    assert (
        query("SELECT * FROM ext1 ORDER BY UserID", external_tables=[ext1])
        == "1\tAlex\n"
        "2\tBen\n"
        "3\tCarl\n"
    )
    ext2 = clickhouse_grpc_pb2.ExternalTable(
        name="ext2", columns=columns, data=b"4,Daniel\n5,Ethan\n", format="CSV"
    )
    assert (
        query(
            "SELECT * FROM (SELECT * FROM ext1 UNION ALL SELECT * FROM ext2) ORDER BY UserID",
            external_tables=[ext1, ext2],
        )
        == "1\tAlex\n"
        "2\tBen\n"
        "3\tCarl\n"
        "4\tDaniel\n"
        "5\tEthan\n"
    )
    unnamed_columns = [
        clickhouse_grpc_pb2.NameAndType(type="UInt64"),
        clickhouse_grpc_pb2.NameAndType(type="String"),
    ]
    unnamed_table = clickhouse_grpc_pb2.ExternalTable(
        columns=unnamed_columns, data=b"6\tGeorge\n7\tFred\n"
    )
    assert (
        query("SELECT * FROM _data ORDER BY _2", external_tables=[unnamed_table])
        == "7\tFred\n"
        "6\tGeorge\n"
    )


def test_settings_profile_constraints():
    profile = "grpc_profile_constraints"
    query(f"DROP SETTINGS PROFILE IF EXISTS {profile}")
    query(
        f"CREATE SETTINGS PROFILE {profile} SETTINGS max_execution_time = 10 CONST, max_result_rows = 12345, format_csv_delimiter = '|'"
    )
    try:
        # `settings` is a protobuf map with no order: the profile goes first, so its constraints bind the
        # other settings and they override the values it sets.
        e = query_and_get_error(
            "SELECT 1", settings={"profile": profile, "max_execution_time": "999"}
        )
        assert "Setting max_execution_time should not be changed" in e.display_text
        assert (
            query(
                "SELECT getSetting('max_result_rows')",
                settings={"profile": profile, "max_result_rows": "7"},
            )
            == "7\n"
        )

        columns = [
            clickhouse_grpc_pb2.NameAndType(name="UserID", type="UInt64"),
            clickhouse_grpc_pb2.NameAndType(name="UserName", type="String"),
        ]

        def ext(settings):
            return clickhouse_grpc_pb2.ExternalTable(
                name="ext1", columns=columns, data=b"1;Alex\n", format="CSV", settings=settings
            )

        e = query_and_get_error(
            "SELECT * FROM ext1",
            external_tables=[ext({"profile": profile, "max_execution_time": "999"})],
        )
        assert "Setting max_execution_time should not be changed" in e.display_text
        assert (
            query(
                "SELECT * FROM ext1",
                external_tables=[ext({"profile": profile, "format_csv_delimiter": ";"})],
            )
            == "1\tAlex\n"
        )
    finally:
        query(f"DROP SETTINGS PROFILE {profile}")


def test_external_table_streaming():
    columns = [
        clickhouse_grpc_pb2.NameAndType(name="UserID", type="UInt64"),
        clickhouse_grpc_pb2.NameAndType(name="UserName", type="String"),
    ]

    def send_query_info():
        yield clickhouse_grpc_pb2.QueryInfo(
            query="SELECT * FROM exts ORDER BY UserID",
            external_tables=[
                clickhouse_grpc_pb2.ExternalTable(
                    name="exts", columns=columns, data=b"1\tAlex\n2\tBen\n3\tCarl\n"
                )
            ],
            next_query_info=True,
        )
        yield clickhouse_grpc_pb2.QueryInfo(
            external_tables=[
                clickhouse_grpc_pb2.ExternalTable(
                    name="exts", data=b"4\tDaniel\n5\tEthan\n"
                )
            ]
        )

    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    result = stub.ExecuteQueryWithStreamInput(send_query_info())
    assert (
        result.output == b"1\tAlex\n"
        b"2\tBen\n"
        b"3\tCarl\n"
        b"4\tDaniel\n"
        b"5\tEthan\n"
    )


def test_simultaneous_queries_same_channel():
    threads = []
    try:
        for i in range(0, 100):
            thread = QueryThread(
                "SELECT sum(number) FROM numbers(10)",
                expected_output="45\n",
                query_id="sqA" + str(i),
            )
            threads.append(thread)
            thread.start()
    finally:
        for thread in threads:
            thread.join()


def test_simultaneous_queries_multiple_channels():
    threads = []
    try:
        for i in range(0, 100):
            thread = QueryThread(
                "SELECT sum(number) FROM numbers(10)",
                expected_output="45\n",
                query_id="sqB" + str(i),
                use_separate_channel=True,
            )
            threads.append(thread)
            thread.start()
    finally:
        for thread in threads:
            thread.join()


def test_cancel_while_processing_input():
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")

    def send_query_info():
        yield clickhouse_grpc_pb2.QueryInfo(
            query="INSERT INTO t FORMAT TabSeparated",
            input_data=b"1\n2\n3\n",
            next_query_info=True,
        )
        yield clickhouse_grpc_pb2.QueryInfo(
            input_data=b"4\n5\n6\n", next_query_info=True
        )
        yield clickhouse_grpc_pb2.QueryInfo(cancel=True)

    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    result = stub.ExecuteQueryWithStreamInput(send_query_info())
    assert result.cancelled == True


def test_stream_input_left_open_by_client():
    # The client never half-closes the request stream, so the server still has a speculative read
    # of the next `QueryInfo` in flight when it sends the final result and destroys the call.
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    keep_open = Event()

    def send_query_info():
        yield clickhouse_grpc_pb2.QueryInfo(
            query="SELECT 1", output_format="TabSeparated"
        )
        # Block instead of returning: returning would send `WritesDone` and complete the
        # server-side read.
        keep_open.wait()

    try:
        # The result must arrive while the request stream is still open: `keep_open` is set only
        # after this assertion, so if the server waited for the client to half-close, the future
        # would time out instead.
        result = stub.ExecuteQueryWithStreamInput.future(send_query_info()).result(
            timeout=10
        )
        assert not result.HasField("exception")
        assert result.output == b"1\n"
    finally:
        keep_open.set()

    # The server must survive the call being destroyed with a read in flight.
    assert query("SELECT 2") == "2\n"


def test_stream_input_left_open_by_client_after_input_data():
    # Same as above, but the query actually consumes the streamed input data first.
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    keep_open = Event()

    def send_query_info():
        yield clickhouse_grpc_pb2.QueryInfo(
            query="INSERT INTO t FORMAT TabSeparated",
            input_data=b"1\n2\n3\n",
            next_query_info=True,
        )
        yield clickhouse_grpc_pb2.QueryInfo(input_data=b"4\n5\n6\n")
        keep_open.wait()

    try:
        result = stub.ExecuteQueryWithStreamInput.future(send_query_info()).result(
            timeout=10
        )
        assert not result.HasField("exception")
    finally:
        keep_open.set()

    assert query("SELECT a FROM t ORDER BY a") == "1\n2\n3\n4\n5\n6\n"


def test_stream_io_left_open_by_client():
    # Same contract for `ExecuteQueryWithStreamIO`, which goes through a different responder
    # (`ServerAsyncReaderWriter`): the server must finish the response stream while the client's
    # request stream is still open.
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    keep_open = Event()

    def send_query_info():
        yield clickhouse_grpc_pb2.QueryInfo(
            query="SELECT 1", output_format="TabSeparated"
        )
        keep_open.wait()

    try:
        # The deadline makes the completion ordering observable: if the server waited for the
        # client to half-close, iterating the response stream would fail with DEADLINE_EXCEEDED.
        results = list(stub.ExecuteQueryWithStreamIO(send_query_info(), timeout=10))
        assert len(results) >= 1
        assert not results[-1].HasField("exception")
        assert b"".join(r.output for r in results) == b"1\n"
    finally:
        keep_open.set()

    assert query("SELECT 2") == "2\n"


def test_stream_input_left_open_by_many_concurrent_clients():
    # Many calls finishing at the same time keep the single completion-queue thread busy with the
    # other calls' events, so each call's thread destroys the call while the completion of its
    # speculative read is still queued - the interleaving needed for the use-after-free to fire.
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)

    def make_send_query_info(keep_open):
        def send_query_info():
            yield clickhouse_grpc_pb2.QueryInfo(
                query="SELECT 1", output_format="TabSeparated"
            )
            keep_open.wait()

        return send_query_info

    for _ in range(10):
        # A fresh event per batch, released at the end of the batch: otherwise the request
        # generators of the earlier batches stay parked in `keep_open.wait()` while their calls are
        # already finished on the server, so the later batches would only pile up blocked Python
        # threads instead of keeping the server's completion queue busy with concurrent finishes.
        keep_open = Event()
        try:
            futures = [
                stub.ExecuteQueryWithStreamInput.future(
                    make_send_query_info(keep_open)()
                )
                for _ in range(16)
            ]
            for future in futures:
                result = future.result(timeout=30)
                assert not result.HasField("exception")
                assert result.output == b"1\n"
        finally:
            keep_open.set()

    assert query("SELECT 3") == "3\n"


def wait_for_no_grpc_call_threads(instance=node, timeout=60):
    # A `gRPCServerCall` thread exists only while a call is being handled: the thread pool
    # renames its worker back to the default as soon as the call's function returns. So a thread
    # still carrying that name long after every call has been cancelled means the server hung in
    # the teardown of a call.
    deadline = time.time() + timeout
    while True:
        count = instance.query(
            "SELECT count() FROM system.stack_trace WHERE thread_name = 'gRPCServerCall'"
        ).strip()
        if count == "0":
            return
        if time.time() >= deadline:
            traces = instance.query(
                "SELECT thread_id, arrayStringConcat(arrayMap(x -> demangle(addressToSymbol(x)), trace), '\n') "
                "FROM system.stack_trace WHERE thread_name = 'gRPCServerCall' "
                "SETTINGS allow_introspection_functions = 1"
            )
            raise AssertionError(
                f"{count} gRPC call thread(s) did not finish:\n{traces}"
            )
        time.sleep(0.5)


def wait_for_grpc_call_threads(instance, count, timeout=30):
    # A call runs on a thread once its `gRPCServerCall` thread exists, so it no longer waits for one.
    deadline = time.time() + timeout
    while (
        int(
            instance.query(
                "SELECT count() FROM system.stack_trace WHERE thread_name = 'gRPCServerCall'"
            ).strip()
        )
        < count
    ):
        assert time.time() < deadline, f"Fewer than {count} gRPC call threads"
        time.sleep(0.2)


def test_stream_io_client_cancelled_while_input_left_open():
    # The teardown path the other tests do not reach: here the call is destroyed *before* the
    # response stream has been finished, so `close()` runs with `responder_finished == false`.
    # The client cancels while it still has the request stream open, so the server's write of the
    # next output block fails, the query fails with `NETWORK_ERROR` and sending the exception
    # fails too - and the speculative read of the next `QueryInfo` can still be armed at that
    # moment. Nothing would ever complete that read on its own, so `close()` has to cancel the
    # call first; otherwise it would wait for the read forever and leak the call thread.
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)

    def make_send_query_info(keep_open):
        def send_query_info():
            yield clickhouse_grpc_pb2.QueryInfo(
                query="SELECT number, sleep(0.2) FROM numbers(100) SETTINGS max_block_size = 1",
                output_format="TabSeparated",
            )
            # Never return: returning would send `WritesDone` and complete the server-side read.
            keep_open.wait()

        return send_query_info

    # Whether the read is still in flight when the call is torn down is a race, so repeat.
    for _ in range(10):
        keep_open = Event()
        try:
            call = stub.ExecuteQueryWithStreamIO(
                make_send_query_info(keep_open)(), timeout=30
            )
            # Receive one intermediate result, then drop the call in the middle of the output.
            next(call)
            call.cancel()
        finally:
            keep_open.set()

    wait_for_no_grpc_call_threads()
    assert query("SELECT 4") == "4\n"


def test_first_query_info_timeout():
    # `node_limits` has `handshake_timeout_milliseconds` = 5000: a streaming call whose first
    # `QueryInfo` (the one with the credentials) does not arrive in time is cancelled by the server.
    timeouts = int(
        node_limits.count_in_log("Handshake timeout exceeded (5000 milliseconds)")
    )
    keep_silent = Event()

    def send_nothing():
        keep_silent.wait()
        yield from ()

    with create_channel(cluster.get_instance_ip("node_limits")) as channel:
        stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)
        try:
            stream_input = stub.ExecuteQueryWithStreamInput.future(
                send_nothing(), timeout=30
            )
            # With `listen_backlog` = 1 a second call is refused while the first one still waits for a thread.
            wait_for_grpc_call_threads(node_limits, 1)
            stream_io = stub.ExecuteQueryWithStreamIO(send_nothing(), timeout=30)
            with pytest.raises(grpc.RpcError) as error:
                stream_input.result()
            assert error.value.code() == grpc.StatusCode.CANCELLED
            with pytest.raises(grpc.RpcError) as error:
                list(stream_io)
            assert error.value.code() == grpc.StatusCode.CANCELLED
        finally:
            keep_silent.set()

    deadline = time.time() + 30
    while (
        int(node_limits.count_in_log("Handshake timeout exceeded (5000 milliseconds)"))
        < timeouts + 2
    ):
        assert time.time() < deadline, "Both calls must end by the handshake timeout"
        time.sleep(0.5)
    wait_for_no_grpc_call_threads(node_limits)


def test_unread_error_before_authentication_is_cancelled():
    # A client that does not receive the error of a failed authentication cannot keep the call's thread: with
    # the client's stream window closed gRPC cannot send the error, and the server cancels the call after
    # `handshake_timeout_milliseconds`.
    user = f"grpc_unread_error_{uuid.uuid4().hex}"  # No such user: a user without a password accepts any password.
    options = [("grpc.http2.lookahead_bytes", 0), ("grpc.http2.bdp_probe", 0)]
    with grpc.insecure_channel(
        f"{cluster.get_instance_ip('node_limits')}:{GRPC_PORT}", options=options
    ) as channel:
        grpc.channel_ready_future(channel).result(timeout=10)
        stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)
        # The response stream is not read, so the client opens no window for it.
        call = stub.ExecuteQueryWithStreamOutput(
            clickhouse_grpc_pb2.QueryInfo(query="SELECT 1", user_name=user), timeout=60
        )
        node_limits.wait_for_log_line(f"{user}: Authentication failed")
        wait_for_no_grpc_call_threads(node_limits, timeout=30)
        with pytest.raises(grpc.RpcError) as error:
            next(call)
        assert error.value.code() == grpc.StatusCode.CANCELLED


def test_streamed_input_after_first_query_info_has_no_timeout():
    # Only the first `QueryInfo` is bounded by `handshake_timeout_milliseconds`: an authenticated
    # call can send its input data as slowly as it needs.
    insert_id = f"grpc_slow_insert_{uuid.uuid4().hex}"
    send_second = Event()
    keep_silent = Event()

    def send_query_info():
        yield clickhouse_grpc_pb2.QueryInfo(
            query="INSERT INTO t FORMAT TabSeparated",
            query_id=insert_id,
            input_data=b"1\n",
            next_query_info=True,
        )
        send_second.wait()
        yield clickhouse_grpc_pb2.QueryInfo(input_data=b"2\n")

    def send_nothing():
        keep_silent.wait()
        yield from ()

    node_limits.query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    try:
        with create_channel(cluster.get_instance_ip("node_limits")) as channel:
            stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)
            insert = stub.ExecuteQueryWithStreamInput.future(
                send_query_info(), timeout=60
            )
            # The first `QueryInfo` of the INSERT has arrived and authenticated.
            deadline = time.time() + 30
            while (
                node_limits.query(
                    f"SELECT count() FROM system.processes WHERE query_id = '{insert_id}'"
                )
                != "1\n"
            ):
                assert time.time() < deadline, "The INSERT did not start"
                time.sleep(0.2)
            # This call starts after that `QueryInfo`, so once it is cancelled the INSERT has
            # waited for its next `QueryInfo` longer than the timeout.
            silent = stub.ExecuteQueryWithStreamInput.future(send_nothing(), timeout=60)
            with pytest.raises(grpc.RpcError) as error:
                silent.result()
            assert error.value.code() == grpc.StatusCode.CANCELLED
            send_second.set()
            result = insert.result()
            assert not result.HasField("exception")
        assert node_limits.query("SELECT a FROM t ORDER BY a") == "1\n2\n"
    finally:
        send_second.set()
        keep_silent.set()
        node_limits.query("DROP TABLE IF EXISTS t")


def test_calls_wait_for_a_connection_thread_then_are_refused():
    # `node_limits` serves at most `max_connections` = 4 connections and gRPC calls at a time, and
    # lets `listen_backlog` = 1 call wait for a thread. A native query and 3 gRPC calls take the 4
    # threads, so a gRPC call waits for a thread a native connection holds. No other TCP query can
    # run while the 4 threads are taken, so the server is queried only before and after that.
    tcp_hold_id = f"grpc_limits_tcp_hold_{uuid.uuid4().hex}"
    tcp_hold = node_limits.get_query_request(
        "SELECT number FROM system.numbers WHERE NOT ignore(sleepEachRow(0.1)) SETTINGS max_block_size = 1",
        query_id=tcp_hold_id,
    )
    # Polled over HTTP: with `listen_backlog` = 1 a native connection could refuse the native query.
    deadline = time.time() + 60
    while (
        node_limits.http_query(
            f"SELECT count() FROM system.processes WHERE query_id = '{tcp_hold_id}'"
        )
        != "1\n"
    ):
        assert time.time() < deadline, "The native query did not start"
        time.sleep(0.2)

    with create_channel(cluster.get_instance_ip("node_limits")) as channel:
        stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)
        holds = []
        try:
            for _ in range(3):
                hold = stub.ExecuteQueryWithStreamOutput(
                    clickhouse_grpc_pb2.QueryInfo(
                        query="SELECT number FROM system.numbers WHERE NOT ignore(sleepEachRow(0.1))",
                        settings={"max_block_size": "1", "interactive_delay": "100000"},
                        output_format="TabSeparated",
                    ),
                    timeout=120,
                )
                holds.append(hold)
                # A result is sent only by a running call, so this call has taken a thread.
                next(hold)

            waiting = stub.ExecuteQuery.future(
                clickhouse_grpc_pb2.QueryInfo(query="SELECT 5"), timeout=120
            )
            with pytest.raises(grpc.RpcError) as error:
                stub.ExecuteQuery(
                    clickhouse_grpc_pb2.QueryInfo(query="SELECT 6"), timeout=30
                )
            assert error.value.code() == grpc.StatusCode.CANCELLED
            node_limits.wait_for_log_line(
                r"Refusing call ExecuteQuery\(\): 1 calls wait for a thread"
            )
            assert not waiting.done()
        finally:
            for hold in holds:
                hold.cancel()
            node_limits.query(f"KILL QUERY WHERE query_id = '{tcp_hold_id}' SYNC")
            tcp_hold.get_answer_and_error()

        result = waiting.result()
        assert not result.HasField("exception")
        assert result.output == b"5\n"

    # The row appears with the first update of the asynchronous metrics.
    deadline = time.time() + 120
    while (
        int(
            node_limits.query(
                "SELECT value FROM system.asynchronous_metrics WHERE metric = 'GRPCRejectedConnections'"
            ).strip()
            or 0
        )
        < 1
    ):
        assert time.time() < deadline, "GRPCRejectedConnections is still 0"
        time.sleep(0.5)
    wait_for_no_grpc_call_threads(node_limits)


def test_waiting_call_is_dropped_at_shutdown():
    # A stopped gRPC listener drops the calls that wait for a thread, so they do not delay the shutdown.
    refused = int(node_limits.count_in_log("Refusing call ExecuteQuery"))
    try:
        with create_channel(cluster.get_instance_ip("node_limits")) as channel:
            stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)
            holds = []
            try:
                for _ in range(4):
                    hold = stub.ExecuteQueryWithStreamOutput(
                        clickhouse_grpc_pb2.QueryInfo(
                            query="SELECT number FROM system.numbers WHERE NOT ignore(sleepEachRow(0.1))",
                            settings={
                                "max_block_size": "1",
                                "interactive_delay": "100000",
                            },
                            output_format="TabSeparated",
                        ),
                        timeout=120,
                    )
                    holds.append(hold)
                    # A result is sent only by a running call, so this call has taken a thread.
                    next(hold)

                waiting = stub.ExecuteQuery.future(
                    clickhouse_grpc_pb2.QueryInfo(query="SELECT 5"), timeout=120
                )
                # The next call is refused only once `waiting` waits for a thread.
                with pytest.raises(grpc.RpcError) as error:
                    stub.ExecuteQuery(
                        clickhouse_grpc_pb2.QueryInfo(query="SELECT 6"), timeout=30
                    )
                assert error.value.code() == grpc.StatusCode.CANCELLED
                deadline = time.time() + 60
                while (
                    int(node_limits.count_in_log("Refusing call ExecuteQuery"))
                    != refused + 1
                ):
                    assert time.time() < deadline, "The refusal is not logged"
                    time.sleep(0.5)

                node_limits.exec_in_container(
                    [
                        "bash",
                        "-c",
                        f"kill -TERM {node_limits.get_process_pid('clickhouse server')}",
                    ],
                    user="root",
                )
                # The shutdown then cancels the queries of the holds: without the drop the waiting call would get a
                # thread and succeed.
                with pytest.raises(grpc.RpcError) as error:
                    waiting.result()
                assert error.value.code() == grpc.StatusCode.CANCELLED
            finally:
                for hold in holds:
                    hold.cancel()
        node_limits.wait_start_failed(30)
    finally:
        if node_limits.get_process_pid("clickhouse server") is not None:
            node_limits.stop_clickhouse(kill=True)
        node_limits.start_clickhouse()


def test_cancel_while_generating_output():
    def send_query_info():
        yield clickhouse_grpc_pb2.QueryInfo(
            query="SELECT number, sleep(0.2) FROM numbers(10) SETTINGS max_block_size=2"
        )
        time.sleep(0.5)
        yield clickhouse_grpc_pb2.QueryInfo(cancel=True)

    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    results = list(stub.ExecuteQueryWithStreamIO(send_query_info()))
    assert len(results) >= 1
    assert results[-1].cancelled == True
    output = b""
    for result in results:
        output += result.output
    # The exact number of rows emitted before the cancel takes effect depends on
    # how the server-side block production races against the cancel signal,
    # which is timing-sensitive under load. Verify cancellation interrupted the
    # query mid-stream by checking the output is a strict prefix of the full result.
    full_output = b"".join(b"%d\t0\n" % i for i in range(10))
    assert full_output.startswith(output), f"output not a prefix of full result: {output!r}"
    assert len(output) < len(full_output), "cancel did not interrupt: got the full result"


def test_compressed_output():
    query_info = clickhouse_grpc_pb2.QueryInfo(
        query="SELECT 0 FROM numbers(1000)", output_compression_type="lz4"
    )
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    result = stub.ExecuteQuery(query_info)
    assert lz4.frame.decompress(result.output) == (b"0\n") * 1000


def test_compressed_output_streaming():
    query_info = clickhouse_grpc_pb2.QueryInfo(
        query="SELECT 0 FROM numbers(100000)", output_compression_type="lz4"
    )
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    d_context = lz4.frame.create_decompression_context()
    data = b""
    for result in stub.ExecuteQueryWithStreamOutput(query_info):
        d1, _, _ = lz4.frame.decompress_chunk(d_context, result.output)
        data += d1
    assert data == (b"0\n") * 100000


def test_compressed_output_gzip():
    query_info = clickhouse_grpc_pb2.QueryInfo(
        query="SELECT 0 FROM numbers(1000)",
        output_compression_type="gzip",
        output_compression_level=6,
    )
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    result = stub.ExecuteQuery(query_info)
    assert gzip.decompress(result.output) == (b"0\n") * 1000


def test_compressed_totals_and_extremes():
    query("CREATE TABLE t (x UInt8, y UInt8) ENGINE = Memory")
    query("INSERT INTO t VALUES (1, 2), (2, 4), (3, 2), (3, 3), (3, 4)")
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    query_info = clickhouse_grpc_pb2.QueryInfo(
        query="SELECT sum(x), y FROM t GROUP BY y WITH TOTALS",
        output_compression_type="lz4",
    )
    result = stub.ExecuteQuery(query_info)
    assert lz4.frame.decompress(result.totals) == b"12\t0\n"
    query_info = clickhouse_grpc_pb2.QueryInfo(
        query="SELECT x, y FROM t",
        settings={"extremes": "1"},
        output_compression_type="lz4",
    )
    result = stub.ExecuteQuery(query_info)
    assert lz4.frame.decompress(result.extremes) == b"1\t2\n3\t4\n"


def test_compressed_insert_query_streaming():
    query("CREATE TABLE t (a UInt8) ENGINE = Memory")
    data = lz4.frame.compress(b"(1),(2),(3),(5),(4),(6),(7),(8),(9)")
    sz1 = len(data) // 3
    sz2 = len(data) // 3
    d1 = data[:sz1]
    d2 = data[sz1 : sz1 + sz2]
    d3 = data[sz1 + sz2 :]

    def send_query_info():
        yield clickhouse_grpc_pb2.QueryInfo(
            query="INSERT INTO t VALUES",
            input_data=d1,
            input_compression_type="lz4",
            next_query_info=True,
        )
        yield clickhouse_grpc_pb2.QueryInfo(input_data=d2, next_query_info=True)
        yield clickhouse_grpc_pb2.QueryInfo(input_data=d3)

    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    stub.ExecuteQueryWithStreamInput(send_query_info())
    assert query("SELECT a FROM t ORDER BY a") == "1\n2\n3\n4\n5\n6\n7\n8\n9\n"


def test_compressed_external_table():
    columns = [
        clickhouse_grpc_pb2.NameAndType(name="UserID", type="UInt64"),
        clickhouse_grpc_pb2.NameAndType(name="UserName", type="String"),
    ]
    d1 = lz4.frame.compress(b"1\tAlex\n2\tBen\n3\tCarl\n")
    d2 = gzip.compress(b"4,Daniel\n5,Ethan\n")
    ext1 = clickhouse_grpc_pb2.ExternalTable(
        name="ext1",
        columns=columns,
        data=d1,
        format="TabSeparated",
        compression_type="lz4",
    )
    ext2 = clickhouse_grpc_pb2.ExternalTable(
        name="ext2", columns=columns, data=d2, format="CSV", compression_type="gzip"
    )
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    query_info = clickhouse_grpc_pb2.QueryInfo(
        query="SELECT * FROM (SELECT * FROM ext1 UNION ALL SELECT * FROM ext2) ORDER BY UserID",
        external_tables=[ext1, ext2],
    )
    result = stub.ExecuteQuery(query_info)
    assert (
        result.output == b"1\tAlex\n"
        b"2\tBen\n"
        b"3\tCarl\n"
        b"4\tDaniel\n"
        b"5\tEthan\n"
    )


def test_compressed_external_table_snappy_framed():
    # A per-table `snappy_mode = 'framed'` in `external_table.settings()` must be honored when
    # decompressing the external table data. The server default is `basic` (Hadoop-block snappy),
    # so the framing-format payload below only decodes if the per-table setting is applied before
    # the decompression buffer is wrapped.
    columns = [
        clickhouse_grpc_pb2.NameAndType(name="UserID", type="UInt64"),
        clickhouse_grpc_pb2.NameAndType(name="UserName", type="String"),
    ]
    data = snappy.StreamCompressor().add_chunk(b"1\tAlex\n2\tBen\n3\tCarl\n")
    ext = clickhouse_grpc_pb2.ExternalTable(
        name="ext_snappy",
        columns=columns,
        data=data,
        format="TabSeparated",
        compression_type="snappy",
        settings={"snappy_mode": "framed"},
    )
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    query_info = clickhouse_grpc_pb2.QueryInfo(
        query="SELECT * FROM ext_snappy ORDER BY UserID",
        external_tables=[ext],
    )
    result = stub.ExecuteQuery(query_info)
    assert result.output == b"1\tAlex\n2\tBen\n3\tCarl\n"


def test_transport_compression():
    query_info = clickhouse_grpc_pb2.QueryInfo(
        query="SELECT 0 FROM numbers(1000000)",
        transport_compression_type="gzip",
        transport_compression_level=3,
    )
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    result = stub.ExecuteQuery(query_info)
    assert result.output == (b"0\n") * 1000000


def test_opentelemetry_context_propagation():
    trace_id = "80c190b5-9dc1-4eae-82b9-6c261438c817"
    parent_span_id = 123
    trace_state = "some custom state"
    trace_id_hex = trace_id.replace("-", "")
    parent_span_id_hex = f"{parent_span_id:0>16X}"
    metadata = [
        ("traceparent", f"00-{trace_id_hex}-{parent_span_id_hex}-01"),
        ("tracestate", trace_state),
    ]
    stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(main_channel)
    query_info = clickhouse_grpc_pb2.QueryInfo(query="SELECT 1")
    result = stub.ExecuteQuery(query_info, metadata=metadata)
    assert result.output == b"1\n"
    node.query("SYSTEM FLUSH LOGS")
    assert (
        node.query(
            f"SELECT attribute['db.statement'], attribute['clickhouse.tracestate'] FROM system.opentelemetry_span_log "
            f"WHERE trace_id='{trace_id}' AND operation_name='query'"
        )
        == "SELECT 1\tsome custom state\n"
    )


def test_restart():
    assert query("SELECT 1") == "1\n"
    node.restart_clickhouse()
    assert query("SELECT 2") == "2\n"
