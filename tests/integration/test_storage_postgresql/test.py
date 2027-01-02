import logging
import os
import time
from multiprocessing.dummy import Pool

import pytest

from helpers.cluster import ClickHouseCluster, get_docker_compose_path, run_and_check
from helpers.config_cluster import pg_pass
from helpers.postgres_utility import get_postgres_conn

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/named_collections.xml"],
    user_configs=["configs/users.xml"],
    with_postgres=True,
    with_zookeeper=True,
    macros={"shard": 1, "replica": 1},
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/named_collections.xml"],
    user_configs=["configs/settings.xml", "configs/users.xml"],
    with_postgres_cluster=True,
    with_zookeeper=True,
    macros={"shard": 1, "replica": 2},
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        node1.query("CREATE DATABASE test")
        node2.query("CREATE DATABASE test")
        # Wait for the PostgreSQL handler to start.
        # cluster.start waits until port 9000 becomes accessible.
        # Server opens the PostgreSQL compatibility port a bit later.
        node1.wait_for_log_line("PostgreSQL compatibility protocol")
        yield cluster

    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def setup_teardown():
    print("PostgreSQL is available - running test")
    yield  # run test
    node1.query("DROP DATABASE test")
    node1.query("CREATE DATABASE test")


@pytest.fixture(scope="module")
def postgres13(started_cluster):
    """A PostgreSQL 13 server in the cluster's network, started only for the tests that request it."""
    compose = os.path.join(get_docker_compose_path(), "docker_compose_postgres_13.yml")
    try:
        run_and_check(started_cluster.compose_cmd("-f", compose, "up", "-d", "--no-build"))
        ip = started_cluster.get_instance_ip("postgres13")
        deadline = time.time() + 120
        while True:  # the image restarts the server once after initdb
            try:
                conn = get_postgres_conn(ip, 5432)
                break
            except Exception:
                if time.time() > deadline:
                    raise
                time.sleep(0.5)
        yield conn
        conn.close()
    finally:
        run_and_check(started_cluster.compose_cmd("-f", compose, "rm", "--stop", "--force", "-v"))


def test_postgres_select_insert(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    table_name = "test_many"
    table = f"""postgresql('{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres', '{table_name}', 'postgres', '{pg_pass}')"""
    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
    cursor.execute(f"CREATE TABLE {table_name} (a integer, b text, c integer)")

    node1.query(
        f"""
        INSERT INTO TABLE FUNCTION {table}
        SELECT number, concat('name_', toString(number)), 3 from numbers(10000)"""
    )
    check1 = f"SELECT count() FROM {table}"
    check2 = f"SELECT Sum(c) FROM {table}"
    check3 = f"SELECT count(c) FROM {table} WHERE a % 2 == 0"
    check4 = f"SELECT count() FROM {table} WHERE b LIKE concat('name_', toString(1))"
    assert (node1.query(check1)).rstrip() == "10000"
    assert (node1.query(check2)).rstrip() == "30000"
    assert (node1.query(check3)).rstrip() == "5000"
    assert (node1.query(check4)).rstrip() == "1"

    node1.query(
        f"""
        INSERT INTO TABLE FUNCTION {table}
        SELECT number, concat('name_', toString(number)), 3 from numbers(1000000)"""
    )
    check1 = f"SELECT count() FROM {table}"
    check2 = f"SELECT count() FROM (SELECT * FROM {table} LIMIT 10)"
    assert (node1.query(check1)).rstrip() == "1010000"
    assert (node1.query(check2)).rstrip() == "10"

    cursor.execute(f"DROP TABLE {table_name} ")


def test_postgres_addresses_expr(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    table_name = "test_table"
    table = """postgresql(`postgres5`)"""
    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
    cursor.execute(f"CREATE TABLE {table_name} (a integer, b text, c integer)")

    node1.query(
        f"""
        INSERT INTO TABLE FUNCTION {table}
        SELECT number, concat('name_', toString(number)), 3 from numbers(10000)"""
    )
    check1 = f"SELECT count() FROM {table}"
    check2 = f"SELECT Sum(c) FROM {table}"
    check3 = f"SELECT count(c) FROM {table} WHERE a % 2 == 0"
    check4 = f"SELECT count() FROM {table} WHERE b LIKE concat('name_', toString(1))"
    assert (node1.query(check1)).rstrip() == "10000"
    assert (node1.query(check2)).rstrip() == "30000"
    assert (node1.query(check3)).rstrip() == "5000"
    assert (node1.query(check4)).rstrip() == "1"

    cursor.execute(f"DROP TABLE {table_name} ")


def test_postgres_conversions(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_types")
    cursor.execute("DROP TABLE IF EXISTS test_array_dimensions")

    cursor.execute(
        """CREATE TABLE test_types (
        a smallint, b integer, c bigint, d real, e double precision, f serial, g bigserial,
        h timestamp, i date, j decimal(5, 3), k numeric, l boolean, "M" integer)"""
    )
    node1.query(
        f"""
        INSERT INTO TABLE FUNCTION postgresql('postgres1:5432', 'postgres', 'test_types', 'postgres', '{pg_pass}') VALUES
        (-32768, -2147483648, -9223372036854775808, 1.12345, 1.1234567890, 2147483647, 9223372036854775807, '2000-05-12 12:12:12.012345', '2000-05-12', 22.222, 22.222, 1, 42)"""
    )
    result = node1.query(
        f"""
        SELECT a, b, c, d, e, f, g, h, i, j, toDecimal128(k, 3), l, "M" FROM postgresql('postgres1:5432', 'postgres', 'test_types', 'postgres', '{pg_pass}')"""
    )
    assert (
        result
        == "-32768\t-2147483648\t-9223372036854775808\t1.12345\t1.123456789\t2147483647\t9223372036854775807\t2000-05-12 12:12:12.012345\t2000-05-12\t22.222\t22.222\t1\t42\n"
    )

    cursor.execute(
        "INSERT INTO test_types (l) VALUES (TRUE), (true), ('yes'), ('y'), ('1');"
    )
    cursor.execute(
        "INSERT INTO test_types (l) VALUES (FALSE), (false), ('no'), ('off'), ('0');"
    )
    expected = "1\n1\n1\n1\n1\n1\n0\n0\n0\n0\n0\n"
    result = node1.query(
        f"""SELECT l FROM postgresql('postgres1:5432', 'postgres', 'test_types', 'postgres', '{pg_pass}')"""
    )
    assert result == expected

    cursor.execute(
        """CREATE TABLE IF NOT EXISTS test_array_dimensions
           (
                a Date[] NOT NULL,                          -- Date32
                b Timestamp[] NOT NULL,                     -- DateTime64(6)
                c real[][] NOT NULL,                        -- Float32
                d double precision[][] NOT NULL,            -- Float64
                e decimal(5, 5)[][][] NOT NULL,             -- Decimal32
                f integer[][][] NOT NULL,                   -- Int32
                g Text[][][][][] NOT NULL,                  -- String
                h Integer[][][],                            -- Nullable(Int32)
                i Char(2)[][][][],                          -- Nullable(String)
                j Char(2)[],                                -- Nullable(String)
                k UUID[],                                   -- Nullable(UUID)
                l UUID[][],                                 -- Nullable(UUID)
                "M" integer[] NOT NULL                      -- Int32 (mixed-case identifier)
           )"""
    )

    result = node1.query(
        f"""
        DESCRIBE TABLE postgresql('postgres1:5432', 'postgres', 'test_array_dimensions', 'postgres', '{pg_pass}')"""
    )
    expected = (
        "a\tArray(Date32)\t\t\t\t\t\n"
        "b\tArray(DateTime64(6))\t\t\t\t\t\n"
        "c\tArray(Array(Float32))\t\t\t\t\t\n"
        "d\tArray(Array(Float64))\t\t\t\t\t\n"
        "e\tArray(Array(Array(Decimal(5, 5))))\t\t\t\t\t\n"
        "f\tArray(Array(Array(Int32)))\t\t\t\t\t\n"
        "g\tArray(Array(Array(Array(Array(String)))))\t\t\t\t\t\n"
        "h\tArray(Array(Array(Nullable(Int32))))\t\t\t\t\t\n"
        "i\tArray(Array(Array(Array(Nullable(String)))))\t\t\t\t\t\n"
        "j\tArray(Nullable(String))\t\t\t\t\t\n"
        "k\tArray(Nullable(UUID))\t\t\t\t\t\n"
        "l\tArray(Array(Nullable(UUID)))\t\t\t\t\t\n"
        "M\tArray(Int32)"
        ""
    )
    assert result.rstrip() == expected

    node1.query(
        f"INSERT INTO TABLE FUNCTION postgresql('postgres1:5432', 'postgres', 'test_array_dimensions', 'postgres', '{pg_pass}') "
        "VALUES ("
        "['2000-05-12', '2000-05-12'], "
        "['2000-05-12 12:12:12.012345', '2000-05-12 12:12:12.012345'], "
        "[[1.12345], [1.12345], [1.12345]], "
        "[[1.1234567891], [1.1234567891], [1.1234567891]], "
        "[[[0.11111, 0.11111]], [[0.22222, 0.22222]], [[0.33333, 0.33333]]], "
        "[[[1, 1], [1, 1]], [[3, 3], [3, 3]], [[4, 4], [5, 5]]], "
        "[[[[['winx', 'winx', 'winx']]]]], "
        "[[[1, NULL], [NULL, 1]], [[NULL, NULL], [NULL, NULL]], [[4, 4], [5, 5]]], "
        "[[[[NULL]]]], "
        "[], "
        "['2a0c0bfc-4fec-4e32-ae3a-7fc8eea6626a', '42209d53-d641-4d73-a8b6-c038db1e75d6', NULL], "
        "[[NULL, '42209d53-d641-4d73-a8b6-c038db1e75d6'], ['2a0c0bfc-4fec-4e32-ae3a-7fc8eea6626a', NULL], [NULL, NULL]],"
        "[42, 42, 42]"
        ")"
    )

    result = node1.query(
        f"""
        SELECT * FROM postgresql('postgres1:5432', 'postgres', 'test_array_dimensions', 'postgres', '{pg_pass}')"""
    )
    expected = (
        "['2000-05-12','2000-05-12']\t"
        "['2000-05-12 12:12:12.012345','2000-05-12 12:12:12.012345']\t"
        "[[1.12345],[1.12345],[1.12345]]\t"
        "[[1.1234567891],[1.1234567891],[1.1234567891]]\t"
        "[[[0.11111,0.11111]],[[0.22222,0.22222]],[[0.33333,0.33333]]]\t"
        "[[[1,1],[1,1]],[[3,3],[3,3]],[[4,4],[5,5]]]\t"
        "[[[[['winx','winx','winx']]]]]\t"
        "[[[1,NULL],[NULL,1]],[[NULL,NULL],[NULL,NULL]],[[4,4],[5,5]]]\t"
        "[[[[NULL]]]]\t"
        "[]\t"
        "['2a0c0bfc-4fec-4e32-ae3a-7fc8eea6626a','42209d53-d641-4d73-a8b6-c038db1e75d6',NULL]\t"
        "[[NULL,'42209d53-d641-4d73-a8b6-c038db1e75d6'],['2a0c0bfc-4fec-4e32-ae3a-7fc8eea6626a',NULL],[NULL,NULL]]\t"
        "[42,42,42]\n"
    )
    assert result == expected

    cursor.execute("DROP TABLE test_types")
    cursor.execute("DROP TABLE test_array_dimensions")


def test_postgres_array_ndim_error_messges(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()

    # cleanup
    cursor.execute("DROP VIEW  IF EXISTS array_ndim_view;")
    cursor.execute("DROP TABLE IF EXISTS array_ndim_table;")

    # setup
    cursor.execute(
        'CREATE TABLE array_ndim_table (x INTEGER, "Mixed-case with spaces" INTEGER[]);'
    )
    cursor.execute("CREATE VIEW  array_ndim_view AS SELECT * FROM array_ndim_table;")
    describe_table = f"""
    DESCRIBE TABLE postgresql(
        'postgres1:5432', 'postgres', 'array_ndim_view',
        'postgres', '{pg_pass}'
    )
    """

    # View with array column cannot be empty. Should throw a useful error message.
    # (Cannot infer array dimension.)
    try:
        node1.query(describe_table)
        assert False
    except Exception as error:
        assert (
            "PostgreSQL relation containing arrays cannot be empty: array_ndim_view"
            in str(error)
        )

    # View cannot have empty array. Should throw useful error message.
    # (Cannot infer array dimension.)
    cursor.execute("TRUNCATE array_ndim_table;")
    cursor.execute("INSERT INTO array_ndim_table VALUES (1234, '{}');")
    try:
        node1.query(describe_table)
        assert False
    except Exception as error:
        assert (
            'PostgreSQL cannot infer dimensions of an empty array: array_ndim_view."Mixed-case with spaces". Make sure no empty array values in the first row'
            in str(error)
        )

    # View cannot have NULL array value. Should throw useful error message.
    cursor.execute("TRUNCATE array_ndim_table;")
    cursor.execute("INSERT INTO array_ndim_table VALUES (1234, NULL);")
    try:
        node1.query(describe_table)
        assert False
    except Exception as error:
        assert (
            'PostgreSQL array cannot be NULL: array_ndim_view."Mixed-case with spaces"'
            in str(error)
        )

    # cleanup
    cursor.execute("DROP VIEW  IF EXISTS array_ndim_view;")
    cursor.execute("DROP TABLE IF EXISTS array_ndim_table;")


def test_non_default_schema(started_cluster):
    node1.query("DROP TABLE IF EXISTS test_pg_table_schema")
    node1.query("DROP TABLE IF EXISTS test_pg_table_schema_with_dots")

    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP SCHEMA IF EXISTS test_schema CASCADE")
    cursor.execute('DROP SCHEMA IF EXISTS "test.nice.schema" CASCADE')

    cursor.execute("CREATE SCHEMA test_schema")
    cursor.execute("CREATE TABLE test_schema.test_table (a integer)")
    cursor.execute(
        "INSERT INTO test_schema.test_table SELECT i FROM generate_series(0, 99) as t(i)"
    )

    node1.query(
        f"""
        CREATE TABLE test.test_pg_table_schema (a UInt32)
        ENGINE PostgreSQL('postgres1:5432', 'postgres', 'test_table', 'postgres', '{pg_pass}', 'test_schema');
    """
    )

    result = node1.query("SELECT * FROM test.test_pg_table_schema")
    expected = node1.query("SELECT number FROM numbers(100)")
    assert result == expected

    parameters = f"'postgres1:5432', 'postgres', 'test_table', 'postgres', '{pg_pass}', 'test_schema'"
    table_function = f"postgresql({parameters})"
    table_engine = f"PostgreSQL({parameters})"
    result = node1.query(f"SELECT * FROM {table_function}")
    assert result == expected

    cursor.execute('''CREATE SCHEMA "test.nice.schema"''')
    cursor.execute("""CREATE TABLE "test.nice.schema"."test.nice.table" (a integer)""")
    cursor.execute(
        'INSERT INTO "test.nice.schema"."test.nice.table" SELECT i FROM generate_series(0, 99) as t(i)'
    )

    node1.query(
        f"""
        CREATE TABLE test.test_pg_table_schema_with_dots (a UInt32)
        ENGINE PostgreSQL('postgres1:5432', 'postgres', 'test.nice.table', 'postgres', '{pg_pass}', 'test.nice.schema');
    """
    )
    result = node1.query("SELECT * FROM test.test_pg_table_schema_with_dots")
    assert result == expected

    cursor.execute(
        'INSERT INTO "test_schema"."test_table" SELECT i FROM generate_series(100, 199) as t(i)'
    )
    result = node1.query(f"SELECT * FROM {table_function}")
    expected = node1.query("SELECT number FROM numbers(200)")
    assert result == expected

    node1.query(f"CREATE TABLE test.test_pg_auto_schema_engine ENGINE={table_engine}")
    node1.query(f"CREATE TABLE test.test_pg_auto_schema_function AS {table_function}")

    expected = "a\tNullable(Int32)\t\t\t\t\t\n"
    assert node1.query("DESCRIBE TABLE test.test_pg_auto_schema_engine") == expected
    assert node1.query("DESCRIBE TABLE test.test_pg_auto_schema_function") == expected

    cursor.execute("DROP SCHEMA test_schema CASCADE")
    cursor.execute('DROP SCHEMA "test.nice.schema" CASCADE')
    node1.query("DROP TABLE test.test_pg_table_schema")
    node1.query("DROP TABLE test.test_pg_table_schema_with_dots")
    node1.query("DROP TABLE test.test_pg_auto_schema_engine")
    node1.query("DROP TABLE test.test_pg_auto_schema_function")


def test_concurrent_queries(started_cluster):
    conn = get_postgres_conn(
        started_cluster.postgres_ip, started_cluster.postgres_port, database=False
    )
    cursor = conn.cursor()
    database_name = "concurrent_test"

    cursor.execute(f"DROP DATABASE IF EXISTS {database_name}")
    cursor.execute(f"CREATE DATABASE {database_name}")
    conn = get_postgres_conn(
        started_cluster.postgres_ip,
        started_cluster.postgres_port,
        database=True,
        database_name=database_name,
    )
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test_table (key integer, value integer)")

    node1.query(
        f"""
        CREATE TABLE test.test_table (key UInt32, value UInt32)
        ENGINE = PostgreSQL(postgres1, database='{database_name}', table='test_table')
    """
    )

    node1.query(
        f"""
        CREATE TABLE test.stat (numbackends UInt32, datname String)
        ENGINE = PostgreSQL(postgres1, database='{database_name}', table='pg_stat_database')
    """
    )

    def node_select(_):
        for i in range(5):
            node1.query("SELECT * FROM test.test_table", user="default")

    def node_insert(_):
        for i in range(5):
            node1.query(
                "INSERT INTO test.test_table SELECT number, number FROM numbers(100)",
                user="default",
            )

    def node_insert_select(_):
        for i in range(5):
            node1.query(
                "INSERT INTO test.test_table SELECT number, number FROM numbers(100)",
                user="default",
            )
            node1.query(
                "SELECT * FROM test.test_table LIMIT 100", user="default"
            )

    busy_pool = Pool(30)
    p = busy_pool.map_async(node_select, range(30))
    p.wait()

    count = int(
        node1.query(
            f"SELECT numbackends FROM test.stat WHERE datname = '{database_name}'"
        )
    )
    print(count)
    assert count <= 18  # 16 for test.test_table + 1 for conn + 1 for test.stat

    busy_pool = Pool(30)
    p = busy_pool.map_async(node_insert, range(30))
    p.wait()

    count = int(
        node1.query(
            f"SELECT numbackends FROM test.stat WHERE datname = '{database_name}'"
        )
    )
    print(count)
    assert count <= 19  # 16 for test.test_table + 1 for conn + at most 2 for test.stat

    busy_pool = Pool(30)
    p = busy_pool.map_async(node_insert_select, range(30))
    p.wait()

    count = int(
        node1.query(
            f"SELECT numbackends FROM test.stat WHERE datname = '{database_name}'"
        )
    )
    print(count)
    assert count <= 20  # 16 for test.test_table + 1 for conn + at most 3 for test.stat

    node1.query("DROP TABLE test.test_table;")
    node1.query("DROP TABLE test.stat;")


def test_datetime_with_timezone(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_timezone")
    node1.query("DROP TABLE IF EXISTS test.test_timezone")
    cursor.execute(
        "CREATE TABLE test_timezone (ts timestamp without time zone, ts_z timestamp with time zone)"
    )
    cursor.execute(
        "insert into test_timezone select '2014-04-04 20:00:00', '2014-04-04 20:00:00'::timestamptz at time zone 'America/New_York';"
    )
    cursor.execute("select * from test_timezone")
    result = cursor.fetchall()[0]
    logging.debug(f"{result[0]}, {str(result[1])[:-6]}")
    node1.query(
        f"create table test.test_timezone ( ts DateTime, ts_z DateTime('America/New_York')) ENGINE PostgreSQL('postgres1:5432', 'postgres', 'test_timezone', 'postgres', '{pg_pass}');"
    )
    assert node1.query("select ts from test.test_timezone").strip() == str(result[0])
    # [:-6] because 2014-04-04 16:00:00+00:00 -> 2014-04-04 16:00:00
    assert (
        node1.query("select ts_z from test.test_timezone").strip()
        == str(result[1])[:-6]
    )
    assert (
        node1.query("select * from test.test_timezone")
        == "2014-04-04 20:00:00\t2014-04-04 16:00:00\n"
    )
    cursor.execute("DROP TABLE test_timezone")
    node1.query("DROP TABLE test.test_timezone")


def test_postgres_ndim(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()

    cursor.execute("DROP TABLE IF EXISTS arr1, arr2")

    cursor.execute("CREATE TABLE arr1 (a Integer[])")
    cursor.execute("INSERT INTO arr1 SELECT '{{1}, {2}}'")

    # The point is in creating a table via 'as select *', in postgres att_ndim will not be correct in this case.
    cursor.execute("CREATE TABLE arr2 AS SELECT * FROM arr1")
    cursor.execute(
        "SELECT attndims AS dims FROM pg_attribute WHERE attrelid = 'arr2'::regclass; "
    )
    result = cursor.fetchall()[0]
    assert int(result[0]) == 0

    result = node1.query(
        f"""SELECT toTypeName(a) FROM postgresql('postgres1:5432', 'postgres', 'arr2', 'postgres', '{pg_pass}')"""
    )
    assert result.strip() == "Array(Array(Nullable(Int32)))"
    cursor.execute("DROP TABLE arr1, arr2")

    cursor.execute("DROP SCHEMA IF EXISTS ndim_schema CASCADE")
    cursor.execute("CREATE SCHEMA ndim_schema")
    cursor.execute("CREATE TABLE ndim_schema.arr1 (a integer[])")
    cursor.execute("INSERT INTO ndim_schema.arr1 SELECT '{{1}, {2}}'")
    # The point is in creating a table via 'as select *', in postgres att_ndim will not be correct in this case.
    cursor.execute("CREATE TABLE ndim_schema.arr2 AS SELECT * FROM ndim_schema.arr1")
    result = node1.query(
        """SELECT toTypeName(a) FROM postgresql(postgres1, schema='ndim_schema', table='arr2')"""
    )
    assert result.strip() == "Array(Array(Nullable(Int32)))"

    cursor.execute("DROP TABLE ndim_schema.arr1, ndim_schema.arr2")
    cursor.execute("DROP SCHEMA ndim_schema CASCADE")


def test_postgres_ndim_out_of_range(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()

    cursor.execute("DROP TABLE IF EXISTS arr_bad_ndim")
    cursor.execute("CREATE TABLE arr_bad_ndim (a integer[])")
    cursor.execute("INSERT INTO arr_bad_ndim SELECT '{{1}, {2}}'")

    def query_type():
        return node1.query_and_get_error(
            f"""SELECT toTypeName(a) FROM postgresql('postgres1:5432', 'postgres', 'arr_bad_ndim', 'postgres', '{pg_pass}')"""
        )

    # PostgreSQL never reports more than 6 dimensions by itself, so emulate a misbehaving server
    # by editing the catalog directly (the connection is a superuser).
    cursor.execute(
        "UPDATE pg_attribute SET attndims = 30000 WHERE attrelid = 'arr_bad_ndim'::regclass AND attname = 'a'"
    )
    error = query_type()
    assert "INCORRECT_DATA" in error, error
    assert "unsupported number of dimensions" in error, error

    cursor.execute("DROP TABLE arr_bad_ndim")


def test_postgres_on_conflict(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    table = "test_conflict"
    cursor.execute(f"DROP TABLE IF EXISTS {table}")
    cursor.execute(f"CREATE TABLE {table} (a integer PRIMARY KEY, b text, c integer)")

    node1.query(
        f"""
        CREATE TABLE test.test_conflict (a UInt32, b String, c Int32)
        ENGINE PostgreSQL('postgres1:5432', 'postgres', 'test_conflict', 'postgres', '{pg_pass}', '', 'ON CONFLICT DO NOTHING');
    """
    )
    node1.query(
        f""" INSERT INTO test.{table} SELECT number, concat('name_', toString(number)), 3 from numbers(100)"""
    )
    node1.query(
        f""" INSERT INTO test.{table} SELECT number, concat('name_', toString(number)), 4 from numbers(100)"""
    )

    check1 = f"SELECT count() FROM test.{table}"
    assert (node1.query(check1)).rstrip() == "100"

    table_func = f"""postgresql('{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres', '{table}', 'postgres', '{pg_pass}', '', 'ON CONFLICT DO NOTHING')"""
    node1.query(
        f"""INSERT INTO TABLE FUNCTION {table_func} SELECT number, concat('name_', toString(number)), 3 from numbers(100)"""
    )
    node1.query(
        f"""INSERT INTO TABLE FUNCTION {table_func} SELECT number, concat('name_', toString(number)), 3 from numbers(100)"""
    )

    check1 = f"SELECT count() FROM test.{table}"
    assert (node1.query(check1)).rstrip() == "100"

    cursor.execute(f"DROP TABLE {table} ")


def test_postgres_on_conflict_mixed_case_identifiers(started_cluster):
    # PostgreSQL folds unquoted identifiers to lowercase, so the generated
    # INSERT ... ON CONFLICT statement must quote schema, table and column names.
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute('DROP SCHEMA IF EXISTS "MixedCaseSchema" CASCADE')
    cursor.execute('CREATE SCHEMA "MixedCaseSchema"')
    cursor.execute(
        """
        CREATE TABLE "MixedCaseSchema"."MixedCaseTable" (
            "Key" text,
            "SubKey" text,
            "IntValue" integer,
            "TextValue" text,
            PRIMARY KEY ("Key", "SubKey")
        )
        """
    )
    cursor.execute(
        """INSERT INTO "MixedCaseSchema"."MixedCaseTable" VALUES ('x', 'a', NULL, NULL)"""
    )

    on_conflict = 'ON CONFLICT ("Key", "SubKey") DO UPDATE SET "IntValue" = EXCLUDED."IntValue", "TextValue" = EXCLUDED."TextValue"'
    node1.query(
        f"""
        CREATE TABLE test.test_conflict_mixed_case (Key String, SubKey String, IntValue Int32, TextValue String)
        ENGINE PostgreSQL('postgres1:5432', 'postgres', 'MixedCaseTable', 'postgres', '{pg_pass}', 'MixedCaseSchema', '{on_conflict}');
    """
    )
    node1.query(
        "INSERT INTO test.test_conflict_mixed_case VALUES ('x', 'a', 500, 'first'), ('x', 'b', 501, 'second')"
    )

    table_func = f"""postgresql('{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres', 'MixedCaseTable', 'postgres', '{pg_pass}', 'MixedCaseSchema', '{on_conflict}')"""
    node1.query(
        f"INSERT INTO TABLE FUNCTION {table_func} VALUES ('x', 'b', 502, 'third')"
    )

    cursor.execute(
        'SELECT "Key", "SubKey", "IntValue", "TextValue" FROM "MixedCaseSchema"."MixedCaseTable" ORDER BY "SubKey" ASC'
    )
    assert cursor.fetchall() == [
        ("x", "a", 500, "first"),
        ("x", "b", 502, "third"),
    ]

    assert node1.query(
        "SELECT Key, SubKey, IntValue, TextValue FROM test.test_conflict_mixed_case ORDER BY SubKey ASC"
    ) == "x\ta\t500\tfirst\nx\tb\t502\tthird\n"

    node1.query("DROP TABLE test.test_conflict_mixed_case")
    cursor.execute('DROP SCHEMA "MixedCaseSchema" CASCADE')


def test_predefined_connection_configuration(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_table")
    cursor.execute("CREATE TABLE test_table (a integer PRIMARY KEY, b integer)")

    node1.query(
        """
        DROP TABLE IF EXISTS test.test_table;
        CREATE TABLE test.test_table (a UInt32, b Int32)
        ENGINE PostgreSQL(postgres1);
    """
    )
    node1.query(
        """ INSERT INTO test.test_table SELECT number, number from numbers(100)"""
    )
    assert node1.query("SELECT count() FROM test.test_table").rstrip() == "100"

    node1.query(
        """
        DROP TABLE test.test_table;
        CREATE TABLE test.test_table (a UInt32, b Int32)
        ENGINE PostgreSQL(postgres1, on_conflict='ON CONFLICT DO NOTHING');
    """
    )
    node1.query(
        """ INSERT INTO test.test_table SELECT number, number from numbers(100)"""
    )
    node1.query(
        """ INSERT INTO test.test_table SELECT number, number from numbers(100)"""
    )
    assert node1.query("SELECT count() FROM test.test_table").rstrip() == "100"

    node1.query("DROP TABLE test.test_table;")
    node1.query_and_get_error(
        """
        CREATE TABLE test.test_table (a UInt32, b Int32)
        ENGINE PostgreSQL(postgres1, 'ON CONFLICT DO NOTHING');
    """
    )
    node1.query_and_get_error(
        """
        CREATE TABLE test.test_table (a UInt32, b Int32)
        ENGINE PostgreSQL(postgres2);
    """
    )
    node1.query_and_get_error(
        """
        CREATE TABLE test.test_table (a UInt32, b Int32)
        ENGINE PostgreSQL(unknown_collection);
    """
    )

    node1.query(
        """
        CREATE TABLE test.test_table (a UInt32, b Int32)
        ENGINE PostgreSQL(postgres1, port=5432, database='postgres', table='test_table');
    """
    )
    assert node1.query("SELECT count() FROM test.test_table").rstrip() == "100"

    node1.query(
        """
        DROP TABLE test.test_table;
        CREATE TABLE test.test_table (a UInt32, b Int32)
        ENGINE PostgreSQL(postgres3, port=5432);
    """
    )
    assert node1.query("SELECT count() FROM test.test_table").rstrip() == "100"

    assert node1.query("SELECT count() FROM postgresql(postgres1)").rstrip() == "100"
    node1.query(
        "INSERT INTO TABLE FUNCTION postgresql(postgres1, on_conflict='ON CONFLICT DO NOTHING') SELECT number, number from numbers(100)"
    )
    assert node1.query("SELECT count() FROM postgresql(postgres1)").rstrip() == "100"

    cursor.execute("DROP SCHEMA IF EXISTS test_schema CASCADE")
    cursor.execute("CREATE SCHEMA test_schema")
    cursor.execute("CREATE TABLE test_schema.test_table (a integer)")
    node1.query(
        "INSERT INTO TABLE FUNCTION postgresql(postgres1, schema='test_schema', on_conflict='ON CONFLICT DO NOTHING') SELECT number from numbers(200)"
    )
    assert (
        node1.query(
            "SELECT count() FROM postgresql(postgres1, schema='test_schema')"
        ).rstrip()
        == "200"
    )

    cursor.execute("DROP SCHEMA test_schema CASCADE")
    cursor.execute("DROP TABLE test_table ")


def test_where_false(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test")
    cursor.execute("CREATE TABLE test (a Integer)")
    cursor.execute("INSERT INTO test SELECT 1")

    result = node1.query(
        f"SELECT count() FROM postgresql('postgres1:5432', 'postgres', 'test', 'postgres', '{pg_pass}') WHERE 1=0"
    )
    assert int(result) == 0
    result = node1.query(
        f"SELECT count() FROM postgresql('postgres1:5432', 'postgres', 'test', 'postgres', '{pg_pass}') WHERE 0"
    )
    assert int(result) == 0
    result = node1.query(
        f"SELECT count() FROM postgresql('postgres1:5432', 'postgres', 'test', 'postgres', '{pg_pass}') WHERE 1=1"
    )
    assert int(result) == 1
    cursor.execute("DROP TABLE test")


def test_datetime64(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("drop table if exists test")
    cursor.execute("create table test (ts timestamp)")
    cursor.execute("insert into test select '1960-01-01 20:00:00';")

    result = node1.query("select * from postgresql(postgres1, table='test')")
    assert result.strip() == "1960-01-01 20:00:00.000000"


def test_uuid(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("drop table if exists test")
    cursor.execute("create table test (u uuid)")
    cursor.execute("""CREATE EXTENSION IF NOT EXISTS "uuid-ossp";""")
    cursor.execute("insert into test select uuid_generate_v1();")

    result = node1.query(
        "select toTypeName(u) from postgresql(postgres1, table='test')"
    )
    assert result.strip() == "Nullable(UUID)"


def test_auto_close_connection(started_cluster):
    conn = get_postgres_conn(
        started_cluster.postgres_ip, started_cluster.postgres_port, database=False
    )
    cursor = conn.cursor()
    database_name = "auto_close_connection_test"

    cursor.execute(f"DROP DATABASE IF EXISTS {database_name}")
    cursor.execute(f"CREATE DATABASE {database_name}")
    conn = get_postgres_conn(
        started_cluster.postgres_ip,
        started_cluster.postgres_port,
        database=True,
        database_name=database_name,
    )
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE test_table (key integer, value integer)")

    node2.query(
        f"""
        CREATE TABLE test.test_table (key UInt32, value UInt32)
        ENGINE = PostgreSQL(postgres1, database='{database_name}', table='test_table')
    """
    )

    node2.query(
        "INSERT INTO test.test_table SELECT number, number FROM numbers(1000)",
        user="default",
    )

    node2.query("SELECT * FROM test.test_table LIMIT 100", user="default")

    node2.query(
        f"""
        CREATE TABLE test.stat (numbackends UInt32, datname String)
        ENGINE = PostgreSQL(postgres1, database='{database_name}', table='pg_stat_database')
    """
    )

    # Wait for auto-close to take effect (connections may still be closing under TSAN)
    for _ in range(20):
        count = int(
            node2.query(
                f"SELECT numbackends FROM test.stat WHERE datname = '{database_name}'"
            )
        )
        if count <= 2:
            break
        time.sleep(0.5)

    # Connection from python + pg_stat table also has a connection at the moment of current query
    assert count == 2

    node2.query("DROP TABLE test.stat")
    node2.query("DROP TABLE test.test_table")


def test_literal_escaping(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS escaping")
    cursor.execute("CREATE TABLE escaping(text varchar(255))")
    node1.query(
        f"CREATE TABLE default.escaping (text String) ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'escaping', 'postgres', '{pg_pass}')"
    )
    node1.query("SELECT * FROM escaping WHERE text = ''''")  # ' -> ''
    node1.query("SELECT * FROM escaping WHERE text = '\\''")  # ' -> ''
    node1.query("SELECT * FROM escaping WHERE text = '\\\\\\''")  # \' -> \''
    node1.query("SELECT * FROM escaping WHERE text = '\\\\\\''")  # \' -> \''
    node1.query("SELECT * FROM escaping WHERE text like '%a''a%'")  # %a'a% -> %a''a%
    node1.query("SELECT * FROM escaping WHERE text like '%a\\'a%'")  # %a'a% -> %a''a%
    cursor.execute("DROP TABLE escaping")
    node1.query("DROP TABLE default.escaping")


def test_filter_pushdown(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("CREATE SCHEMA test_filter_pushdown")
    cursor.execute(
        "CREATE TABLE test_filter_pushdown.test_table (id integer, value integer)"
    )
    cursor.execute(
        "INSERT INTO test_filter_pushdown.test_table VALUES (1, 10), (1, 110), (2, 0), (3, 33), (4, 0)"
    )

    node1.query("DROP TABLE IF EXISTS test_filter_pushdown_pg_table")
    node1.query(
        f"""
        CREATE TABLE test_filter_pushdown_pg_table (id UInt32, value UInt32)
        ENGINE PostgreSQL('postgres1:5432', 'postgres', 'test_table', 'postgres', '{pg_pass}', 'test_filter_pushdown');
    """
    )

    node1.query("DROP TABLE IF EXISTS test_filter_pushdown_local_table")
    node1.query(
        """
        CREATE TABLE test_filter_pushdown_local_table (id UInt32, value UInt32) ENGINE Memory AS SELECT * FROM test_filter_pushdown_pg_table
    """
    )

    node1.query("DROP TABLE IF EXISTS ch_table")
    node1.query(
        "CREATE TABLE ch_table (id UInt32, pg_id UInt32) ENGINE MergeTree ORDER BY id"
    )
    node1.query("INSERT INTO ch_table VALUES (1, 1), (2, 2), (3, 1), (4, 2), (5, 999)")

    def compare_results(query, **kwargs):
        result1 = node1.query(
            query.format(pg_table="test_filter_pushdown_pg_table", **kwargs)
        )
        result2 = node1.query(
            query.format(pg_table="test_filter_pushdown_local_table", **kwargs)
        )
        assert result1 == result2

    for kind in ["INNER", "LEFT", "RIGHT", "FULL", "ANY LEFT", "SEMI RIGHT"]:
        for value in [0, 10]:
            compare_results(
                "SELECT * FROM ch_table {kind} JOIN {pg_table} as p ON ch_table.pg_id = p.id WHERE value = {value} ORDER BY ALL",
                kind=kind,
                value=value,
            )

            compare_results(
                "SELECT * FROM {pg_table} as p {kind} JOIN ch_table ON ch_table.pg_id = p.id WHERE value = {value} ORDER BY ALL",
                kind=kind,
                value=value,
            )

    cursor.execute("DROP SCHEMA test_filter_pushdown CASCADE")
    node1.query("DROP TABLE test_filter_pushdown_local_table")
    node1.query("DROP TABLE test_filter_pushdown_pg_table")



def test_limit_pushdown(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_limit_pushdown")
    cursor.execute("CREATE TABLE test_limit_pushdown (id integer)")
    cursor.execute(
        "INSERT INTO test_limit_pushdown SELECT i FROM generate_series(1, 100) as t(i)"
    )

    node1.query("DROP TABLE IF EXISTS pg_limit_pushdown")
    node1.query(
        f"""
        CREATE TABLE pg_limit_pushdown (id UInt32)
        ENGINE PostgreSQL('postgres1:5432', 'postgres', 'test_limit_pushdown', 'postgres', '{pg_pass}');
    """
    )

    def remote_queries():
        """The queries `ReadFromPostgreSQL` has logged for this table, in order."""
        lines = node1.grep_in_log("Query: SELECT.*test_limit_pushdown").splitlines()
        return [line.split("Query: ", 1)[1] for line in lines]

    def run(query, **settings):
        """Return the query result and the queries that were sent to PostgreSQL because of it.

        The number of rows read locally cannot tell whether the `LIMIT` was pushed down: the
        pipeline stops pulling from the source as soon as the local `LIMIT` is satisfied, so a
        query that reads a whole remote table still reports only the rows it consumed. The query
        text that reached PostgreSQL is the only direct evidence.
        """
        before = len(remote_queries())
        result = node1.query(query, settings=settings)
        for _ in range(30):
            after = remote_queries()
            if len(after) > before:
                break
            time.sleep(0.5)
        return result.strip(), after[before:]

    # The LIMIT is sent to PostgreSQL, so only the requested rows are read.
    result, queries = run("SELECT count() FROM (SELECT * FROM pg_limit_pushdown LIMIT 5)")
    assert result == "5"
    assert len(queries) == 1 and queries[0].endswith("LIMIT 5")

    # The OFFSET is applied locally, so the rows it skips have to be read remotely as well.
    result, queries = run(
        "SELECT count() FROM (SELECT * FROM pg_limit_pushdown LIMIT 5 OFFSET 3)"
    )
    assert result == "5"
    assert len(queries) == 1 and queries[0].endswith("LIMIT 8")

    # The setting turned off sends no LIMIT at all.
    result, queries = run(
        "SELECT count() FROM (SELECT * FROM pg_limit_pushdown LIMIT 5)",
        external_storage_push_down_limit=0,
    )
    assert result == "5"
    assert len(queries) == 1 and "LIMIT" not in queries[0]

    # `limit + offset` overflows UInt64, so no limit can be pushed down. The plan-level limit of
    # `ReadFromPostgreSQL` comes from `LimitStep::getLimitForSorting`, which uses 0 as the overflow
    # sentinel; it must not become a remote `LIMIT 0`, which would turn "all rows except the first"
    # into "no rows".
    result, queries = run(
        "SELECT count() FROM (SELECT * FROM pg_limit_pushdown LIMIT 18446744073709551615 OFFSET 1)"
    )
    assert result == "99"
    assert len(queries) == 1 and "LIMIT" not in queries[0]

    # A `LIMIT` above the signed 64-bit range is valid in ClickHouse, while the `LIMIT` of PostgreSQL
    # is a `bigint`. Such a limit cuts off nothing, so it is not sent, instead of failing the query
    # with `bigint out of range`.
    result, queries = run(
        "SELECT count() FROM (SELECT * FROM pg_limit_pushdown LIMIT 9223372036854775808)"
    )
    assert result == "100"
    assert len(queries) == 1 and "LIMIT" not in queries[0]

    # A real `LIMIT 0` returns nothing and never asks PostgreSQL for a single row.
    result, _ = run("SELECT count() FROM (SELECT * FROM pg_limit_pushdown LIMIT 0)")
    assert result == "0"

    # ORDER BY is applied locally, so the remote result must not be truncated.
    result, queries = run(
        "SELECT count() FROM (SELECT * FROM pg_limit_pushdown ORDER BY id DESC LIMIT 5)"
    )
    assert result == "5"
    assert len(queries) == 1 and "LIMIT" not in queries[0]

    # `SHUFFLE` samples from all rows, so its LIMIT must stay local. This table is read in insertion order, so a
    # sample of its first 10 rows would have `max(id) = 10`.
    result, queries = run(
        "SELECT count(), max(id) > 10 FROM (SELECT id FROM pg_limit_pushdown SHUFFLE LIMIT 10)"
    )
    assert result == "10\t1"
    assert len(queries) == 1 and "LIMIT" not in queries[0]

    result, queries = run(
        "SELECT count() FROM (SELECT id FROM pg_limit_pushdown SHUFFLE LIMIT 5 OFFSET 3)"
    )
    assert result == "5"
    assert len(queries) == 1 and "LIMIT" not in queries[0]

    # `arrayJoin` multiplies the rows after they have been read, so the LIMIT must stay local. The
    # same holds when it is hidden inside a SQL UDF that is inlined into the query later.
    node1.query("DROP FUNCTION IF EXISTS pg_limit_pushdown_array_join")
    node1.query("CREATE FUNCTION pg_limit_pushdown_array_join AS x -> arrayJoin(x)")
    result, queries = run(
        "SELECT count() FROM (SELECT pg_limit_pushdown_array_join(if(id <= 3, [], [id])) FROM pg_limit_pushdown LIMIT 3)"
    )
    assert result == "3"
    assert len(queries) == 1 and "LIMIT" not in queries[0]
    node1.query("DROP FUNCTION pg_limit_pushdown_array_join")

    cursor.execute("DROP TABLE test_limit_pushdown")
    node1.query("DROP TABLE pg_limit_pushdown")


def test_fixed_string_type(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_fixed_string")
    cursor.execute(
        "CREATE TABLE test_fixed_string (contact_id numeric NULL, email varchar NULL)"
    )
    cursor.execute("INSERT INTO test_fixed_string values (1, 'abc')")

    node1.query("DROP TABLE IF EXISTS test_fixed_string")
    node1.query(
        f"CREATE TABLE test_fixed_string(contact_id Int64, email Nullable(FixedString(3))) ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_fixed_string', 'postgres', '{pg_pass}')"
    )

    result = node1.query("SELECT * FROM test_fixed_string format TSV")

    assert result.strip() == "1\tabc"

    node1.query("DROP TABLE test_fixed_string")


def test_parameters_validation_for_postgresql_function(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()

    def _create_and_fill_table(table):
        cursor.execute(f"DROP TABLE IF EXISTS {table}")
        cursor.execute(f"CREATE TABLE {table} (a Integer)")
        cursor.execute(f"INSERT INTO {table} SELECT 1")

    # Try to do some SQL injection to remove the original table
    table = "test_parameters_validation_for_postgresql_function_exception"
    _create_and_fill_table(table)
    error = node1.query_and_get_error(
        f"SELECT count() FROM postgresql('postgres1:5432', 'postgres', \"whatever')) TO STDOUT; END; DROP TABLE IF EXISTS {table};--\", 'postgres', '{pg_pass}')"
    )
    assert "PostgreSQL table whatever" in error and "does not exist" in error

    result = node1.query(
        f"SELECT count() FROM postgresql('postgres1:5432', 'postgres', '{table}', 'postgres', '{pg_pass}')"
    )
    assert int(result) == 1
    cursor.execute(f"DROP TABLE {table}")

    # Check that we can actually work with table names containing single quote
    table = "test_parameters_validation_for_postgresql_function_success"
    _create_and_fill_table(f'"{table}\'"')
    result = node1.query(
        f"SELECT count() FROM postgresql('postgres1:5432', 'postgres', '{table}''', 'postgres', '{pg_pass}')"
    )
    assert int(result) == 1
    cursor.execute(f'DROP TABLE "{table}\'"')


def test_postgresql_identifier_quoting(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()

    # A PostgreSQL quoted identifier escapes '"' by doubling it and gives '\' no special meaning.
    # Emitting an embedded '"' as '\"' instead ends the identifier at that quote, and the read path
    # sends its query as COPY (<query>) TO STDOUT over the simple-query protocol, where every
    # ';'-separated statement runs. Both relations below are legal PostgreSQL names.
    cursor.execute('DROP TABLE IF EXISTS "ddq_bs\\"')
    cursor.execute('CREATE TABLE "ddq_bs\\" (c integer)')
    cursor.execute('INSERT INTO "ddq_bs\\" VALUES (1)')
    cursor.execute('DROP TABLE IF EXISTS "ddq_q""x"')
    cursor.execute('CREATE TABLE "ddq_q""x" ("c""o" integer)')
    cursor.execute('INSERT INTO "ddq_q""x" VALUES (7)')

    # Most arms below pass an explicit structure so that one read or insert call site is exercised at
    # a time; one drops it to cover the default entrypoint, where the structure is inferred first.

    # A remote name shaped like a payload must reach PostgreSQL as one identifier, so the statement
    # after it is never executed and the lookup simply fails.
    payload = 'ddq_bs") TO STDOUT; SELECT 1; --'
    node1.query("DROP TABLE IF EXISTS ddq_inject")
    node1.query(
        f"CREATE TABLE ddq_inject (c Int32) ENGINE = PostgreSQL('postgres1:5432', 'postgres', '{payload}', 'postgres', '{pg_pass}')"
    )
    error = node1.query_and_get_error("SELECT * FROM ddq_inject")
    assert "does not exist" in error
    # The whole payload is named as one missing relation, which is what proves it stayed quoted.
    assert payload in error

    # A relation and a column whose names contain '"' are readable.
    node1.query("DROP TABLE IF EXISTS ddq_quote")
    node1.query(
        f"""CREATE TABLE ddq_quote (`c"o` Int32) ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'ddq_q"x', 'postgres', '{pg_pass}')"""
    )
    assert node1.query('SELECT `c"o` FROM ddq_quote').strip() == "7"

    # The same read with no explicit structure, which is how the engine and the table function are
    # normally used: the structure is inferred from PostgreSQL first, then the same query is built.
    assert (
        node1.query(
            f"""SELECT `c"o` FROM postgresql('postgres1:5432', 'postgres', 'ddq_q"x', 'postgres', '{pg_pass}')"""
        ).strip()
        == "7"
    )

    # And so is a relation whose name ends in a backslash: it must be sent as that one byte.
    node1.query("DROP TABLE IF EXISTS ddq_backslash")
    node1.query(
        f"CREATE TABLE ddq_backslash (c Int32) ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'ddq_bs\\\\', 'postgres', '{pg_pass}')"
    )
    assert node1.query("SELECT c FROM ddq_backslash").strip() == "1"

    # A query-backed source is re-serialized from the user's AST and then wrapped in a projection of
    # the required columns, so the dialect has to reach both of those identifier positions as well.
    node1.query("DROP TABLE IF EXISTS ddq_subquery")
    node1.query(
        f"""CREATE TABLE ddq_subquery (`c"o` Int32) ENGINE = PostgreSQL('postgres1:5432', 'postgres', (SELECT `c"o` FROM `ddq_q"x`), 'postgres', '{pg_pass}')"""
    )
    assert node1.query('SELECT `c"o` FROM ddq_subquery').strip() == "7"

    # A non-empty ON CONFLICT switches the sink to a prepared INSERT whose text ClickHouse builds
    # itself, so the destination and the column list need the dialect too. Kept last: it adds a row.
    node1.query("DROP TABLE IF EXISTS ddq_conflict")
    node1.query(
        f"""CREATE TABLE ddq_conflict (`c"o` Int32) ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'ddq_q"x', 'postgres', '{pg_pass}', '', 'ON CONFLICT DO NOTHING')"""
    )
    node1.query("INSERT INTO ddq_conflict VALUES (11)")
    assert node1.query('SELECT `c"o` FROM ddq_conflict ORDER BY `c"o`').strip() == "7\n11"

    node1.query("DROP TABLE ddq_inject")
    node1.query("DROP TABLE ddq_quote")
    node1.query("DROP TABLE ddq_backslash")
    node1.query("DROP TABLE ddq_subquery")
    node1.query("DROP TABLE ddq_conflict")
    cursor.execute('DROP TABLE "ddq_bs\\"')
    cursor.execute('DROP TABLE "ddq_q""x"')


def test_postgres_datetime(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_datetime")
    cursor.execute("CREATE TABLE test_datetime AS (SELECT '2025-01-02 03:04:05.678900'::timestamptz AS ts, '2025-01-02'::date as d)")

    node1.query("DROP TABLE IF EXISTS test_datetime")
    node1.query(
        f"CREATE TABLE test_datetime (ts DateTime64(6, 'UTC'), d Date) ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_datetime', 'postgres', '{pg_pass}')"
    )

    result = node1.query("SELECT ts FROM test_datetime WHERE ts > '2025-01-01'::DateTime")
    assert result == "2025-01-02 03:04:05.678900\n"

    result = node1.query("SELECT ts FROM test_datetime WHERE ts > '2025-01-01'::DateTime64")
    assert result == "2025-01-02 03:04:05.678900\n"

    result = node1.query("SELECT ts FROM test_datetime WHERE ts > '2025-01-01'::Nullable(DateTime)")
    assert result == "2025-01-02 03:04:05.678900\n"

    result = node1.query("SELECT ts FROM test_datetime WHERE ts > '2025-01-01'::Nullable(DateTime64)")
    assert result == "2025-01-02 03:04:05.678900\n"


def test_postgres_reading_clone(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_clone")
    cursor.execute("CREATE TABLE test_clone AS (SELECT number FROM generate_series(0, 99) AS number)")

    node1.query("DROP TABLE IF EXISTS test_clone")
    node1.query(
        f"CREATE TABLE test_clone ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_clone', 'postgres', '{pg_pass}')"
    )

    result = node1.query(
        "SELECT count() FROM (SELECT (SELECT tx.number) = 1 as x FROM test_clone AS tx) WHERE x SETTINGS correlated_subqueries_substitute_equivalent_expressions = 0"
    )
    assert result.strip() == "1"


def test_postgres_insert_boolean_array(started_cluster):
    """Test for https://github.com/ClickHouse/ClickHouse/issues/72754
    Inserting into PostgreSQL BOOLEAN[] was causing a logical error due to
    incorrect column type creation for Bool arrays.
    """
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_bool_array")
    cursor.execute("CREATE TABLE test_bool_array (id INTEGER, flags BOOLEAN[])")

    table_func = f"postgresql('{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres', 'test_bool_array', 'postgres', '{pg_pass}')"

    # Insert boolean arrays using ClickHouse Bool type
    node1.query(
        f"INSERT INTO TABLE FUNCTION {table_func} VALUES (1, [true, false, true])"
    )
    node1.query(
        f"INSERT INTO TABLE FUNCTION {table_func} SELECT 2, [false, false]"
    )
    node1.query(
        f"INSERT INTO TABLE FUNCTION {table_func} SELECT 3, []"
    )

    # Verify data was inserted correctly
    cursor.execute("SELECT id, flags FROM test_bool_array ORDER BY id")
    result = cursor.fetchall()
    assert result[0] == (1, [True, False, True])
    assert result[1] == (2, [False, False])
    assert result[2] == (3, [])

    # Verify we can read the data back through ClickHouse
    result = node1.query(f"SELECT * FROM {table_func} ORDER BY id")
    expected = "1\t[1,0,1]\n2\t[0,0]\n3\t[]\n"
    assert result == expected

    cursor.execute("DROP TABLE test_bool_array")


def test_postgres_read_boolean_array(started_cluster):
    """Test for https://github.com/ClickHouse/ClickHouse/issues/62544
    Reading a PostgreSQL BOOLEAN[] column through the `PostgreSQL` engine used to
    fail with `pqxx::conversion_error: Could not convert string to t: 't'` because
    the array parser did not understand PostgreSQL's 't'/'f' boolean text format.
    The rows below are inserted directly in PostgreSQL (as in the issue), so the
    values arrive over the wire exactly as '{t,t,t,f,f,f,t,t}'.
    """
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_bool_read")
    cursor.execute(
        "CREATE TABLE test_bool_read (id integer, b boolean, booleans boolean[])"
    )
    cursor.execute(
        "INSERT INTO test_bool_read VALUES "
        "(1, 't', '{t,t,t,f,f,f,t,t}'), "
        "(2, 'f', '{f,f}'), "
        "(3, NULL, '{t,NULL,f}'), "
        "(4, 't', NULL)"
    )

    table_func = f"postgresql('{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres', 'test_bool_read', 'postgres', '{pg_pass}')"

    # Reading through a `PostgreSQL` engine table with an explicit Array(Bool)
    # schema (the exact form from the issue).
    node1.query(
        f"""CREATE TABLE test.test_bool_read (id Int32, b Bool, booleans Array(Bool))
            ENGINE = PostgreSQL('{started_cluster.postgres_ip}:{started_cluster.postgres_port}', 'postgres', 'test_bool_read', 'postgres', '{pg_pass}')"""
    )
    result = node1.query("SELECT * FROM test.test_bool_read ORDER BY id")
    expected = (
        "1\ttrue\t[true,true,true,false,false,false,true,true]\n"
        "2\tfalse\t[false,false]\n"
        "3\tfalse\t[true,false,false]\n"
        "4\ttrue\t[]\n"
    )
    assert result == expected

    # Reading through the table function with automatic schema inference maps the
    # boolean array to Array(Nullable(UInt8)) and keeps NULL array elements.
    result = node1.query(f"SELECT * FROM {table_func} ORDER BY id")
    expected = (
        "1\t1\t[1,1,1,0,0,0,1,1]\n"
        "2\t0\t[0,0]\n"
        "3\t\\N\t[1,NULL,0]\n"
        "4\t1\t[]\n"
    )
    assert result == expected

    cursor.execute("DROP TABLE test_bool_read")


def test_postgres_date32(started_cluster):
    """Test that PostgreSQL DATE values outside the Date (UInt16) range are correctly read.

    This is a regression test for https://github.com/ClickHouse/ClickHouse/issues/73084
    PostgreSQL DATE type supports a much wider range than ClickHouse Date (1970-2149).
    Large dates like '2276-11-21' must be read correctly using Date32.
    """
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_date32")
    cursor.execute("CREATE TABLE test_date32 (d DATE)")

    # Insert dates that would overflow with the old Date (UInt16) type
    # Date range is ~1970-2149, these dates are beyond that
    cursor.execute(
        "INSERT INTO test_date32 VALUES ('2276-11-21'), ('2269-07-01'), ('2200-01-01'), ('1950-06-15')"
    )

    # Read dates back using the postgresql table function
    result = node1.query(
        f"SELECT d FROM postgresql('postgres1:5432', 'postgres', 'test_date32', 'postgres', '{pg_pass}') ORDER BY d"
    )
    expected = "1950-06-15\n2200-01-01\n2269-07-01\n2276-11-21\n"
    assert result == expected, f"Expected:\n{expected}\nGot:\n{result}"

    # Also verify the column type is Date32
    result = node1.query(
        f"DESCRIBE TABLE postgresql('postgres1:5432', 'postgres', 'test_date32', 'postgres', '{pg_pass}')"
    )
    assert "Date32" in result, f"Expected Date32 type, got: {result}"

    cursor.execute("DROP TABLE test_date32")


def test_postgres_timestamp_with_precision(started_cluster):
    """Test that a PostgreSQL `timestamp(p)` keeps its precision and its full range when read.

    `timestamp` is a native PostgreSQL type whose range is far wider than that of the 32-bit
    ClickHouse `DateTime`, so an explicit precision must map to `DateTime64(p)` for every `p`,
    including `timestamp(0)`. Mapping `timestamp(0)` to `DateTime` would clamp values before 1970 to
    the epoch and truncate values after 2106.
    """
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_timestamp_precision")
    cursor.execute(
        "CREATE TABLE test_timestamp_precision (id integer, t0 timestamp(0), t3 timestamp(3), t timestamp)"
    )
    # '1900-01-01' is before the epoch and '2200-01-01' is beyond the 32-bit `DateTime` range: both are
    # ordinary `timestamp` values that must survive the round trip.
    cursor.execute(
        "INSERT INTO test_timestamp_precision VALUES "
        "(1, '1900-01-01 00:00:00', '1900-01-01 00:00:00.125', '1900-01-01 00:00:00.123456'), "
        "(2, '2200-01-01 00:00:00', '2200-01-01 00:00:00.125', '2200-01-01 00:00:00.123456')"
    )
    started_cluster.postgres_conn.commit()

    table = f"postgresql('postgres1:5432', 'postgres', 'test_timestamp_precision', 'postgres', '{pg_pass}')"

    # A bare `timestamp` keeps the historical microsecond mapping.
    assert node1.query(
        f"SELECT toTypeName(t0), toTypeName(t3), toTypeName(t) FROM {table} LIMIT 1"
    ) == "Nullable(DateTime64(0))\tNullable(DateTime64(3))\tNullable(DateTime64(6))\n"

    assert node1.query(f"SELECT id, t0, t3, t FROM {table} ORDER BY id") == (
        "1\t1900-01-01 00:00:00\t1900-01-01 00:00:00.125\t1900-01-01 00:00:00.123456\n"
        "2\t2200-01-01 00:00:00\t2200-01-01 00:00:00.125\t2200-01-01 00:00:00.123456\n"
    )

    cursor.execute("DROP TABLE test_timestamp_precision")


def test_postgres_empty_multidimensional_array(started_cluster):
    """An empty PostgreSQL array is printed as `{}` whatever its dimensionality.

    Such a value carries no nesting to count, so it must be read as an empty array instead of being
    rejected for having fewer dimensions than the column declares.
    """
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_empty_nested_array")
    cursor.execute("CREATE TABLE test_empty_nested_array (id integer, a integer[][])")
    cursor.execute(
        "INSERT INTO test_empty_nested_array VALUES (1, '{}'), (2, '{{1,2},{3,4}}')"
    )
    started_cluster.postgres_conn.commit()

    table = f"postgresql('postgres1:5432', 'postgres', 'test_empty_nested_array', 'postgres', '{pg_pass}')"
    assert (
        node1.query(f"SELECT id, a FROM {table} ORDER BY id")
        == "1\t[]\n2\t[[1,2],[3,4]]\n"
    )

    cursor.execute("DROP TABLE test_empty_nested_array")


def test_postgres_unqualified_name_follows_search_path(started_cluster):
    """An unqualified table name resolves through the whole `search_path`, like PostgreSQL itself.

    Schema discovery must find the table in the same relation the `COPY` statements of the read and
    write paths will use: the first schema of the `search_path` that contains it. Pinning the lookup
    to `current_schema()` (the first *existing* schema of the path) would miss a table that lives in
    a later schema of the path, and pinning it to `public` would resolve a shadowed name in the wrong
    schema. The dedicated role carries the non-trivial `search_path`, so the connections ClickHouse
    opens for it pick the path up regardless of any pooling.
    """
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP SCHEMA IF EXISTS tenant CASCADE")
    cursor.execute("DROP TABLE IF EXISTS public.search_path_late")
    cursor.execute("DROP TABLE IF EXISTS public.search_path_shadow")
    # `DROP ROLE` refuses while the role still holds privileges, so revoke them all first.
    cursor.execute(
        "DO $$ BEGIN IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'search_path_user') "
        "THEN EXECUTE 'DROP OWNED BY search_path_user'; END IF; END $$"
    )
    cursor.execute("DROP ROLE IF EXISTS search_path_user")
    cursor.execute("CREATE SCHEMA tenant")
    # A table only in `public`, the *second* schema of the path: still found.
    cursor.execute("CREATE TABLE public.search_path_late (id integer)")
    cursor.execute("INSERT INTO public.search_path_late VALUES (1), (2)")
    # A name present in both schemas: the earlier schema of the path wins.
    cursor.execute("CREATE TABLE tenant.search_path_shadow (id integer)")
    cursor.execute("INSERT INTO tenant.search_path_shadow VALUES (10)")
    cursor.execute("CREATE TABLE public.search_path_shadow (id integer)")
    cursor.execute("INSERT INTO public.search_path_shadow VALUES (20)")
    cursor.execute(f"CREATE ROLE search_path_user LOGIN PASSWORD '{pg_pass}'")
    cursor.execute("GRANT USAGE ON SCHEMA tenant, public TO search_path_user")
    cursor.execute(
        "GRANT SELECT ON public.search_path_late, public.search_path_shadow TO search_path_user"
    )
    # The write-path check below inserts through the same unqualified name.
    cursor.execute("GRANT SELECT, INSERT ON tenant.search_path_shadow TO search_path_user")
    cursor.execute("ALTER ROLE search_path_user SET search_path = tenant, public")
    started_cluster.postgres_conn.commit()

    try:
        late = f"postgresql('postgres1:5432', 'postgres', 'search_path_late', 'search_path_user', '{pg_pass}')"
        assert node1.query(f"SELECT id FROM {late} ORDER BY id") == "1\n2\n"

        shadow = f"postgresql('postgres1:5432', 'postgres', 'search_path_shadow', 'search_path_user', '{pg_pass}')"
        assert node1.query(f"SELECT id FROM {shadow}") == "10\n"

        # The write path resolves the same relation: an unqualified INSERT lands in `tenant`, not `public`.
        node1.query(f"INSERT INTO TABLE FUNCTION {shadow} VALUES (11)")
        assert node1.query(f"SELECT id FROM {shadow} ORDER BY id") == "10\n11\n"
        cursor.execute("SELECT id FROM public.search_path_shadow")
        assert cursor.fetchall() == [(20,)]
    finally:
        cursor.execute("DROP OWNED BY search_path_user")
        cursor.execute("DROP TABLE public.search_path_late")
        cursor.execute("DROP TABLE public.search_path_shadow")
        cursor.execute("DROP SCHEMA tenant CASCADE")
        cursor.execute("DROP ROLE search_path_user")
        started_cluster.postgres_conn.commit()


def test_postgres_unqualified_pg_catalog_relation(started_cluster):
    """An unqualified system catalog name resolves through PostgreSQL's implicit `pg_catalog`.

    PostgreSQL searches `pg_catalog` ahead of the explicit `search_path` (unless the path lists it
    explicitly), so an unqualified `pg_type` denotes the system catalog even when a `public` table of
    the same name exists. Schema discovery must follow that rule: pinning the lookup to the explicit
    path alone would report `UNKNOWN_TABLE` for a name the server itself resolves.
    """
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS public.pg_type")
    started_cluster.postgres_conn.commit()

    table_function = (
        f"postgresql('postgres1:5432', 'postgres', 'pg_type', 'postgres', '{pg_pass}')"
    )
    assert (
        node1.query(f"SELECT count() FROM {table_function} WHERE typname = 'bool'")
        == "1\n"
    )

    # A `public` table of the same name does not shadow the catalog: `pg_catalog` is searched first.
    cursor.execute("CREATE TABLE public.pg_type (typname text)")
    cursor.execute("INSERT INTO public.pg_type VALUES ('decoy')")
    started_cluster.postgres_conn.commit()
    try:
        assert (
            node1.query(f"SELECT count() FROM {table_function} WHERE typname = 'bool'")
            == "1\n"
        )
        assert (
            node1.query(f"SELECT count() FROM {table_function} WHERE typname = 'decoy'")
            == "0\n"
        )
    finally:
        cursor.execute("DROP TABLE public.pg_type")
        started_cluster.postgres_conn.commit()


def test_postgres13_schema_inference(started_cluster, postgres13):
    """Structure discovery without a schema works against PostgreSQL 13, whose `array_position` is (anyarray, anyelement)."""
    cursor = postgres13.cursor()
    cursor.execute("SHOW server_version_num")
    assert cursor.fetchone()[0].startswith("13")
    cursor.execute("DROP TABLE IF EXISTS pg13_items")
    cursor.execute(
        "CREATE TABLE pg13_items (id integer, value text, doubled integer GENERATED ALWAYS AS (id * 2) STORED)"
    )
    cursor.execute("INSERT INTO pg13_items (id, value) VALUES (1, 'a'), (2, 'b')")

    args = f"'postgres13:5432', 'postgres', 'pg13_items', 'postgres', '{pg_pass}'"
    expected = "1\ta\t2\n2\tb\t4\n"
    assert node1.query(f"SELECT id, value, doubled FROM postgresql({args}) ORDER BY id") == expected

    node1.query(f"CREATE TABLE test.pg13_items ENGINE = PostgreSQL({args})")
    assert node1.query("SELECT id, value, doubled FROM test.pg13_items ORDER BY id") == expected

    node1.query("DROP DATABASE IF EXISTS pg13")
    node1.query(
        f"CREATE DATABASE pg13 ENGINE = PostgreSQL('postgres13:5432', 'postgres', 'postgres', '{pg_pass}')"
    )
    try:
        assert node1.query("SELECT id, value, doubled FROM pg13.pg13_items ORDER BY id") == expected
    finally:
        node1.query("DROP DATABASE pg13")


def test_postgres_cancel_propagates_mid_stream(started_cluster):
    """Cancelling a query over `postgresql(...)` must interrupt the server-side `COPY` mid-stream.

    Once streaming has started, the execution thread blocks inside `read_row` waiting for the next
    row; the cancel must still send a cancel request to the upstream server (an earlier version only
    did so while startup was unfinished), otherwise the upstream `COPY` keeps running until it
    produces the next row or finishes. The view's leading rows are wide enough in total to overflow
    the server's 8192-byte output buffer several times (the buffer is flushed only when it fills, so
    a lone wide row could stay partially buffered), guaranteeing complete rows reach ClickHouse and
    the source demonstrably starts streaming; the last row takes 600 seconds - only a propagated
    cancel makes the `COPY` disappear from `pg_stat_activity` promptly.
    """
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP VIEW IF EXISTS cancel_slow_rows")
    # `CASE` evaluates only the taken branch and `pg_sleep` is volatile, so the sleep runs when the
    # last row is produced, not up front (`pg_sleep` returns `void`, whose cast to `text` is '').
    cursor.execute(
        "CREATE VIEW cancel_slow_rows AS "
        "SELECT i, CASE WHEN i < 10 THEN repeat('x', 3000) ELSE pg_sleep(600)::text END AS s "
        "FROM generate_series(0, 10) AS i"
    )
    started_cluster.postgres_conn.commit()

    query_id = "test_postgres_cancel_propagates_mid_stream"
    table_function = (
        f"postgresql('postgres1:5432', 'postgres', 'cancel_slow_rows', 'postgres', '{pg_pass}')"
    )

    def run_query():
        try:
            # `max_block_size = 1` makes the source emit a chunk after the first row instead of
            # waiting to fill a block, so progress (`read_rows`) becomes observable mid-stream.
            node1.query(
                f"SELECT * FROM {table_function} FORMAT Null",
                query_id=query_id,
                settings={"max_block_size": 1},
            )
        except Exception:
            pass  # The query is killed; both a cancel error and a stream error are fine.

    def upstream_copy_count():
        cursor.execute(
            "SELECT count(*) FROM pg_stat_activity "
            "WHERE state = 'active' AND query LIKE '%cancel_slow_rows%' "
            "AND query NOT LIKE '%pg_stat_activity%'"
        )
        return cursor.fetchone()[0]

    busy_pool = Pool(1)
    job = busy_pool.apply_async(run_query)
    try:
        # Wait until streaming has demonstrably started: the first row reached ClickHouse.
        deadline = time.time() + 60
        while time.time() < deadline:
            if (
                node1.query(
                    f"SELECT sum(read_rows) FROM system.processes WHERE query_id = '{query_id}'"
                ).strip()
                not in ("", "0")
            ):
                break
            time.sleep(0.2)
        else:
            raise AssertionError("the query never started streaming rows")
        assert upstream_copy_count() > 0

        node1.query(f"KILL QUERY WHERE query_id = '{query_id}' ASYNC")

        # The upstream `COPY` must go away long before its 600-second sleep finishes.
        deadline = time.time() + 60
        while time.time() < deadline:
            if upstream_copy_count() == 0:
                break
            time.sleep(0.5)
        else:
            raise AssertionError("the cancel did not reach the upstream PostgreSQL COPY")
    finally:
        # Do not leave a 600-second backend behind on failure.
        cursor.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE query LIKE '%cancel_slow_rows%' AND query NOT LIKE '%pg_stat_activity%' AND pid <> pg_backend_pid()"
        )
        job.wait(timeout=60)
        busy_pool.close()
        cursor.execute("DROP VIEW cancel_slow_rows")
        started_cluster.postgres_conn.commit()


def test_postgres_date32_array(started_cluster):
    """Test that PostgreSQL DATE[] arrays with large dates are correctly read as Array(Date32)."""
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_date32_array")
    cursor.execute("CREATE TABLE test_date32_array (dates DATE[] NOT NULL)")

    # Insert array with dates that would overflow with Date (UInt16)
    cursor.execute(
        "INSERT INTO test_date32_array VALUES (ARRAY['2276-11-21'::date, '2269-07-01'::date, '1950-06-15'::date])"
    )

    # Read dates back (array elements are in insertion order)
    result = node1.query(
        f"SELECT dates FROM postgresql('postgres1:5432', 'postgres', 'test_date32_array', 'postgres', '{pg_pass}')"
    )
    expected = "['2276-11-21','2269-07-01','1950-06-15']\n"
    assert result == expected, f"Expected:\n{expected}\nGot:\n{result}"

    # Verify the column type is Array(Date32)
    result = node1.query(
        f"DESCRIBE TABLE postgresql('postgres1:5432', 'postgres', 'test_date32_array', 'postgres', '{pg_pass}')"
    )
    assert "Array(Date32)" in result, f"Expected Array(Date32) type, got: {result}"

    cursor.execute("DROP TABLE test_date32_array")


def test_postgres_array_parser_dimension_underflow(started_cluster):
    """Regression test for `size_t` underflow in the PostgreSQL array parser.

    When `pqxx::array_parser` emits `row_end` while the parser's `dimension`
    counter is 0 (for example, an array text starting with `}`), the previous
    code decremented `dimension` past 0 — a `size_t` underflow to `SIZE_MAX` —
    and then indexed `dimensions[SIZE_MAX]`, which is out-of-bounds. The fix
    throws a `BAD_ARGUMENTS` exception in this case instead.

    PostgreSQL itself validates array literals at INSERT time, so the bug is
    unreachable via a column declared as `boolean[]`/`integer[]` on the
    PostgreSQL side. The reproducer below stores the malformed payload in a
    PostgreSQL `text` column and declares the same column as `Array(Int32)` on
    the ClickHouse side via the `PostgreSQL` table engine. ClickHouse then
    dispatches the raw `'}'` value through the `vtArray` branch of
    `insertPostgreSQLValue`, which calls `pqxx::array_parser` on it and
    reproduces the bug.
    """
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_array_underflow")
    cursor.execute(
        "CREATE TABLE test_array_underflow (id integer, payload text)"
    )
    cursor.execute("INSERT INTO test_array_underflow VALUES (1, '}')")
    started_cluster.postgres_conn.commit()

    node1.query("DROP TABLE IF EXISTS pg_array_underflow")
    node1.query(
        f"CREATE TABLE pg_array_underflow (id Int32, payload Array(Int32)) "
        f"ENGINE = PostgreSQL("
        f"'{started_cluster.postgres_ip}:{started_cluster.postgres_port}', "
        f"'postgres', 'test_array_underflow', 'postgres', '{pg_pass}')"
    )

    error = node1.query_and_get_error("SELECT id, payload FROM pg_array_underflow")
    assert "Unexpected array closing bracket" in error, (
        f"Expected BAD_ARGUMENTS('Unexpected array closing bracket'), got: {error}"
    )

    node1.query("DROP TABLE pg_array_underflow")
    cursor.execute("DROP TABLE test_array_underflow")


def test_postgres_query_passing(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    host = f"{started_cluster.postgres_ip}:{started_cluster.postgres_port}"
    table_name = "test_query_passing"
    dim_name = "test_query_passing_dim"
    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
    cursor.execute(f"DROP TABLE IF EXISTS {dim_name}")
    cursor.execute(f"CREATE TABLE {table_name} (a integer, b text, c integer)")
    cursor.execute(f"CREATE TABLE {dim_name} (a integer, factor integer)")

    # Populate via the plain (table-name) form of the table function.
    node1.query(
        f"INSERT INTO TABLE FUNCTION postgresql('{host}', 'postgres', '{table_name}', 'postgres', '{pg_pass}') "
        "SELECT number, concat('name_', toString(number)), 3 FROM numbers(100)"
    )
    cursor.execute(f"INSERT INTO {dim_name} VALUES (1, 10), (2, 100)")

    # query('...') form: the WHERE is executed on the PostgreSQL side.
    q_func = f"postgresql('{host}', 'postgres', query('SELECT * FROM {table_name} WHERE a % 2 = 0'), 'postgres', '{pg_pass}')"
    assert node1.query(f"SELECT count() FROM {q_func}").rstrip() == "50"
    assert node1.query(f"SELECT sum(c) FROM {q_func}").rstrip() == "150"

    # subquery form.
    q_subq = f"postgresql('{host}', 'postgres', (SELECT a, b FROM {table_name} WHERE a < 10), 'postgres', '{pg_pass}')"
    assert node1.query(f"SELECT count() FROM {q_subq}").rstrip() == "10"
    assert node1.query(f"SELECT b FROM {q_subq} ORDER BY a LIMIT 1").rstrip() == "name_0"

    # A JOIN passed to PostgreSQL as is.
    q_join = (
        f"postgresql('{host}', 'postgres', "
        f"query('SELECT t.a AS a, t.c * d.factor AS calculated FROM {table_name} AS t JOIN {dim_name} AS d ON t.a = d.a'), "
        f"'postgres', '{pg_pass}')"
    )
    assert node1.query(f"SELECT sum(calculated) FROM {q_join}").rstrip() == str(3 * 10 + 3 * 100)

    # Engine with a query: reading works, writing is rejected.
    node1.query("DROP TABLE IF EXISTS pg_engine_query")
    node1.query(
        f"CREATE TABLE pg_engine_query "
        f"ENGINE = PostgreSQL('{host}', 'postgres', query('SELECT a, b FROM {table_name} WHERE a < 5'), 'postgres', '{pg_pass}')"
    )
    assert node1.query("SELECT count() FROM pg_engine_query").rstrip() == "5"
    assert "INCORRECT_QUERY" in node1.query_and_get_error(
        "INSERT INTO pg_engine_query VALUES (1, 'x')"
    )
    node1.query("DROP TABLE pg_engine_query")

    # The subquery form is re-serialized in the PostgreSQL dialect, so an identifier that needs quoting
    # (here, one containing a space) is emitted with PostgreSQL double quotes and accepted by PostgreSQL.
    # With ClickHouse-style backtick quoting (the previous behaviour) PostgreSQL would reject the query.
    quoted_name = "test_query_passing_quoted"
    cursor.execute(f'DROP TABLE IF EXISTS {quoted_name}')
    cursor.execute(
        fr'CREATE TABLE {quoted_name} (id integer, "weird name" text, "a\b" text, "a""b" text)'
    )
    cursor.execute(
        f"INSERT INTO {quoted_name} VALUES (1, 'quoted_value', 'backslash_value', 'quote_value')"
    )
    started_cluster.postgres_conn.commit()
    q_quoted = (
        f'postgresql(\'{host}\', \'postgres\', '
        f'(SELECT id, "weird name", `a\\\\b`, `a"b` FROM {quoted_name}), \'postgres\', \'{pg_pass}\')'
    )
    assert node1.query(f"SELECT * FROM {q_quoted} ORDER BY id").rstrip() == (
        "1\tquoted_value\tbackslash_value\tquote_value"
    )

    # Table-backed projection and predicate pushdown use the same standard PostgreSQL quoting rules.
    q_quoted_table = f"postgresql('{host}', 'postgres', '{quoted_name}', 'postgres', '{pg_pass}')"
    assert node1.query(
        f"SELECT `a\\\\b`, `a\"b` FROM {q_quoted_table} WHERE `a\\\\b` = 'backslash_value'"
    ).rstrip() == "backslash_value\tquote_value"

    # `ON CONFLICT` selects the prepared-insert path, whose generated column list must use the same escaping.
    node1.query("DROP TABLE IF EXISTS pg_quoted_identifiers")
    node1.query(
        f"CREATE TABLE pg_quoted_identifiers ENGINE = PostgreSQL("
        f"'{host}', 'postgres', '{quoted_name}', 'postgres', '{pg_pass}', '', 'ON CONFLICT DO NOTHING')"
    )
    node1.query(
        "INSERT INTO pg_quoted_identifiers VALUES (2, 'quoted_value_2', 'backslash_value_2', 'quote_value_2')"
    )
    assert node1.query("SELECT * FROM pg_quoted_identifiers WHERE id = 2").rstrip() == (
        "2\tquoted_value_2\tbackslash_value_2\tquote_value_2"
    )
    node1.query("DROP TABLE pg_quoted_identifiers")
    cursor.execute(f"DROP TABLE {quoted_name}")

    # An identifier that does not need quoting is emitted unquoted, so PostgreSQL keeps applying its
    # ordinary lower-case folding and `Foo` resolves to the column `foo`. Force-quoting every identifier
    # would make PostgreSQL look for a case-sensitive `Foo` and fail with `column "Foo" does not exist`.
    folded_name = "test_query_passing_folded"
    cursor.execute(f"DROP TABLE IF EXISTS {folded_name}")
    cursor.execute(f"CREATE TABLE {folded_name} (id integer, foo text)")
    cursor.execute(f"INSERT INTO {folded_name} VALUES (1, 'folded_value')")
    started_cluster.postgres_conn.commit()
    q_folded = (
        f"postgresql('{host}', 'postgres', "
        f"(SELECT Id, Foo FROM {folded_name}), 'postgres', '{pg_pass}')"
    )
    assert node1.query(f"SELECT foo FROM {q_folded} ORDER BY id").rstrip() == "folded_value"
    cursor.execute(f"DROP TABLE {folded_name}")

    # A name that PostgreSQL reserves (`where`, `group`, ...) must keep its quotes in the re-serialized
    # query: PostgreSQL resolves the quoted lower-case name to exactly the same column as the unquoted
    # one, but rejects the unquoted reserved word with a syntax error.
    keyword_name = "test_query_passing_keyword"
    cursor.execute(f'DROP TABLE IF EXISTS "{keyword_name}"')
    cursor.execute(f'CREATE TABLE "{keyword_name}" (id integer, "where" text, "group" text)')
    cursor.execute(f'INSERT INTO "{keyword_name}" VALUES (1, \'where_value\', \'group_value\')')
    started_cluster.postgres_conn.commit()
    q_keyword = (
        f"postgresql('{host}', 'postgres', "
        f'(SELECT id, "where", "group" FROM "{keyword_name}"), \'postgres\', \'{pg_pass}\')'
    )
    assert node1.query(f'SELECT "where", "group" FROM {q_keyword} ORDER BY id').rstrip() == (
        "where_value\tgroup_value"
    )
    cursor.execute(f'DROP TABLE "{keyword_name}"')

    # external_table_strict_query: an outer filter that cannot be pushed down into the passed query is
    # applied locally by default, but rejected with INCORRECT_QUERY under external_table_strict_query = 1.
    q_strict = f"postgresql('{host}', 'postgres', query('SELECT a, b FROM {table_name}'), 'postgres', '{pg_pass}')"
    assert node1.query(f"SELECT count() FROM {q_strict} WHERE a = 1").rstrip() == "1"
    assert "INCORRECT_QUERY" in node1.query_and_get_error(
        f"SELECT count() FROM {q_strict} WHERE a = 1 SETTINGS external_table_strict_query = 1"
    )

    # INSERT into a query-backed table function is rejected with INCORRECT_QUERY before the storage is
    # constructed, so the remote schema-inference query is never run against PostgreSQL.
    assert "INCORRECT_QUERY" in node1.query_and_get_error(
        f"INSERT INTO TABLE FUNCTION {q_strict} VALUES (1, 'x')"
    )

    # Schema inference must preserve PostgreSQL type modifiers and array dimensions of the query result,
    # exactly as the plain table-name path does. In particular a wide numeric(78, 0) must be inferred as
    # Int256 (the typmod must be carried into format_type), and a multidimensional array must keep its
    # dimensions instead of being treated as one-dimensional.
    wide_name = "test_query_passing_wide"
    cursor.execute(f"DROP TABLE IF EXISTS {wide_name}")
    cursor.execute(
        f"CREATE TABLE {wide_name} (id integer, big numeric(78, 0), arr1 integer[], arr2 integer[][])"
    )
    big_value = "123456789012345678901234567890123456789012345678901234567890"
    cursor.execute(
        f"INSERT INTO {wide_name} VALUES (1, {big_value}, '{{1,2,3}}', '{{{{1,2}},{{3,4}}}}')"
    )
    started_cluster.postgres_conn.commit()

    # Pin external_table_functions_use_nulls = 0 so the inferred types are not wrapped into Nullable,
    # which keeps the type-name assertions focused on the typmod and dimension inference.
    q_wide = (
        f"postgresql('{host}', 'postgres', query('SELECT id, big, arr1, arr2 FROM {wide_name}'), "
        f"'postgres', '{pg_pass}') SETTINGS external_table_functions_use_nulls = 0"
    )
    assert (
        node1.query(
            f"SELECT toTypeName(big), toTypeName(arr1), toTypeName(arr2) FROM {q_wide}"
        ).rstrip()
        == "Int256\tArray(Int32)\tArray(Array(Int32))"
    )
    assert node1.query(f"SELECT big FROM {q_wide}").rstrip() == big_value
    assert node1.query(f"SELECT arr2 FROM {q_wide}").rstrip() == "[[1,2],[3,4]]"

    # A query that ends with a comment: the structure, the array dimensions and the data are all read through it.
    q_comment = (
        f"postgresql('{host}', 'postgres', query('SELECT arr2 FROM {wide_name} -- the arrays'), "
        f"'postgres', '{pg_pass}')"
    )
    assert node1.query(f"SELECT arr2 FROM {q_comment}").rstrip() == "[[1,2],[3,4]]"

    # When the first sampled row of an array column is NULL or an empty array, the number of dimensions
    # cannot be inferred. The query path must fail early during schema inference with a clear error (as the
    # table-name path does in its recheck_array step) instead of silently inferring a one-dimensional array
    # and then failing at read time with the confusing `Got more dimensions than expected`.
    empty_arr_name = "test_query_passing_empty_array"
    cursor.execute(f"DROP TABLE IF EXISTS {empty_arr_name}")
    cursor.execute(f"CREATE TABLE {empty_arr_name} (id integer, arr integer[][])")
    cursor.execute(
        f"INSERT INTO {empty_arr_name} VALUES (1, '{{}}'), (2, '{{{{1,2}},{{3,4}}}}')"
    )
    started_cluster.postgres_conn.commit()

    q_empty = (
        f"postgresql('{host}', 'postgres', "
        f"query('SELECT arr FROM {empty_arr_name} ORDER BY id'), 'postgres', '{pg_pass}')"
    )
    assert "Cannot infer the number of dimensions" in node1.query_and_get_error(
        f"SELECT * FROM {q_empty}"
    )

    cursor.execute(f"DROP TABLE {empty_arr_name}")
    cursor.execute(f"DROP TABLE {wide_name}")
    cursor.execute(f"DROP TABLE {table_name}")
    cursor.execute(f"DROP TABLE {dim_name}")


def test_postgres_query_passing_edge_cases(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    host = f"{started_cluster.postgres_ip}:{started_cluster.postgres_port}"
    table_name = "test_query_passing_edge"
    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
    cursor.execute(f"CREATE TABLE {table_name} (a integer, b text)")
    node1.query(
        f"INSERT INTO TABLE FUNCTION postgresql('{host}', 'postgres', '{table_name}', 'postgres', '{pg_pass}') "
        "SELECT number, concat('name_', toString(number)) FROM numbers(10)"
    )
    started_cluster.postgres_conn.commit()

    # Empty result set: schema inference runs the query with LIMIT 0, so the structure is still resolved
    # even though no rows come back. The types are inferred normally and count() is 0.
    q_empty = f"postgresql('{host}', 'postgres', query('SELECT a, b FROM {table_name} WHERE a > 1000'), 'postgres', '{pg_pass}')"
    described = [
        line.split("\t")[:2]
        for line in node1.query(
            f"DESCRIBE TABLE {q_empty} SETTINGS external_table_functions_use_nulls = 0"
        )
        .rstrip()
        .split("\n")
    ]
    assert described == [["a", "Int32"], ["b", "String"]]
    assert node1.query(f"SELECT count() FROM {q_empty}").rstrip() == "0"

    # Missing permissions: the passed query is executed on the PostgreSQL side under the supplied role, so a
    # role without SELECT on the referenced table fails with PostgreSQL's permission-denied error surfaced by
    # ClickHouse (raised during schema inference, before any rows are read).
    cursor.execute("DROP ROLE IF EXISTS query_passing_norole")
    cursor.execute(
        "CREATE ROLE query_passing_norole WITH LOGIN PASSWORD 'norole_pass'"
    )
    started_cluster.postgres_conn.commit()
    q_noperm = f"postgresql('{host}', 'postgres', query('SELECT a, b FROM {table_name}'), 'query_passing_norole', 'norole_pass')"
    assert "permission denied" in node1.query_and_get_error(
        f"SELECT count() FROM {q_noperm}"
    )
    cursor.execute("DROP ROLE query_passing_norole")
    started_cluster.postgres_conn.commit()

    # Type mismatch on the engine path: the user declares an explicit structure that disagrees with the
    # actual query result types. The declared structure wins for the engine, and reading a text value into
    # the declared Int32 fails with a query error (BAD_ARGUMENTS) instead of aborting the server.
    # The same reader is used for every declared type, so a mismatch against any of them must surface as a
    # query error, never as a foreign exception (pqxx or std::runtime_error from the text parsers) that
    # would abort the server. Column b holds text like 'name_0', so reading it into each declared type below
    # fails to parse.
    for declared in ["Int32", "UUID", "Date", "DateTime", "DateTime64(6)", "Decimal(10, 2)"]:
        node1.query("DROP TABLE IF EXISTS pg_engine_type_mismatch")
        node1.query(
            f"CREATE TABLE pg_engine_type_mismatch (a Int32, b {declared}) "
            f"ENGINE = PostgreSQL('{host}', 'postgres', query('SELECT a, b FROM {table_name}'), 'postgres', '{pg_pass}')"
        )
        assert "Cannot parse PostgreSQL value" in node1.query_and_get_error(
            "SELECT * FROM pg_engine_type_mismatch"
        )
        node1.query("DROP TABLE pg_engine_type_mismatch")

    # Numeric overflow: a PostgreSQL numeric value parses as a number but does not fit the declared
    # ClickHouse Decimal. The Decimal text reader rejects it with a parse error, which the shared value
    # layer normalizes to BAD_ARGUMENTS, so it surfaces as a query error (and reaches the
    # MaterializedPostgreSQL catch) instead of aborting the server.
    # Seed the wide value on the PostgreSQL side so it stays an exact numeric. Inserting the same literal
    # through ClickHouse would type it as Float64 and fail the INSERT with DECIMAL_OVERFLOW before reaching
    # the read path this case is about.
    num_table = "test_query_passing_numeric"
    cursor.execute(f"DROP TABLE IF EXISTS {num_table}")
    cursor.execute(f"CREATE TABLE {num_table} (a integer, v numeric)")
    cursor.execute(
        f"INSERT INTO {num_table} VALUES (1, 99999999999999999999999999999999999999)"
    )
    started_cluster.postgres_conn.commit()
    node1.query("DROP TABLE IF EXISTS pg_engine_decimal_overflow")
    node1.query(
        f"CREATE TABLE pg_engine_decimal_overflow (a Int32, v Decimal(10, 2)) "
        f"ENGINE = PostgreSQL('{host}', 'postgres', query('SELECT a, v FROM {num_table}'), 'postgres', '{pg_pass}')"
    )
    assert "Cannot parse PostgreSQL value" in node1.query_and_get_error(
        "SELECT * FROM pg_engine_decimal_overflow"
    )
    node1.query("DROP TABLE pg_engine_decimal_overflow")
    cursor.execute(f"DROP TABLE {num_table}")

    cursor.execute(f"DROP TABLE {table_name}")


def test_postgres_strict_query_local_only_column(started_cluster):
    # A `MATERIALIZED` column of the table-backed engine is a physical column of the remote table: its
    # value is read from PostgreSQL, and a filter over it is pushed down like one over an ordinary column,
    # so `external_table_strict_query` accepts it. An `ALIAS` column belongs to this source too, but exists
    # only locally: its filter is applied locally and must be rejected under `external_table_strict_query`
    # instead of being silently dropped as if it belonged to another table.
    cursor = started_cluster.postgres_conn.cursor()
    host = f"{started_cluster.postgres_ip}:{started_cluster.postgres_port}"
    table_name = "test_strict_local_only_column"
    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
    cursor.execute(f"CREATE TABLE {table_name} (a integer, m integer)")
    cursor.execute(f"INSERT INTO {table_name} VALUES (1, 2), (2, 3)")
    started_cluster.postgres_conn.commit()

    node1.query("DROP TABLE IF EXISTS pg_strict_local_only")
    node1.query(
        f"CREATE TABLE pg_strict_local_only (a Int32, m Int32 MATERIALIZED a + 1, l Int32 ALIAS a * 10) "
        f"ENGINE = PostgreSQL('{host}', 'postgres', '{table_name}', 'postgres', '{pg_pass}')"
    )

    assert node1.query("SELECT count() FROM pg_strict_local_only WHERE m = 2").rstrip() == "1"
    assert node1.query("SELECT count() FROM pg_strict_local_only WHERE l = 10").rstrip() == "1"
    assert (
        node1.query(
            "SELECT count() FROM pg_strict_local_only WHERE a = 1 SETTINGS external_table_strict_query = 1"
        ).rstrip()
        == "1"
    )
    # The `MATERIALIZED` column is read from the remote table, not computed from its expression.
    assert node1.query("SELECT a, m FROM pg_strict_local_only ORDER BY a").splitlines() == ["1\t2", "2\t3"]
    assert (
        node1.query(
            "SELECT count() FROM pg_strict_local_only WHERE m = 2 SETTINGS external_table_strict_query = 1"
        ).rstrip()
        == "1"
    )
    assert "INCORRECT_QUERY" in node1.query_and_get_error(
        "SELECT count() FROM pg_strict_local_only WHERE l = 10 SETTINGS external_table_strict_query = 1"
    )

    node1.query("DROP TABLE pg_strict_local_only")
    cursor.execute(f"DROP TABLE {table_name}")
    started_cluster.postgres_conn.commit()


def test_postgres_delete(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    host = f"{started_cluster.postgres_ip}:{started_cluster.postgres_port}"
    table_name = "test_delete"
    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
    cursor.execute(f"CREATE TABLE {table_name} (id integer NOT NULL, value text NOT NULL)")

    node1.query(
        f"CREATE TABLE test.pg_delete (id Int32, value String) "
        f"ENGINE = PostgreSQL('{host}', 'postgres', '{table_name}', 'postgres', '{pg_pass}')"
    )
    node1.query(
        "INSERT INTO test.pg_delete SELECT number, concat('name_', toString(number)) FROM numbers(100)"
    )

    # The lightweight syntax. The result is verified on the PostgreSQL side, and the pushed-down
    # statement is a single DELETE with the translated predicate.
    node1.query("DELETE FROM test.pg_delete WHERE id < 10")
    cursor.execute(f"SELECT count(*), min(id) FROM {table_name}")
    assert cursor.fetchall() == [(90, 10)]
    # `contains_in_log` wraps the pattern in a double-quoted shell string, so the double quotes
    # PostgreSQL uses to quote identifiers must be backslash-escaped to survive to `zgrep`.
    assert node1.contains_in_log('Query: DELETE FROM \\"test_delete\\" WHERE \\"id\\" < 10')

    # The ALTER syntax, with a predicate over both columns.
    node1.query("ALTER TABLE test.pg_delete DELETE WHERE value = 'name_10' OR id = 11")
    cursor.execute(f"SELECT count(*) FROM {table_name}")
    assert cursor.fetchall() == [(88,)]

    # A constant expression is folded into a literal before the push-down.
    node1.query("ALTER TABLE test.pg_delete DELETE WHERE id = 90 + 9")
    cursor.execute(f"SELECT count(*) FROM {table_name} WHERE id = 99")
    assert cursor.fetchall() == [(0,)]
    assert node1.contains_in_log('Query: DELETE FROM \\"test_delete\\" WHERE \\"id\\" = 99')

    # A predicate matching no rows succeeds as a no-op.
    node1.query("DELETE FROM test.pg_delete WHERE id = 100500")
    cursor.execute(f"SELECT count(*) FROM {table_name}")
    assert cursor.fetchall() == [(87,)]

    # A string literal with quotes is escaped in the PostgreSQL dialect: the statement stays
    # well-formed (a broken escape would be a PostgreSQL syntax error) and deletes nothing.
    node1.query("DELETE FROM test.pg_delete WHERE value = 'quo''te; DROP TABLE nope; --'")
    cursor.execute(f"SELECT count(*) FROM {table_name}")
    assert cursor.fetchall() == [(87,)]

    node1.query("DROP TABLE test.pg_delete")
    cursor.execute(f"DROP TABLE {table_name}")


def test_postgres_delete_connection_lost(started_cluster):
    # A pushed-down DELETE runs as a single remote statement in one transaction and is never
    # retried. If the connection is lost mid-statement, nothing may be committed, ClickHouse must
    # report the failure, and the pooled connection must be discarded so the next DELETE works.
    cursor = started_cluster.postgres_conn.cursor()
    host = f"{started_cluster.postgres_ip}:{started_cluster.postgres_port}"
    table_name = "test_delete_conn_lost"
    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
    cursor.execute(f"CREATE TABLE {table_name} (id integer NOT NULL, value text NOT NULL)")

    node1.query(
        f"CREATE TABLE test.pg_conn_lost (id Int32, value String) "
        f"ENGINE = PostgreSQL('{host}', 'postgres', '{table_name}', 'postgres', '{pg_pass}')"
    )
    node1.query(
        "INSERT INTO test.pg_conn_lost SELECT number, toString(number) FROM numbers(5)"
    )

    # Hold a row lock on id = 2 from a separate, non-autocommit PostgreSQL session so the
    # pushed-down DELETE parks on that row instead of completing.
    locker = get_postgres_conn(
        started_cluster.postgres_ip,
        started_cluster.postgres_port,
        database=True,
        auto_commit=False,
        database_name="postgres",
    )
    try:
        locker_cursor = locker.cursor()
        locker_cursor.execute(f"SELECT id FROM {table_name} WHERE id = 2 FOR UPDATE")

        # Fire the DELETE asynchronously; it blocks on the row lock above.
        delete_request = node1.get_query_request(
            "DELETE FROM test.pg_conn_lost WHERE id = 2",
            timeout=120,
            ignore_error=True,
        )

        # Wait until the backend running our DELETE is actually blocked on a lock, then kill it.
        backend_pid = None
        deadline = time.time() + 60
        while time.time() < deadline:
            cursor.execute(
                "SELECT pid FROM pg_stat_activity "
                f"WHERE query LIKE 'DELETE FROM%{table_name}%' "
                "AND state = 'active' AND wait_event_type = 'Lock'"
            )
            rows = cursor.fetchall()
            if rows:
                backend_pid = rows[0][0]
                break
            time.sleep(0.5)
        assert backend_pid is not None, "the pushed-down DELETE never reached the blocked state"

        cursor.execute(f"SELECT pg_terminate_backend({backend_pid})")

        # ClickHouse must surface the lost connection as an error, not a silent success.
        _, error = delete_request.get_answer_and_error()
        assert error, "DELETE should have failed after its PostgreSQL backend was terminated"
        assert (
            "POSTGRESQL_CONNECTION_FAILURE" in error
            or "POSTGRESQL_QUERY_ERROR" in error
            or "connection" in error.lower()
        ), error
    finally:
        locker.rollback()
        locker.close()

    # Nothing was committed: the transaction aborted when the backend died.
    cursor.execute(f"SELECT count(*) FROM {table_name}")
    assert cursor.fetchall() == [(5,)]

    # The pool discarded the broken connection, so the next DELETE succeeds on a fresh one.
    node1.query("DELETE FROM test.pg_conn_lost WHERE id = 2")
    cursor.execute(f"SELECT count(*) FROM {table_name}")
    assert cursor.fetchall() == [(4,)]

    node1.query("DROP TABLE test.pg_conn_lost")
    cursor.execute(f"DROP TABLE {table_name}")


def test_postgres_delete_errors(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    host = f"{started_cluster.postgres_ip}:{started_cluster.postgres_port}"
    table_name = "test_delete_errors"
    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
    cursor.execute(f"CREATE TABLE {table_name} (id integer NOT NULL, value text NOT NULL)")
    cursor.execute(
        f"INSERT INTO {table_name} SELECT i, 'name_' || i FROM generate_series(0, 9) AS i"
    )

    node1.query(
        f"CREATE TABLE test.pg_delete_errors (id Int32, value String) "
        f"ENGINE = PostgreSQL('{host}', 'postgres', '{table_name}', 'postgres', '{pg_pass}')"
    )

    def remote_count():
        cursor.execute(f"SELECT count(*) FROM {table_name}")
        return cursor.fetchall()[0][0]

    # A predicate with no PostgreSQL form is rejected in full, even when one conjunct could be
    # pushed down: weakening a DELETE filter would delete rows the query did not ask to delete.
    error = node1.query_and_get_error(
        "DELETE FROM test.pg_delete_errors WHERE toString(id) = '1' AND id >= 0"
    )
    assert "cannot be pushed down" in error
    assert remote_count() == 10

    # The UPDATE mutation is not supported yet.
    error = node1.query_and_get_error(
        "ALTER TABLE test.pg_delete_errors UPDATE value = 'x' WHERE id = 1"
    )
    assert "Only the DELETE mutation is supported" in error

    # Mutations cannot be combined.
    error = node1.query_and_get_error(
        "ALTER TABLE test.pg_delete_errors DELETE WHERE id = 1, DELETE WHERE id = 2"
    )
    assert "Mutations cannot be combined" in error
    assert remote_count() == 10

    # Nor with other commands: each segment would run on its own, so the
    # first DELETE would commit before a later one is checked.
    for commands in (
        "DELETE WHERE id = 1, COMMENT COLUMN id 'c', DELETE WHERE id = 2",
        "DELETE WHERE id = 1, COMMENT COLUMN id 'c'",
        "COMMENT COLUMN id 'c', DELETE WHERE id = 1",
    ):
        query = f"ALTER TABLE test.pg_delete_errors {commands}"
        error = node1.query_and_get_error(query)
        assert "cannot be combined with other ALTER commands" in error, query
    assert remote_count() == 10

    # A table backed by a query cannot be mutated.
    node1.query(
        f"CREATE TABLE test.pg_delete_query_backed "
        f"ENGINE = PostgreSQL('{host}', 'postgres', query('SELECT id, value FROM {table_name}'), 'postgres', '{pg_pass}')"
    )
    error = node1.query_and_get_error(
        "DELETE FROM test.pg_delete_query_backed WHERE id = 1"
    )
    assert "Cannot mutate a PostgreSQL table representing the result of a query" in error
    assert remote_count() == 10

    # A PostgreSQL error is returned to the caller: a role without the DELETE privilege.
    cursor.execute("DROP ROLE IF EXISTS delete_norole")
    cursor.execute("CREATE ROLE delete_norole WITH LOGIN PASSWORD 'norole_pass'")
    cursor.execute(f"GRANT SELECT ON {table_name} TO delete_norole")
    node1.query(
        f"CREATE TABLE test.pg_delete_noperm (id Int32, value String) "
        f"ENGINE = PostgreSQL('{host}', 'postgres', '{table_name}', 'delete_norole', 'norole_pass')"
    )
    error = node1.query_and_get_error("DELETE FROM test.pg_delete_noperm WHERE id = 1")
    assert "permission denied" in error
    assert remote_count() == 10

    # The remote table disappeared after the ClickHouse table was created: the PostgreSQL error
    # is returned with its SQLSTATE (42P01, undefined_table).
    cursor.execute(f"DROP TABLE {table_name}")
    error = node1.query_and_get_error("DELETE FROM test.pg_delete_errors WHERE id = 1")
    assert "SQLSTATE 42P01" in error

    cursor.execute("DROP ROLE delete_norole")


def test_postgres_delete_schema_and_quoted_identifiers(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP SCHEMA IF EXISTS delete_schema CASCADE")
    cursor.execute("CREATE SCHEMA delete_schema")
    # Mixed-case table and column names force PostgreSQL identifier quoting in the pushed-down DELETE.
    cursor.execute('CREATE TABLE delete_schema."MyTable" ("Id" integer NOT NULL, "Value" text NOT NULL)')
    cursor.execute(
        "INSERT INTO delete_schema.\"MyTable\" SELECT i, 'name_' || i FROM generate_series(0, 9) AS i"
    )

    node1.query(
        f"CREATE TABLE test.pg_delete_schema (`Id` Int32, `Value` String) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'MyTable', 'postgres', '{pg_pass}', 'delete_schema')"
    )

    node1.query("DELETE FROM test.pg_delete_schema WHERE `Id` < 5")
    cursor.execute('SELECT count(*), min("Id") FROM delete_schema."MyTable"')
    assert cursor.fetchall() == [(5, 5)]
    # The schema, table and column reach PostgreSQL as quoted identifiers; `contains_in_log` wraps
    # its pattern in double quotes, so each one must be backslash-escaped (see test_postgres_delete).
    assert node1.contains_in_log(
        'Query: DELETE FROM \\"delete_schema\\".\\"MyTable\\" WHERE \\"Id\\" < 5'
    )

    node1.query("DROP TABLE test.pg_delete_schema")
    cursor.execute("DROP SCHEMA delete_schema CASCADE")


def test_postgres_delete_named_collection(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_nc")
    cursor.execute("CREATE TABLE test_delete_nc (a integer NOT NULL, b integer NOT NULL)")
    cursor.execute("INSERT INTO test_delete_nc SELECT i, i FROM generate_series(0, 9) AS i")

    # The `postgres1` named collection carries host/user/password/db; the table name is overridden.
    # DELETE must work the same whether the connection is configured positionally or by collection.
    node1.query(
        "CREATE TABLE test.pg_delete_nc (a Int32, b Int32) "
        "ENGINE = PostgreSQL(postgres1, table='test_delete_nc')"
    )
    node1.query("DELETE FROM test.pg_delete_nc WHERE a >= 5")
    cursor.execute("SELECT count(*) FROM test_delete_nc")
    assert cursor.fetchall() == [(5,)]

    node1.query("DROP TABLE test.pg_delete_nc")
    cursor.execute("DROP TABLE test_delete_nc")


def test_postgres_delete_in_partition_rejected(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_partition")
    cursor.execute("CREATE TABLE test_delete_partition (id integer)")
    cursor.execute("INSERT INTO test_delete_partition SELECT i FROM generate_series(0, 9) AS i")

    node1.query(
        f"CREATE TABLE test.pg_delete_partition (id Int32) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_partition', 'postgres', '{pg_pass}')"
    )

    # A PostgreSQL table has no MergeTree partitions; `IN PARTITION` is rejected before any remote
    # statement is sent, so it can never widen the scope of the delete.
    error = node1.query_and_get_error(
        "DELETE FROM test.pg_delete_partition IN PARTITION 1 WHERE id = 1"
    )
    assert "IN PARTITION is not supported" in error
    # The ALTER form is refused by the mutation validation, before mutate().
    error = node1.query_and_get_error(
        "ALTER TABLE test.pg_delete_partition DELETE IN PARTITION 1 WHERE id = 1"
    )
    assert "IN PARTITION is not supported" in error
    cursor.execute("SELECT count(*) FROM test_delete_partition")
    assert cursor.fetchall() == [(10,)]

    node1.query("DROP TABLE test.pg_delete_partition")
    cursor.execute("DROP TABLE test_delete_partition")


def test_postgres_delete_predicate_rejected(started_cluster):
    # Predicates whose pushed-down form could delete different rows than ClickHouse's own are
    # rejected before any remote statement runs, so no row is ever removed. One table covers every
    # rejected shape; each case keeps its own expected reason, so a regression points at the right
    # guard. Both `DELETE FROM` and `ALTER TABLE ... DELETE` are exercised where they were before.
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_reject")
    cursor.execute(
        "CREATE TABLE test_delete_reject "
        "(id integer NOT NULL, big bigint NOT NULL, f double precision, s text NOT NULL, "
        "a integer, b integer)"
    )
    # A NaN in f (PostgreSQL orders it above every value), the 1e17+130 value in big (a float
    # literal reparses to a different value), and an all-NULL (a, b) row (row/tuple null tests diverge).
    cursor.execute(
        "INSERT INTO test_delete_reject VALUES "
        "(1, 100000000000000130, 1.5, 'a', NULL, NULL), "
        "(2, 5, 'NaN', 'b', 1, 2), "
        "(3, 7, -4.0, 'c', 1, NULL)"
    )
    node1.query(
        f"CREATE TABLE test.pg_delete_reject "
        f"(id Int32, big Int64, f Float64, s String, a Nullable(Int32), b Nullable(Int32)) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_reject', 'postgres', '{pg_pass}')"
    )

    not_pushed = ["not pushed down", "cannot be pushed down"]
    decimal_reject = not_pushed + ["Type mismatch in IN or VALUES section"]
    nested_reject = ["cannot be pushed down", "NULL test"]
    rowval_reject = ["scalar-column", "cannot be pushed down"]
    # (predicate, syntaxes to try, error must contain any of these reasons).
    cases = [
        # Floating-point column (NaN ordering differs between the engines).
        ("f > 0", ["delete"], ["floating-point"]),
        # Floating-point literal (reparsed by PostgreSQL as a different numeric value).
        ("big = toFloat64(100000000000000128)", ["delete", "alter"], not_pushed),
        ("big IN (100000000000000128., 0.)", ["delete"], not_pushed),
        # Decimal literal (rescaling an integer operand can overflow); Decimal512 is the widest.
        ("id > toDecimal32(0, 9)", ["delete", "alter"], decimal_reject),
        ("id IN (toDecimal64(3, 4), toDecimal64(5, 4))", ["delete"], decimal_reject),
        ("id > toDecimal512(0, 153)", ["delete", "alter"], decimal_reject),
        # The same behind `Nullable` / `LowCardinality`: folding must keep
        # them numbers, not '0' / '1.5', which the literal check lets through.
        ("id > toNullable(toDecimal32(0, 9))", ["delete", "alter"], decimal_reject),
        ("big = toNullable(toFloat64(100000000000000128))", ["delete"], not_pushed),
        ("id > toLowCardinality(toNullable(toFloat64(1.5)))", ["delete"], not_pushed),
        # isNull/isNotNull on a tuple renders as a SQL row-null test over the fields.
        ("isNull(tuple(a, b))", ["delete", "alter"], ["plain column"]),
        ("isNotNull(tuple(a, b))", ["delete"], ["plain column"]),
        # A comparison nesting another: the inner null test / text ordering is still validated.
        ("isNull(tuple(a, b)) = (id = 1)", ["delete", "alter"], nested_reject),
        ("(s < 'Z') = (id = 1)", ["delete"], nested_reject),
        # Row/tuple value referencing a column (row NULL/membership semantics differ).
        ("(a, b) IN ((1, 2), (3, 4))", ["delete"], rowval_reject),
        ("(a, b) NOT IN ((1, 2), (3, 4))", ["delete", "alter"], rowval_reject),
        ("((a, id), id) = ((b, id), id)", ["delete"], rowval_reject),
    ]
    syntaxes = {
        "delete": "DELETE FROM test.pg_delete_reject WHERE {}",
        "alter": "ALTER TABLE test.pg_delete_reject DELETE WHERE {}",
    }
    for predicate, which, accepted in cases:
        for syntax in which:
            query = syntaxes[syntax].format(predicate)
            error = node1.query_and_get_error(query)
            assert any(reason in error for reason in accepted), f"{query}: {error}"

    # Every predicate above was refused before execution, so nothing was deleted.
    cursor.execute("SELECT count(*) FROM test_delete_reject")
    assert cursor.fetchall() == [(3,)]

    node1.query("DROP TABLE test.pg_delete_reject")
    cursor.execute("DROP TABLE test_delete_reject")


def test_postgres_delete_predicate_pushed_down(started_cluster):
    # The complement of test_postgres_delete_predicate_rejected: predicates whose semantics do match
    # are pushed down and applied on the remote, including when the table also has a float column the
    # predicate does not touch.
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_pushdown")
    cursor.execute(
        "CREATE TABLE test_delete_pushdown (id integer NOT NULL, f double precision, b integer)"
    )
    cursor.execute(
        "INSERT INTO test_delete_pushdown VALUES (1, 1.5, NULL), (2, 2.0, 2), (3, 'NaN', NULL), (4, 4.0, 4)"
    )
    node1.query(
        f"CREATE TABLE test.pg_delete_pushdown (id Int32, f Float64, b Nullable(Int32)) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_pushdown', 'postgres', '{pg_pass}')"
    )

    # An integer IN set over a supported column pushes down, even though the table has a float column.
    node1.query("DELETE FROM test.pg_delete_pushdown WHERE id IN (1, 100)")
    cursor.execute("SELECT count(*) FROM test_delete_pushdown")
    assert cursor.fetchall() == [(3,)]

    # A non-NULL `Nullable` integer folds to an integer and still pushes down.
    node1.query("DELETE FROM test.pg_delete_pushdown WHERE id = toNullable(4)")
    cursor.execute("SELECT id FROM test_delete_pushdown ORDER BY id")
    assert cursor.fetchall() == [(2,), (3,)]

    # A plain-column IS NULL test pushes down (unlike the tuple form, which is rejected above).
    node1.query("DELETE FROM test.pg_delete_pushdown WHERE isNull(b)")
    cursor.execute("SELECT id FROM test_delete_pushdown ORDER BY id")
    assert cursor.fetchall() == [(2,)]

    # The ALTER form of a scalar integer predicate pushes down too.
    node1.query("ALTER TABLE test.pg_delete_pushdown DELETE WHERE id = 2")
    cursor.execute("SELECT count(*) FROM test_delete_pushdown")
    assert cursor.fetchall() == [(0,)]

    node1.query("DROP TABLE test.pg_delete_pushdown")
    cursor.execute("DROP TABLE test_delete_pushdown")


def test_postgres_delete_constant_conditions(started_cluster):
    # An integer where a condition is expected (whole predicate, AND/OR/NOT
    # argument) is true when nonzero, as in ClickHouse's ALTER ... DELETE, for
    # any sign and up to 64 bits. PostgreSQL needs it as `1 = 1` / `1 = 0`;
    # integers compared with a column stay as they are.
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_const")
    cursor.execute("CREATE TABLE test_delete_const (id integer NOT NULL)")
    node1.query(
        f"CREATE TABLE test.pg_delete_const (id Int32) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_const', 'postgres', '{pg_pass}')"
    )

    syntaxes = {
        "delete": "DELETE FROM test.pg_delete_const WHERE {}",
        "alter": "ALTER TABLE test.pg_delete_const DELETE WHERE {}",
    }
    # (predicate, ids left of 1, 2, 3).
    cases = [
        ("2", []),
        ("-1", []),
        ("toInt64(1)", []),
        ("toUInt64(18446744073709551615)", []),
        ("toInt64(0)", [1, 2, 3]),
        ("NOT 2", [1, 2, 3]),
        ("NOT toInt64(0)", []),
        ("id = 1 AND 2", [2, 3]),
        ("id = 1 AND -1", [2, 3]),
        ("id = 1 OR toInt64(0)", [2, 3]),
        ("id = 1 AND 0", [1, 2, 3]),
        ("id = 2 OR NOT -3", [1, 3]),
    ]
    for predicate, expected in cases:
        for syntax, template in syntaxes.items():
            cursor.execute("TRUNCATE test_delete_const")
            cursor.execute("INSERT INTO test_delete_const VALUES (1), (2), (3)")
            query = template.format(predicate)
            node1.query(query)
            cursor.execute("SELECT id FROM test_delete_const ORDER BY id")
            assert [row[0] for row in cursor.fetchall()] == expected, query

    # A 128/256-bit integer is not a condition in ClickHouse: its mutation
    # validation (or else the pushdown) refuses it, and nothing is deleted.
    cursor.execute("TRUNCATE test_delete_const")
    cursor.execute("INSERT INTO test_delete_const VALUES (1), (2), (3)")
    for predicate in ["toUInt128(2)", "id = 1 AND toInt256(-3)", "NOT toInt128(0)"]:
        for template in syntaxes.values():
            query = template.format(predicate)
            error = node1.query_and_get_error(query)
            reasons = ["as a condition", "Illegal type", "simple numeric type"]
            assert any(reason in error for reason in reasons), f"{query}: {error}"
    cursor.execute("SELECT count(*) FROM test_delete_const")
    assert cursor.fetchall() == [(3,)]

    node1.query("DROP TABLE test.pg_delete_const")
    cursor.execute("DROP TABLE test_delete_const")


def test_postgres_delete_in_set_with_null(started_cluster):
    # ClickHouse leaves a NULL member out of an IN set, so a NULL row never
    # matches and `b NOT IN (1, NULL)` deletes b = 2 only. The set must reach
    # PostgreSQL without the NULL, where NOT IN (1, NULL) would match nothing.
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_in_null")
    cursor.execute("CREATE TABLE test_delete_in_null (id integer NOT NULL, b integer)")
    node1.query(
        f"CREATE TABLE test.pg_delete_in_null (id Int32, b Nullable(Int32)) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_in_null', 'postgres', '{pg_pass}')"
    )

    syntaxes = (
        "DELETE FROM test.pg_delete_in_null WHERE {}",
        "ALTER TABLE test.pg_delete_in_null DELETE WHERE {}",
    )
    # (predicate, ids left of (1, b = 1), (2, b = 2), (3, b = NULL)).
    cases = [
        ("b NOT IN (1, NULL)", [1, 3]),
        ("b IN (2, NULL)", [1, 3]),
    ]
    for predicate, expected in cases:
        for template in syntaxes:
            cursor.execute("TRUNCATE test_delete_in_null")
            cursor.execute("INSERT INTO test_delete_in_null VALUES (1, 1), (2, 2), (3, NULL)")
            query = template.format(predicate)
            node1.query(query)
            cursor.execute("SELECT id FROM test_delete_in_null ORDER BY id")
            assert [row[0] for row in cursor.fetchall()] == expected, query

    node1.query("DROP TABLE test.pg_delete_in_null")
    cursor.execute("DROP TABLE test_delete_in_null")


def test_postgres_delete_supported_type_predicates(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_types")
    cursor.execute(
        "CREATE TABLE test_delete_types (id integer NOT NULL, u uuid NOT NULL, name text NOT NULL)"
    )
    cursor.execute(
        "INSERT INTO test_delete_types VALUES "
        "(1, '11111111-1111-1111-1111-111111111111', 'alpha'), "
        "(2, '22222222-2222-2222-2222-222222222222', 'beta'), "
        "(3, '33333333-3333-3333-3333-333333333333', 'gamma'), "
        "(4, '44444444-4444-4444-4444-444444444444', 'delta')"
    )
    node1.query(
        f"CREATE TABLE test.pg_delete_types (id Int32, u UUID, name String) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_types', 'postgres', '{pg_pass}')"
    )

    # Every supported type/operator pair: integer (ordering), uuid (equality) and text (equality / IN
    # under the default, deterministic collation) have identical comparison semantics in both engines,
    # so each predicate is pushed down and applied on the remote.
    node1.query("DELETE FROM test.pg_delete_types WHERE id < 2")  # removes id 1
    node1.query(
        "DELETE FROM test.pg_delete_types WHERE u = '22222222-2222-2222-2222-222222222222'"
    )  # removes id 2
    node1.query("DELETE FROM test.pg_delete_types WHERE name IN ('gamma', 'zeta')")  # removes id 3
    cursor.execute("SELECT id FROM test_delete_types ORDER BY id")
    assert cursor.fetchall() == [(4,)]

    # The ALTER form takes the same validated pushdown path.
    node1.query("ALTER TABLE test.pg_delete_types DELETE WHERE id = 4")
    cursor.execute("SELECT count(*) FROM test_delete_types")
    assert cursor.fetchall() == [(0,)]

    node1.query("DROP TABLE test.pg_delete_types")
    cursor.execute("DROP TABLE test_delete_types")


def test_postgres_delete_type_mismatch_rejected(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_mismatch")
    # `id` is really an integer and `price` a numeric; `name` is text.
    cursor.execute("CREATE TABLE test_delete_mismatch (id integer NOT NULL, price numeric(10,2) NOT NULL, name text NOT NULL)")
    cursor.execute(
        "INSERT INTO test_delete_mismatch VALUES (1, 9.99, 'a'), (10, 1.50, 'b'), (11, 2.50, 'c')"
    )
    # The ClickHouse column `id` is declared String over a remote integer: ClickHouse compares
    # `id = '01'` as a string (no match), PostgreSQL as an integer (`01` = 1). A pushed-down delete
    # would commit PostgreSQL's match, so the type divergence is rejected rather than trusted.
    node1.query(
        f"CREATE TABLE test.pg_delete_mismatch (id String, price Decimal(10,2), name String) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_mismatch', 'postgres', '{pg_pass}')"
    )

    error = node1.query_and_get_error("DELETE FROM test.pg_delete_mismatch WHERE id = '01'")
    assert "cannot be pushed down" in error and "not an integer in ClickHouse" in error

    # An unsupported remote type (numeric/Decimal) is rejected rather than pushed down. The decimal
    # ClickHouse column is caught by the predicate guard ("not pushed down"); were it some other
    # unsupported remote type, the equivalence check would reject it ("cannot be pushed down").
    error = node1.query_and_get_error("DELETE FROM test.pg_delete_mismatch WHERE price < 2")
    assert "not pushed down" in error or "cannot be pushed down" in error

    # Ordering on a text column depends on the remote collation, so it is not pushed down.
    error = node1.query_and_get_error("DELETE FROM test.pg_delete_mismatch WHERE name < 'c'")
    assert "cannot be pushed down" in error and "ordering operator" in error

    # None of the rejected predicates touched the remote table.
    cursor.execute("SELECT count(*) FROM test_delete_mismatch")
    assert cursor.fetchall() == [(3,)]

    node1.query("DROP TABLE test.pg_delete_mismatch")
    cursor.execute("DROP TABLE test_delete_mismatch")


def test_postgres_delete_integer_narrowing_rejected(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_narrow")
    cursor.execute("CREATE TABLE test_delete_narrow (id integer NOT NULL)")
    cursor.execute("INSERT INTO test_delete_narrow VALUES (255), (1)")

    # A remote `integer` read into a ClickHouse `Int8` is narrowed by insertPostgreSQLValue (255 -> -1),
    # so `id > 0` matches different rows in the two engines; a pushed-down delete would remove what
    # PostgreSQL matched. The narrowing mapping is therefore rejected.
    node1.query(
        f"CREATE TABLE test.pg_delete_narrow (id Int8) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_narrow', 'postgres', '{pg_pass}')"
    )
    error = node1.query_and_get_error("DELETE FROM test.pg_delete_narrow WHERE id > 0")
    assert "cannot be pushed down" in error
    node1.query("DROP TABLE test.pg_delete_narrow")

    # An unsigned ClickHouse integer is rejected too: a negative remote value would wrap.
    node1.query(
        f"CREATE TABLE test.pg_delete_unsigned (id UInt32) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_narrow', 'postgres', '{pg_pass}')"
    )
    error = node1.query_and_get_error("DELETE FROM test.pg_delete_unsigned WHERE id > 0")
    assert "cannot be pushed down" in error
    node1.query("DROP TABLE test.pg_delete_unsigned")

    # Nothing was deleted by the rejected predicates.
    cursor.execute("SELECT count(*) FROM test_delete_narrow")
    assert cursor.fetchall() == [(2,)]

    # A signed ClickHouse integer at least as wide as the remote `integer` represents it losslessly.
    node1.query(
        f"CREATE TABLE test.pg_delete_wide (id Int64) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_narrow', 'postgres', '{pg_pass}')"
    )
    node1.query("DELETE FROM test.pg_delete_wide WHERE id > 0")
    cursor.execute("SELECT count(*) FROM test_delete_narrow")
    assert cursor.fetchall() == [(0,)]
    node1.query("DROP TABLE test.pg_delete_wide")
    cursor.execute("DROP TABLE test_delete_narrow")


def test_postgres_delete_nullable_mismatch_rejected(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_nullable")
    cursor.execute("CREATE TABLE test_delete_nullable (id integer NOT NULL, name text)")  # name is nullable
    cursor.execute("INSERT INTO test_delete_nullable VALUES (1, 'a'), (2, NULL)")

    # A remote NULL is read into a non-Nullable ClickHouse column as the column default, so a predicate
    # on that column matches different rows in the two engines. With the ClickHouse column non-Nullable,
    # both isNull and a value comparison on the nullable remote column are rejected.
    node1.query(
        f"CREATE TABLE test.pg_delete_nullable (id Int32, name String) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_nullable', 'postgres', '{pg_pass}')"
    )
    for query in (
        "DELETE FROM test.pg_delete_nullable WHERE name = 'a'",
        "DELETE FROM test.pg_delete_nullable WHERE isNull(name)",
    ):
        error = node1.query_and_get_error(query)
        assert "cannot be pushed down" in error and "not Nullable" in error
    cursor.execute("SELECT count(*) FROM test_delete_nullable")
    assert cursor.fetchall() == [(2,)]
    node1.query("DROP TABLE test.pg_delete_nullable")

    # A Nullable ClickHouse column matches the remote NULL semantics, so the deletes are pushed down.
    node1.query(
        f"CREATE TABLE test.pg_delete_nullable2 (id Int32, name Nullable(String)) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_nullable', 'postgres', '{pg_pass}')"
    )
    node1.query("DELETE FROM test.pg_delete_nullable2 WHERE isNull(name)")  # removes id 2
    node1.query("DELETE FROM test.pg_delete_nullable2 WHERE name = 'a'")  # removes id 1
    cursor.execute("SELECT count(*) FROM test_delete_nullable")
    assert cursor.fetchall() == [(0,)]
    node1.query("DROP TABLE test.pg_delete_nullable2")
    cursor.execute("DROP TABLE test_delete_nullable")


def test_postgres_delete_date_rejected(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_date")
    cursor.execute("CREATE TABLE test_delete_date (d date NOT NULL)")
    cursor.execute("INSERT INTO test_delete_date VALUES ('2020-01-01'), ('1900-01-01')")

    # PostgreSQL's date range exceeds ClickHouse Date/Date32, so a remote date can wrap when read
    # (1900-01-01 -> 2079-06-07) and the pushed predicate would refer to different rows. Rejected in v1.
    node1.query(
        f"CREATE TABLE test.pg_delete_date (d Date) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_date', 'postgres', '{pg_pass}')"
    )
    error = node1.query_and_get_error("DELETE FROM test.pg_delete_date WHERE d < '2021-01-01'")
    assert "cannot be pushed down" in error
    cursor.execute("SELECT count(*) FROM test_delete_date")
    assert cursor.fetchall() == [(2,)]
    node1.query("DROP TABLE test.pg_delete_date")
    cursor.execute("DROP TABLE test_delete_date")


def test_postgres_delete_isnull_composite_column_rejected(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_composite")
    cursor.execute("DROP TYPE IF EXISTS delete_pair")
    cursor.execute("CREATE TYPE delete_pair AS (a integer, b integer)")
    cursor.execute("CREATE TABLE test_delete_composite (s delete_pair)")
    cursor.execute(
        "INSERT INTO test_delete_composite VALUES (ROW(NULL, NULL)), (ROW(1, NULL)), (ROW(1, 2))"
    )

    # A composite (row) column whose fields are all NULL is reported as NULL by PostgreSQL's row-null
    # semantics, but ClickHouse reads that value as the non-null string '(,)'. Here the operand of the
    # null test is a plain column (unlike test_postgres_delete_isnull_tuple_rejected, which rejects a
    # tuple() expression at the AST level), so it reaches the column-equivalence checker — which must
    # reject it, because a pushed-down isNull/isNotNull would delete the all-NULL row ClickHouse's own
    # predicate does not match. Both null tests and both delete forms are rejected.
    node1.query(
        f"CREATE TABLE test.pg_delete_composite (s Nullable(String)) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_composite', 'postgres', '{pg_pass}')"
    )
    for query in (
        "DELETE FROM test.pg_delete_composite WHERE isNull(s)",
        "DELETE FROM test.pg_delete_composite WHERE isNotNull(s)",
        "ALTER TABLE test.pg_delete_composite DELETE WHERE isNull(s)",
    ):
        error = node1.query_and_get_error(query)
        assert "cannot be pushed down" in error
    cursor.execute("SELECT count(*) FROM test_delete_composite")
    assert cursor.fetchall() == [(3,)]

    node1.query("DROP TABLE test.pg_delete_composite")
    cursor.execute("DROP TABLE test_delete_composite")
    cursor.execute("DROP TYPE delete_pair")


def test_postgres_delete_cancellation_during_lock(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_lock")
    cursor.execute("CREATE TABLE test_delete_lock (id integer NOT NULL)")
    cursor.execute("INSERT INTO test_delete_lock VALUES (1), (2)")

    node1.query(
        f"CREATE TABLE test.pg_delete_lock (id Int32) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_lock', 'postgres', '{pg_pass}')"
    )

    # A second session holds ACCESS EXCLUSIVE, so the delete's ROW EXCLUSIVE
    # lock blocks. `max_execution_time` must still interrupt that wait (the
    # cancel watcher is armed before the lock), not hang until it is released.
    blocker = get_postgres_conn(
        started_cluster.postgres_ip, started_cluster.postgres_port, database=False, auto_commit=False
    )
    bcur = blocker.cursor()
    bcur.execute("LOCK TABLE test_delete_lock IN ACCESS EXCLUSIVE MODE")
    try:
        error = node1.query_and_get_error(
            "DELETE FROM test.pg_delete_lock WHERE id = 1 SETTINGS max_execution_time = 1"
        )
        assert "TIMEOUT_EXCEEDED" in error or "QUERY_WAS_CANCELLED" in error
    finally:
        blocker.rollback()
        blocker.close()

    # The delete never committed, so both rows survive.
    cursor.execute("SELECT count(*) FROM test_delete_lock")
    assert cursor.fetchall() == [(2,)]

    node1.query("DROP TABLE test.pg_delete_lock")
    cursor.execute("DROP TABLE test_delete_lock")


def test_postgres_delete_non_deterministic_collation_rejected(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_ci")
    cursor.execute("DROP COLLATION IF EXISTS test_delete_ci_coll")
    # A non-deterministic collation makes PostgreSQL treat strings ClickHouse considers distinct as
    # equal (here, case-insensitively), so `name = 'ALPHA'` would delete the 'alpha' row on the
    # remote while ClickHouse's bytewise equality would not. Equality under such a collation is
    # therefore rejected, and both rows must survive.
    cursor.execute(
        "CREATE COLLATION test_delete_ci_coll (provider = icu, locale = 'und-u-ks-level2', deterministic = false)"
    )
    cursor.execute("CREATE TABLE test_delete_ci (name text COLLATE test_delete_ci_coll NOT NULL)")
    cursor.execute("INSERT INTO test_delete_ci VALUES ('alpha'), ('beta')")

    node1.query(
        f"CREATE TABLE test.pg_delete_ci (name String) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_ci', 'postgres', '{pg_pass}')"
    )
    error = node1.query_and_get_error("DELETE FROM test.pg_delete_ci WHERE name = 'ALPHA'")
    assert "cannot be pushed down" in error and "non-deterministic collation" in error
    cursor.execute("SELECT count(*) FROM test_delete_ci")
    assert cursor.fetchall() == [(2,)]

    node1.query("DROP TABLE test.pg_delete_ci")
    cursor.execute("DROP TABLE test_delete_ci")
    cursor.execute("DROP COLLATION test_delete_ci_coll")


def test_postgres_delete_on_cluster_rejected(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_cluster")
    cursor.execute("CREATE TABLE test_delete_cluster (id integer)")
    cursor.execute("INSERT INTO test_delete_cluster SELECT i FROM generate_series(0, 4) AS i")

    node1.query(
        f"CREATE TABLE test.pg_delete_cluster (id Int32) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_cluster', 'postgres', '{pg_pass}')"
    )
    # Each host of a cluster can point at a different PostgreSQL destination; the lightweight
    # DELETE route mutates only the initiator's remote and cannot distribute, so an ON CLUSTER
    # clause is rejected rather than silently applied to one host (ALTER ... DELETE takes the DDL path).
    error = node1.query_and_get_error(
        "DELETE FROM test.pg_delete_cluster ON CLUSTER test_shard_localhost WHERE id = 1"
    )
    assert "ON CLUSTER is not supported" in error
    cursor.execute("SELECT count(*) FROM test_delete_cluster")
    assert cursor.fetchall() == [(5,)]

    # Same rejection must hold when the engine is reached through a table-function proxy
    # (CREATE TABLE ... AS postgresql(...)). That proxy is not unwrapped by
    # resolveStorageProxyLoading, so the guard relies on isExternalDatabase() being forwarded
    # through StorageProxy; otherwise the ON CLUSTER clause would be silently dropped.
    node1.query(
        f"CREATE TABLE test.pg_delete_cluster_tf AS "
        f"postgresql('postgres1:5432', 'postgres', 'test_delete_cluster', 'postgres', '{pg_pass}')"
    )
    error_tf = node1.query_and_get_error(
        "DELETE FROM test.pg_delete_cluster_tf ON CLUSTER test_shard_localhost WHERE id = 1"
    )
    assert "ON CLUSTER is not supported" in error_tf
    cursor.execute("SELECT count(*) FROM test_delete_cluster")
    assert cursor.fetchall() == [(5,)]

    # And through an Alias, or a chain of them: each forwards the delete.
    # An Alias may not be created onto an existing Alias, so a chain is
    # built from its outer end, while its target does not exist yet.
    node1.query(
        "CREATE TABLE test.pg_delete_cluster_alias2 "
        "ENGINE = Alias('test', 'pg_delete_cluster_alias')"
    )
    node1.query(
        "CREATE TABLE test.pg_delete_cluster_alias "
        "ENGINE = Alias('test', 'pg_delete_cluster')"
    )
    # Alias of the table-function proxy: forwarded through StorageProxy.
    node1.query(
        "CREATE TABLE test.pg_delete_cluster_tf_alias "
        "ENGINE = Alias('test', 'pg_delete_cluster_tf')"
    )
    aliases = (
        "pg_delete_cluster_alias",
        "pg_delete_cluster_alias2",
        "pg_delete_cluster_tf_alias",
    )
    for alias in aliases:
        error_alias = node1.query_and_get_error(
            f"DELETE FROM test.{alias} ON CLUSTER test_shard_localhost WHERE id = 1"
        )
        assert "ON CLUSTER is not supported" in error_alias, alias
    cursor.execute("SELECT count(*) FROM test_delete_cluster")
    assert cursor.fetchall() == [(5,)]

    # Without access to the target, the user learns nothing about it: the
    # access error comes before any external-database one.
    user = "pg_delete_alias_user"
    node1.query(f"DROP USER IF EXISTS {user}")
    node1.query(f"CREATE USER {user}")
    node1.query(f"GRANT SELECT, ALTER ON test.pg_delete_cluster_alias TO {user}")
    node1.query(f"GRANT CLUSTER ON *.* TO {user}")
    queries = (
        "DELETE FROM test.pg_delete_cluster_alias ON CLUSTER test_shard_localhost "
        "WHERE id = 1",
        "ALTER TABLE test.pg_delete_cluster_alias DELETE WHERE id = 1, "
        "COMMENT COLUMN id 'c'",
    )
    for query in queries:
        error = node1.query_and_get_error(query, user=user)
        assert "ACCESS_DENIED" in error, f"{query}: {error}"
    # With access to the target too, the external-database error follows.
    node1.query(
        f"GRANT SELECT, ALTER, SHOW COLUMNS ON test.pg_delete_cluster TO {user}"
    )
    error = node1.query_and_get_error(queries[0], user=user)
    assert "ON CLUSTER is not supported" in error, error
    error = node1.query_and_get_error(queries[1], user=user)
    assert "cannot be combined with other ALTER commands" in error, error
    node1.query(f"DROP USER {user}")
    cursor.execute("SELECT count(*) FROM test_delete_cluster")
    assert cursor.fetchall() == [(5,)]

    node1.query("DROP TABLE test.pg_delete_cluster_tf_alias")
    node1.query("DROP TABLE test.pg_delete_cluster_alias2")
    node1.query("DROP TABLE test.pg_delete_cluster_alias")
    node1.query("DROP TABLE test.pg_delete_cluster_tf")
    node1.query("DROP TABLE test.pg_delete_cluster")
    cursor.execute("DROP TABLE test_delete_cluster")


def test_postgres_delete_experimental_flag(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_flag")
    cursor.execute("CREATE TABLE test_delete_flag (id integer NOT NULL)")
    cursor.execute("INSERT INTO test_delete_flag SELECT i FROM generate_series(0, 9) AS i")

    node1.query(
        f"CREATE TABLE test.pg_delete_flag (id Int32) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_flag', 'postgres', '{pg_pass}')"
    )

    # Mutations on the PostgreSQL engine are gated behind an experimental opt-in. With it off, both the
    # lightweight DELETE and the ALTER ... DELETE form are rejected before anything reaches the remote.
    for query in (
        "DELETE FROM test.pg_delete_flag WHERE id = 1 SETTINGS allow_experimental_postgresql_mutations = 0",
        "ALTER TABLE test.pg_delete_flag DELETE WHERE id = 1 SETTINGS allow_experimental_postgresql_mutations = 0",
    ):
        error = node1.query_and_get_error(query)
        assert "allow_experimental_postgresql_mutations" in error
    cursor.execute("SELECT count(*) FROM test_delete_flag")
    assert cursor.fetchall() == [(10,)]

    # With the setting enabled the delete is pushed down and applied on the remote.
    node1.query(
        "DELETE FROM test.pg_delete_flag WHERE id = 1 SETTINGS allow_experimental_postgresql_mutations = 1"
    )
    cursor.execute("SELECT count(*) FROM test_delete_flag")
    assert cursor.fetchall() == [(9,)]

    node1.query("DROP TABLE test.pg_delete_flag")
    cursor.execute("DROP TABLE test_delete_flag")


def test_postgres_delete_replicated_database_runs_once(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_delete_repl")
    cursor.execute("CREATE TABLE test_delete_repl (id integer NOT NULL, value text NOT NULL)")
    cursor.execute(
        "INSERT INTO test_delete_repl SELECT i, 'name_' || i FROM generate_series(0, 9) AS i"
    )

    # A Replicated database replicates DDL to every replica through a Keeper log. A PostgreSQL table is
    # backed by a single shared remote, so a DELETE/UPDATE must execute once on the initiator, not be
    # replicated and re-run on each replica (redundant, and on a log retry it could re-send a
    # non-idempotent statement). Both nodes reach the same postgres1, so a regression that replicated
    # the mutation would run it on node2 and show up in node2's log.
    node1.query("DROP DATABASE IF EXISTS pg_repl SYNC")
    node2.query("DROP DATABASE IF EXISTS pg_repl SYNC")
    node1.query(
        "CREATE DATABASE pg_repl ENGINE = Replicated('/clickhouse/databases/pg_repl', 'shard1', 'replica1')"
    )
    node2.query(
        "CREATE DATABASE pg_repl ENGINE = Replicated('/clickhouse/databases/pg_repl', 'shard1', 'replica2')"
    )
    # Explicit columns so the CREATE does not need to reach PostgreSQL; the definition replicates to node2.
    node1.query(
        f"CREATE TABLE pg_repl.pg (id Int32, value String) "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_repl', 'postgres', '{pg_pass}')"
    )
    node2.query("SYSTEM SYNC DATABASE REPLICA pg_repl")
    assert "pg" in node2.query("SHOW TABLES FROM pg_repl")

    # An Alias of the table forwards the delete, so it must run once too.
    node1.query("CREATE TABLE pg_repl.pg_alias ENGINE = Alias('pg_repl', 'pg')")
    # So does a materialized view whose inner table is PostgreSQL.
    node1.query("CREATE TABLE pg_repl.mv_src (id Int32, value String) ENGINE = Null")
    node1.query(
        f"CREATE MATERIALIZED VIEW pg_repl.pg_mv "
        f"ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_delete_repl', 'postgres', '{pg_pass}') "
        f"AS SELECT id, value FROM pg_repl.mv_src"
    )
    node2.query("SYSTEM SYNC DATABASE REPLICA pg_repl")
    tables = node2.query("SHOW TABLES FROM pg_repl")
    assert "pg_alias" in tables and "pg_mv" in tables

    # Lightweight DELETE and the ALTER mutation form, both issued on node1,
    # on the table and through the alias.
    node1.query("DELETE FROM pg_repl.pg WHERE id = 1")
    node1.query("ALTER TABLE pg_repl.pg DELETE WHERE id = 2")
    node1.query("DELETE FROM pg_repl.pg_alias WHERE id = 3")
    node1.query("ALTER TABLE pg_repl.pg_alias DELETE WHERE id = 4")
    node1.query("ALTER TABLE pg_repl.pg_mv DELETE WHERE id = 5")

    # Drain node2's DDL log: had either mutation been replicated it would be executed by now (FIFO log).
    node2.query("SYSTEM SYNC DATABASE REPLICA pg_repl")

    # Each row was deleted exactly once on the shared remote.
    cursor.execute("SELECT id FROM test_delete_repl ORDER BY id")
    assert cursor.fetchall() == [(0,), (6,), (7,), (8,), (9,)]

    # node1 ran every remote statement and node2 none: not replicated.
    for row_id in range(1, 6):
        assert node1.contains_in_log(
            f'Query: DELETE FROM \\"test_delete_repl\\" WHERE \\"id\\" = {row_id}'
        )
    assert not node2.contains_in_log('Query: DELETE FROM \\"test_delete_repl\\"')

    node1.query("DROP DATABASE pg_repl SYNC")
    node2.query("DROP DATABASE pg_repl SYNC")
    cursor.execute("DROP TABLE test_delete_repl")


def test_postgres_bytea(started_cluster):
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_bytea, test_bytea_copy")
    cursor.execute("DROP DOMAIN IF EXISTS bytea_domain")
    cursor.execute("CREATE DOMAIN bytea_domain AS bytea")
    for name in ("test_bytea", "test_bytea_copy"):
        cursor.execute(
            f"CREATE TABLE {name} (id integer NOT NULL, t text, b bytea, d bytea_domain, f bytea NOT NULL, a bytea[] NOT NULL)"
        )
    cursor.execute(
        r"""INSERT INTO test_bytea VALUES
        (1, '\xdeadbeef', '\xdeadbeef', '\x005c', '\x00ff', ARRAY['\xdeadbeef', '\x22', NULL]::bytea[]),
        (2, 'abc', 'abc', '', '\x6162', ARRAY['\x']::bytea[]),
        (3, NULL, NULL, NULL, '\x0000', ARRAY['\x5c']::bytea[])"""
    )

    def func(table, user="postgres"):
        return f"postgresql('postgres1:5432', 'postgres', '{table}', '{user}', '{pg_pass}')"

    select = "SELECT id, t, hex(b), hex(d), hex(f), arrayMap(x -> hex(x), a) FROM {} ORDER BY id"
    expected = (
        "1\t\\\\xdeadbeef\tDEADBEEF\t005C\t00FF\t['DEADBEEF','22',NULL]\n"
        "2\tabc\t616263\t\t6162\t['']\n"
        "3\t\\N\t\\N\t\\N\t0000\t['5C']\n"
    )

    columns = "id Int32, t Nullable(String), b Nullable(String), d Nullable(String), f FixedString(2), a Array(Nullable(String))"
    for name in ("test_bytea", "test_bytea_copy"):
        node1.query(
            f"CREATE TABLE test.{name} ({columns}) ENGINE = PostgreSQL('postgres1:5432', 'postgres', '{name}', 'postgres', '{pg_pass}')"
        )
    assert node1.query(select.format("test.test_bytea")) == expected

    # A query passed to PostgreSQL as is.
    assert (
        node1.query(
            f"SELECT hex(x) FROM postgresql('postgres1:5432', 'postgres', query('SELECT b AS x FROM test_bytea WHERE id = 1'), 'postgres', '{pg_pass}')"
        )
        == "DEADBEEF\n"
    )

    # The bytes that are read can be written back.
    node1.query("INSERT INTO test.test_bytea_copy SELECT * FROM test.test_bytea")
    assert node1.query(select.format("test.test_bytea_copy")) == expected
    cursor.execute("SELECT count(*) FROM (SELECT * FROM test_bytea EXCEPT SELECT * FROM test_bytea_copy) AS t")
    assert cursor.fetchall() == [(0,)]

    # The other way to insert, with prepared statements.
    cursor.execute("CREATE UNIQUE INDEX ON test_bytea_copy (id)")
    node1.query(
        f"""INSERT INTO FUNCTION postgresql('postgres1:5432', 'postgres', 'test_bytea_copy', 'postgres', '{pg_pass}', '', 'ON CONFLICT DO NOTHING')
        (id, b, f, a) VALUES (4, unhex('00FE5C'), unhex('FF00'), [unhex('FE')])"""
    )
    cursor.execute("SELECT encode(b, 'hex'), encode(f, 'hex'), encode(a[1], 'hex') FROM test_bytea_copy WHERE id = 4")
    assert cursor.fetchall() == [("00fe5c", "ff00", "fe")]

    # A condition on a `bytea` column is not pushed down, the others are.
    table = "test.test_bytea"
    assert node1.query(f"SELECT id FROM {table} WHERE b = unhex('DEADBEEF')") == "1\n"
    assert node1.query(f"SELECT id FROM {table} WHERE id < 3 AND b != unhex('DEADBEEF')") == "2\n"
    assert node1.query(f"SELECT id FROM {table} WHERE b = unhex('DEADBEEF') OR id = 3 ORDER BY id") == "1\n3\n"
    assert node1.query(f"SELECT id FROM {table} WHERE b = 'abc' LIMIT 1") == "2\n"
    assert node1.query(f"SELECT id FROM {table} WHERE t = 'abc' SETTINGS external_table_strict_query = 1") == "2\n"
    assert "INCORRECT_QUERY" in node1.query_and_get_error(
        f"SELECT id FROM {table} WHERE b = 'abc' SETTINGS external_table_strict_query = 1"
    )

    # The result does not depend on the text format that is configured in PostgreSQL.
    # A user that can only insert is able to insert.
    cursor.execute("DROP ROLE IF EXISTS bytea_user")
    cursor.execute(f"CREATE ROLE bytea_user LOGIN PASSWORD '{pg_pass}'")
    cursor.execute("ALTER ROLE bytea_user SET bytea_output = 'escape'")
    cursor.execute("GRANT SELECT ON test_bytea TO bytea_user")
    cursor.execute("GRANT INSERT ON test_bytea_copy TO bytea_user")
    assert (
        node1.query(f"SELECT id, hex(b), hex(d) FROM {func('test_bytea', 'bytea_user')} ORDER BY id")
        == "1\tDEADBEEF\t005C\n2\t616263\t\n3\t\\N\t\\N\n"
    )
    node1.query(
        """INSERT INTO test.test_bytea_copy (id, b, f, a)
        SELECT 5, 'x', 'yz', [] SETTINGS postgresql_decode_bytea = 1"""
    )
    node1.query(
        f"""CREATE TABLE test.insert_only (id Int32, b String, f String, a Array(String))
        ENGINE = PostgreSQL('postgres1:5432', 'postgres', 'test_bytea_copy', 'bytea_user', '{pg_pass}')"""
    )
    node1.query("INSERT INTO test.insert_only VALUES (6, unhex('C0'), unhex('C1'), [])")
    cursor.execute("SELECT encode(b, 'hex') FROM test_bytea_copy WHERE id = 6")
    assert cursor.fetchall() == [("c0",)]

    # The text form, as before the setting was added.
    settings = {"postgresql_decode_bytea": 0}
    assert (
        node1.query(f"SELECT b, a FROM {func('test_bytea')} WHERE b = '\\\\xdeadbeef'", settings=settings)
        == "\\\\xdeadbeef\t['\\\\xdeadbeef','\\\\x22','']\n"
    )
    node1.query("INSERT INTO test.insert_only VALUES (7, '\\\\xc0', 'a', [])", settings=settings)
    cursor.execute("SELECT encode(b, 'hex') FROM test_bytea_copy WHERE id = 7")
    assert cursor.fetchall() == [("c0",)]

    cursor.execute("DROP TABLE test_bytea, test_bytea_copy")
    cursor.execute("DROP DOMAIN bytea_domain")
    cursor.execute("DROP ROLE bytea_user")


def test_postgres_bytea_array_domain_copy(started_cluster):
    # A domain over `bytea[]` is inferred as `Nullable(String)`, so it is copied in its text form, not as a scalar `bytea`.
    cursor = started_cluster.postgres_conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS test_bytea_array_src, test_bytea_array_dst")
    cursor.execute("DROP DOMAIN IF EXISTS bytea_array_domain")
    cursor.execute("CREATE DOMAIN bytea_array_domain AS bytea[]")
    cursor.execute("CREATE TABLE test_bytea_array_src (a bytea_array_domain)")
    cursor.execute("CREATE TABLE test_bytea_array_dst (a bytea_array_domain)")
    cursor.execute("INSERT INTO test_bytea_array_src VALUES (ARRAY[decode('deadbeef', 'hex')])")

    def func(table):
        return f"postgresql('postgres1:5432', 'postgres', '{table}', 'postgres', '{pg_pass}')"

    node1.query(f"INSERT INTO FUNCTION {func('test_bytea_array_dst')} SELECT * FROM {func('test_bytea_array_src')}")
    cursor.execute("SELECT encode(a[1], 'hex') FROM test_bytea_array_dst")
    assert cursor.fetchall() == [("deadbeef",)]

    cursor.execute("DROP TABLE test_bytea_array_src, test_bytea_array_dst")
    cursor.execute("DROP DOMAIN bytea_array_domain")


if __name__ == "__main__":
    cluster.start()
    input("Cluster created, press any key to destroy...")
    cluster.shutdown()
