import os
import shlex
import time
import uuid
from contextlib import contextmanager

## sudo -H pip install PyMySQL
import pymysql.cursors
import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import mysql_pass
from helpers.test_tools import assert_eq_with_retry

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)

node1 = cluster.add_instance(
    "node1",
    main_configs=[
        "configs/remote_servers.xml",
        "configs/named_collections.xml",
        "certs/ca.pem",
        "certs/client-key.pem",
        "certs/client-key-encrypted.pem",
        "certs/client-cert.pem",
    ],
    user_configs=["configs/users.xml"],
    with_mysql8=True,
)
node2 = cluster.add_instance(
    "node2", main_configs=["configs/remote_servers.xml"], with_mysql_cluster=True
)
node3 = cluster.add_instance(
    "node3",
    main_configs=["configs/remote_servers.xml"],
    user_configs=["configs/users.xml"],
    with_mysql8=True,
)

create_table_sql_template = """
    CREATE TABLE `clickhouse`.`{}` (
    `id` int(11) NOT NULL,
    `name` varchar(50) NOT NULL,
    `age` int  NOT NULL default 0,
    `money` int NOT NULL default 0,
    `source` enum('IP','URL') DEFAULT 'IP',
    PRIMARY KEY (`id`)) ENGINE=InnoDB;
    """

drop_table_sql_template = """
    DROP TABLE IF EXISTS `clickhouse`.`{}`;
    """


def get_mysql_conn(started_cluster, host):
    conn = pymysql.connect(
        user="root", password=mysql_pass, host=host, port=started_cluster.mysql8_port
    )
    return conn


def create_mysql_table(conn, tableName):
    with conn.cursor() as cursor:
        cursor.execute(create_table_sql_template.format(tableName))


def drop_mysql_table(conn, tableName):
    with conn.cursor() as cursor:
        cursor.execute(drop_table_sql_template.format(tableName))


def create_mysql_db(conn, name):
    with conn.cursor() as cursor:
        cursor.execute("DROP DATABASE IF EXISTS {}".format(name))
        cursor.execute("CREATE DATABASE {} DEFAULT CHARACTER SET 'utf8'".format(name))


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()

        conn = get_mysql_conn(cluster, cluster.mysql8_ip)
        create_mysql_db(conn, "clickhouse")

        ## create mysql db and table
        conn1 = get_mysql_conn(cluster, cluster.mysql2_ip)
        create_mysql_db(conn1, "clickhouse")
        yield cluster

    finally:
        cluster.shutdown()


def test_many_connections(started_cluster):
    table_name = "test_many_connections"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node1.query(
        f"""
CREATE TABLE {table_name}(id UInt32, name String, age UInt32, money UInt32) ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}');
"""
    )

    node1.query(
        "INSERT INTO {} (id, name) SELECT number, concat('name_', toString(number)) from numbers(10) ".format(
            table_name
        )
    )

    query = "SELECT count() FROM ("
    for i in range(24):
        query += "SELECT id FROM {t} UNION ALL "
    query += "SELECT id FROM {t})"

    assert node1.query(query.format(t=table_name)) == "250\n"
    drop_mysql_table(conn, table_name)
    conn.close()


def test_limit_pushdown_case_insensitive_collation(started_cluster):
    table_name = "test_limit_pushdown_ci_collation"
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)
    with conn.cursor() as cursor:
        cursor.execute(
            f"INSERT INTO `clickhouse`.`{table_name}` (id, name) VALUES (1, 'ABC'), (2, 'Abc'), (3, 'abc'), (4, 'abc')"
        )
    conn.commit()

    table_function = f"mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"

    # MySQL compares `name` with a case-insensitive collation by default, so it also returns 'ABC'
    # and 'Abc' for the pushed-down filter; ClickHouse drops them when it applies the filter itself.
    # A `LIMIT` pushed down along with the filter would be used up by those rows.
    assert (
        node1.query(f"SELECT id FROM {table_function} WHERE name = 'abc' ORDER BY id")
        == "3\n4\n"
    )
    assert (
        node1.query(
            f"SELECT count() FROM (SELECT id FROM {table_function} WHERE name = 'abc' LIMIT 2)"
        )
        == "2\n"
    )
    assert (
        node1.query(
            f"SELECT count() FROM (SELECT id FROM {table_function} WHERE name IN ('abc', 'xyz') LIMIT 2)"
        )
        == "2\n"
    )

    drop_mysql_table(conn, table_name)
    conn.close()


def test_insert_select(started_cluster):
    table_name = "test_insert_select"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node1.query(
        f"""
CREATE TABLE {table_name}(id UInt32, name String, age UInt32, money UInt32) ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}');
"""
    )
    node1.query(
        "INSERT INTO {}(id, name, money) select number, concat('name_', toString(number)), 3 from numbers(10000) ".format(
            table_name
        )
    )
    assert node1.query("SELECT count() FROM {}".format(table_name)).rstrip() == "10000"
    assert (
        node1.query("SELECT sum(money) FROM {}".format(table_name)).rstrip() == "30000"
    )
    conn.close()


def test_replace_select(started_cluster):
    table_name = "test_replace_select"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node1.query(
        f"""
CREATE TABLE {table_name}(id UInt32, name String, age UInt32, money UInt32) ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}', 1);
"""
    )
    node1.query(
        "INSERT INTO {}(id, name, money) select number, concat('name_', toString(number)), 3 from numbers(10000) ".format(
            table_name
        )
    )
    node1.query(
        "INSERT INTO {}(id, name, money) select number, concat('name_', toString(number)), 3 from numbers(10000) ".format(
            table_name
        )
    )
    assert node1.query("SELECT count() FROM {}".format(table_name)).rstrip() == "10000"
    assert (
        node1.query("SELECT sum(money) FROM {}".format(table_name)).rstrip() == "30000"
    )
    conn.close()


@pytest.mark.parametrize(
    "replace_query, expected_replace",
    [("true", True), ("false", False), ("1", True), ("0", False)],
)
@pytest.mark.parametrize("mode", ["positional", "stored", "override"])
def test_replace_query_literals(started_cluster, replace_query, expected_replace, mode):
    table_name = f"test_replace_query_{replace_query}_{mode}"
    collection_name = f"{table_name}_collection"
    node1.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
    node1.query(f"DROP NAMED COLLECTION IF EXISTS {collection_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    try:
        drop_mysql_table(conn, table_name)
        create_mysql_table(conn, table_name)

        if mode == "positional":
            args = f"'mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}', {replace_query}"
        else:
            # Use the opposite value in the collection when testing an override.
            stored_replace_query = (
                int(not expected_replace) if mode == "override" else replace_query
            )
            node1.query(
                f"""
                CREATE NAMED COLLECTION {collection_name} AS
                    host = 'mysql80', port = 3306, database = 'clickhouse',
                    table = '{table_name}', user = 'root', password = '{mysql_pass}',
                    replace_query = {stored_replace_query} OVERRIDABLE
                """
            )
            args = collection_name
            if mode == "override":
                args += f", replace_query = {replace_query}"

        node1.query(
            f"""
            CREATE TABLE {table_name} (id UInt32, name String, age UInt32, money UInt32)
            ENGINE = MySQL({args})
            """
        )
        node1.query(f"INSERT INTO {table_name} (id, name) VALUES (1, 'original')")
        duplicate = f"INSERT INTO {table_name} (id, name) VALUES (1, 'replacement')"
        if expected_replace:
            node1.query(duplicate)
            expected_name = "replacement"
        else:
            assert "Duplicate entry '1'" in node1.query_and_get_error(duplicate)
            expected_name = "original"

        assert node1.query(f"SELECT name FROM {table_name}") == f"{expected_name}\n"
        assert node1.query(f"SELECT name FROM mysql({args})") == f"{expected_name}\n"
    finally:
        node1.query(f"DROP TABLE IF EXISTS {table_name} SYNC")
        node1.query(f"DROP NAMED COLLECTION IF EXISTS {collection_name}")
        drop_mysql_table(conn, table_name)
        conn.close()


def test_insert_on_duplicate_select(started_cluster):
    table_name = "test_insert_on_duplicate_select"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node1.query(
        f"""
CREATE TABLE {table_name}(id UInt32, name String, age UInt32, money UInt32) ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}', 0, 'update money = money + values(money)');
"""
    )
    node1.query(
        "INSERT INTO {}(id, name, money) select number, concat('name_', toString(number)), 3 from numbers(10000) ".format(
            table_name
        )
    )
    node1.query(
        "INSERT INTO {}(id, name, money) select number, concat('name_', toString(number)), 3 from numbers(10000) ".format(
            table_name
        )
    )
    assert node1.query("SELECT count() FROM {}".format(table_name)).rstrip() == "10000"
    assert (
        node1.query("SELECT sum(money) FROM {}".format(table_name)).rstrip() == "60000"
    )
    conn.close()


def test_where(started_cluster):
    table_name = "test_where"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)
    node1.query(
        f"""
CREATE TABLE {table_name}(id UInt32, name String, age UInt32, money UInt32) ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}');
"""
    )
    node1.query(
        "INSERT INTO {}(id, name, money) select number, concat('name_', toString(number)), 3 from numbers(10000) ".format(
            table_name
        )
    )
    assert (
        node1.query(
            "SELECT count() FROM {} WHERE name LIKE '%name_%'".format(table_name)
        ).rstrip()
        == "10000"
    )
    assert (
        node1.query(
            "SELECT count() FROM {} WHERE name NOT LIKE '%tmp_%'".format(table_name)
        ).rstrip()
        == "10000"
    )
    assert (
        node1.query(
            "SELECT count() FROM {} WHERE money IN (1, 2, 3)".format(table_name)
        ).rstrip()
        == "10000"
    )
    assert (
        node1.query(
            "SELECT count() FROM {} WHERE money IN (1, 2, 4, 5, 6)".format(table_name)
        ).rstrip()
        == "0"
    )
    assert (
        node1.query(
            "SELECT count() FROM {} WHERE money NOT IN (1, 2, 4, 5, 6)".format(
                table_name
            )
        ).rstrip()
        == "10000"
    )
    assert (
        node1.query(
            "SELECT count() FROM {} WHERE name LIKE concat('name_', toString(1))".format(
                table_name
            )
        ).rstrip()
        == "1"
    )
    conn.close()


def test_limit_pushdown(started_cluster):
    table_name = "test_limit_pushdown"
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query(
        f"CREATE TABLE {table_name} (id UInt32, name String) ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    )
    node1.query(
        f"INSERT INTO {table_name} SELECT number + 1, toString(number) FROM numbers(100)"
    )

    def run(query, **settings):
        """Return the query result and the queries that `StorageMySQL` sent to MySQL for it."""
        query_id = uuid.uuid4().hex
        result = node1.query(query, settings=settings, query_id=query_id)
        node1.query("SYSTEM FLUSH LOGS text_log")
        # The default profile's `max_block_size = 2` would read the whole log in two-row blocks.
        sent = node1.query(
            "SELECT message FROM system.text_log "
            f"WHERE query_id = '{query_id}' AND message LIKE 'Query: SELECT%' ORDER BY event_time_microseconds",
            settings={"max_block_size": 65536},
        )
        return result.strip(), sent.strip().splitlines()

    # A plain LIMIT is sent to MySQL. The OFFSET is applied locally, so the rows it skips are read remotely as well.
    result, queries = run(f"SELECT count() FROM (SELECT id FROM {table_name} LIMIT 5)")
    assert result == "5"
    assert len(queries) == 1 and queries[0].endswith("LIMIT 5")

    result, queries = run(
        f"SELECT count() FROM (SELECT id FROM {table_name} LIMIT 5 OFFSET 3)"
    )
    assert result == "5"
    assert len(queries) == 1 and queries[0].endswith("LIMIT 8")

    # `SHUFFLE` samples from all rows, so its LIMIT must stay local. InnoDB returns the rows in primary key order,
    # so a sample of the first 10 rows would have `max(id) = 10`.
    result, queries = run(
        f"SELECT count(), max(id) > 10 FROM (SELECT id FROM {table_name} SHUFFLE LIMIT 10)"
    )
    assert result == "10\t1"
    assert len(queries) == 1 and "LIMIT" not in queries[0]

    result, queries = run(
        f"SELECT count() FROM (SELECT id FROM {table_name} SHUFFLE LIMIT 5 OFFSET 3)"
    )
    assert result == "5"
    assert len(queries) == 1 and "LIMIT" not in queries[0]

    node1.query(f"DROP TABLE {table_name}")
    drop_mysql_table(conn, table_name)
    conn.close()


def test_table_function(started_cluster):
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, "table_function")
    create_mysql_table(conn, "table_function")
    table_function = (
        f"mysql('mysql80:3306', 'clickhouse', '{{}}', 'root', '{mysql_pass}')".format(
            "table_function"
        )
    )
    assert node1.query("SELECT count() FROM {}".format(table_function)).rstrip() == "0"
    node1.query(
        "INSERT INTO {} (id, name, money) select number, concat('name_', toString(number)), 3 from numbers(10000)".format(
            "TABLE FUNCTION " + table_function
        )
    )
    assert (
        node1.query("SELECT count() FROM {}".format(table_function)).rstrip() == "10000"
    )
    assert (
        node1.query(
            "SELECT sum(c) FROM ("
            "SELECT count() as c FROM {} WHERE id % 3 == 0"
            " UNION ALL SELECT count() as c FROM {} WHERE id % 3 == 1"
            " UNION ALL SELECT count() as c FROM {} WHERE id % 3 == 2)".format(
                table_function, table_function, table_function
            )
        ).rstrip()
        == "10000"
    )
    assert (
        node1.query("SELECT sum(`money`) FROM {}".format(table_function)).rstrip()
        == "30000"
    )
    node1.query(
        "INSERT INTO {} (id, name, age, money) SELECT id + 100000, name, age, money FROM {}".format(
            "TABLE FUNCTION " + table_function, table_function
        )
    )
    assert (
        node1.query("SELECT sum(`money`) FROM {}".format(table_function)).rstrip()
        == "60000"
    )
    conn.close()


def test_schema_inference(started_cluster):
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, "inference_table")

    with conn.cursor() as cursor:
        cursor.execute(
            "CREATE TABLE clickhouse.inference_table (id INT PRIMARY KEY, data BINARY(16) NOT NULL)"
        )

    parameters = f"'mysql80:3306', 'clickhouse', 'inference_table', 'root', '{mysql_pass}'"

    node1.query(
        f"CREATE TABLE mysql_schema_inference_engine ENGINE=MySQL({parameters})"
    )
    node1.query(f"CREATE TABLE mysql_schema_inference_function AS mysql({parameters})")

    expected = "id\tInt32\t\t\t\t\t\ndata\tFixedString(16)\t\t\t\t\t\n"
    assert node1.query("DESCRIBE TABLE mysql_schema_inference_engine") == expected
    assert node1.query("DESCRIBE TABLE mysql_schema_inference_function") == expected

    node1.query("DROP TABLE mysql_schema_inference_engine")
    node1.query("DROP TABLE mysql_schema_inference_function")

    drop_mysql_table(conn, "inference_table")


def test_binary_type(started_cluster):
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, "binary_type")

    with conn.cursor() as cursor:
        cursor.execute(
            "CREATE TABLE clickhouse.binary_type (id INT PRIMARY KEY, data BINARY(16) NOT NULL)"
        )
    table_function = (
        f"mysql('mysql80:3306', 'clickhouse', '{{}}', 'root', '{mysql_pass}')".format(
            "binary_type"
        )
    )
    node1.query(
        "INSERT INTO {} VALUES (42, 'clickhouse')".format(
            "TABLE FUNCTION " + table_function
        )
    )
    assert (
        node1.query("SELECT * FROM {}".format(table_function))
        == "42\tclickhouse\\0\\0\\0\\0\\0\\0\n"
    )
    drop_mysql_table(conn, "binary_type")


def test_form_feed(started_cluster):
    # MySQL has no `\f` escape sequence: it reads `\f` as the letter `f`, so a form feed (0x0C) has to
    # be sent as is, both in the inserted values and in a filter that is pushed down.
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, "form_feed")

    with conn.cursor() as cursor:
        cursor.execute(
            "CREATE TABLE clickhouse.form_feed (id INT PRIMARY KEY, b BINARY(16) NOT NULL, s VARCHAR(16) NOT NULL)"
        )
    table_function = (
        f"mysql('mysql80:3306', 'clickhouse', 'form_feed', 'root', '{mysql_pass}')"
    )
    # The ninth byte of this UUID is 0x0C.
    uuid = "UUIDStringToNum('3c6f395f-c759-450c-8f18-0de417be064f')"
    node1.query(
        f"INSERT INTO TABLE FUNCTION {table_function} VALUES (1, {uuid}, 'a\\fb'), (2, {uuid}, 'afb')"
    )

    with conn.cursor() as cursor:
        cursor.execute("SELECT id, HEX(b), HEX(s) FROM clickhouse.form_feed ORDER BY id")
        assert cursor.fetchall() == (
            (1, "3C6F395FC759450C8F180DE417BE064F", "610C62"),
            (2, "3C6F395FC759450C8F180DE417BE064F", "616662"),
        )

    assert (
        node1.query(f"SELECT id FROM {table_function} WHERE b = {uuid} ORDER BY id")
        == "1\n2\n"
    )
    assert node1.query(f"SELECT id FROM {table_function} WHERE s = 'a\\fb'") == "1\n"
    assert (
        node1.query(f"SELECT id FROM {table_function} WHERE s IN ('a\\fb', 'x')")
        == "1\n"
    )
    drop_mysql_table(conn, "form_feed")


def test_enum_type(started_cluster):
    table_name = "test_enum_type"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)
    node1.query(
        f"""
CREATE TABLE {table_name}(id UInt32, name String, age UInt32, money UInt32, source Enum8('IP' = 1, 'URL' = 2)) ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}', 1);
"""
    )
    node1.query(
        "INSERT INTO {} (id, name, age, money, source) VALUES (1, 'name', 0, 0, 'URL')".format(
            table_name
        )
    )
    assert (
        node1.query("SELECT source FROM {} LIMIT 1".format(table_name)).rstrip()
        == "URL"
    )
    conn.close()


def test_external_settings(started_cluster):
    table_name = "test_external_settings"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    conn = get_mysql_conn(started_cluster, started_cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node3.query(f"DROP TABLE IF EXISTS {table_name}")
    node3.query(
        f"""
CREATE TABLE {table_name}(id UInt32, name String, age UInt32, money UInt32) ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}');
"""
    )
    node3.query(
        "INSERT INTO {}(id, name, money) select number, concat('name_', toString(number)), 3 from numbers(100) ".format(
            table_name
        )
    )
    assert node3.query("SELECT count() FROM {}".format(table_name)).rstrip() == "100"
    assert node3.query("SELECT sum(money) FROM {}".format(table_name)).rstrip() == "300"
    node3.query(
        "select value from system.settings where name = 'max_block_size' FORMAT TSV"
    ) == "2\n"
    node3.query(
        "select value from system.settings where name = 'external_storage_max_read_rows' FORMAT TSV"
    ) == "0\n"
    assert (
        node3.query(
            "SELECT COUNT(DISTINCT blockNumber()) FROM {} FORMAT TSV".format(table_name)
        )
        == "50\n"
    )
    conn.close()


def test_settings_connection_wait_timeout(started_cluster):
    table_name = "test_settings_connection_wait_timeout"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    wait_timeout = 2
    # The holder query below reads one row per block and sleeps a second on each block, so this
    # row count is how many seconds it keeps the pool's single connection checked out.
    holder_rows = 60

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node1.query(
        f"""
        CREATE TABLE {table_name}
        (
            id UInt32,
            name String,
            age UInt32,
            money UInt32
        )
        ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')
        SETTINGS connection_wait_timeout={wait_timeout}, connection_pool_size=1
        """
    )

    node1.query(
        "INSERT INTO {} (id, name) SELECT number, concat('name_', toString(number)) from numbers({}) ".format(
            table_name, holder_rows
        )
    )

    holder_query_id = f"{table_name}_holder"
    holder = node1.get_query_request(
        f"SELECT 1, sleepEachRow(1) FROM {table_name} SETTINGS max_threads=1, max_block_size=1",
        query_id=holder_query_id,
    )
    try:
        # A non-zero `read_rows` means the MySQL source has already returned a row, so it has taken
        # the pool's single connection and keeps it for the rest of the read.
        assert_eq_with_retry(
            node1,
            f"SELECT read_rows > 0 FROM system.processes WHERE query_id = '{holder_query_id}'",
            "1",
            retry_count=60,
        )

        started = time.time()
        with pytest.raises(
            QueryRuntimeException,
            match=r"Exception: mysqlxx::Pool is full \(connection_wait_timeout is exceeded\)",
        ):
            node1.query(f"SELECT 2 FROM {table_name} SETTINGS max_threads=1")
        ended = time.time()
        assert (ended - started) >= wait_timeout
    finally:
        node1.query(f"KILL QUERY WHERE query_id = '{holder_query_id}' SYNC")
        _, holder_error = holder.get_answer_and_error()

    # Cancelled rather than finished: the holder still owned the connection while the query above
    # was waiting for it.
    assert "Query was cancelled" in holder_error

    drop_mysql_table(conn, table_name)
    conn.close()


def test_predefined_connection_configuration(started_cluster):
    conn = get_mysql_conn(started_cluster, started_cluster.mysql8_ip)
    table_name = "test_table"
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node1.query(
        """
        DROP TABLE IF EXISTS test_table;
        CREATE TABLE test_table (id UInt32, name String, age UInt32, money UInt32)
        ENGINE MySQL(mysql1);
    """
    )
    node1.query(
        "INSERT INTO test_table (id, name, money) select number, toString(number), number from numbers(100)"
    )
    assert node1.query("SELECT count() FROM test_table").rstrip() == "100"

    node1.query(
        """
        DROP TABLE IF EXISTS test_table;
        CREATE TABLE test_table (id UInt32, name String, age UInt32, money UInt32)
        ENGINE MySQL(mysql1, replace_query=1);
    """
    )
    node1.query(
        "INSERT INTO test_table (id, name, money) select number, toString(number), number from numbers(100)"
    )
    node1.query(
        "INSERT INTO test_table (id, name, money) select number, toString(number), number from numbers(100)"
    )
    assert node1.query("SELECT count() FROM test_table").rstrip() == "100"

    node1.query_and_get_error(
        """
        DROP TABLE IF EXISTS test_table;
        CREATE TABLE test_table (id UInt32, name String, age UInt32, money UInt32)
        ENGINE MySQL(mysql1, query=1);
    """
    )
    node1.query_and_get_error(
        """
        DROP TABLE IF EXISTS test_table;
        CREATE TABLE test_table (id UInt32, name String, age UInt32, money UInt32)
        ENGINE MySQL(mysql1, replace_query=1, on_duplicate_clause='kek');
    """
    )
    node1.query_and_get_error(
        """
        DROP TABLE IF EXISTS test_table;
        CREATE TABLE test_table (id UInt32, name String, age UInt32, money UInt32)
        ENGINE MySQL(fff);
    """
    )
    node1.query_and_get_error(
        """
        DROP TABLE IF EXISTS test_table;
        CREATE TABLE test_table (id UInt32, name String, age UInt32, money UInt32)
        ENGINE MySQL(mysql2);
    """
    )

    node1.query(
        """
        DROP TABLE IF EXISTS test_table;
        CREATE TABLE test_table (id UInt32, name String, age UInt32, money UInt32)
        ENGINE MySQL(mysql3, port=3306);
    """
    )
    assert node1.query("SELECT count() FROM test_table").rstrip() == "100"

    assert "Connection pool cannot have zero size" in node1.query_and_get_error(
        "SELECT count() FROM mysql(mysql1, `table`='test_table', connection_pool_size=0)"
    )
    assert "Connection pool cannot have zero size" in node1.query_and_get_error(
        "SELECT count() FROM mysql(mysql4)"
    )
    assert (
        int(node1.query("SELECT count() FROM mysql(mysql4, connection_pool_size=1)"))
        == 100
    )


# Regression for (k, v) IN ((k, v))
def test_mysql_in(started_cluster):
    table_name = "test_mysql_in"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node1.query(
        f"""
        CREATE TABLE {table_name}
        (
            id UInt32,
            name String,
            age UInt32,
            money UInt32
        )
        ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')
        """
    )

    node1.query(
        "INSERT INTO {} (id, name) SELECT number, concat('name_', toString(number)) from numbers(10) ".format(
            table_name
        )
    )
    node1.query("SELECT * FROM {} WHERE (id) IN (1)".format(table_name))
    node1.query("SELECT * FROM {} WHERE (id) IN (1, 2)".format(table_name))
    node1.query(
        "SELECT * FROM {} WHERE (id, name) IN ((1, 'name_1'))".format(table_name)
    )
    node1.query(
        "SELECT * FROM {} WHERE (id, name) IN ((1, 'name_1'),(1, 'name_1'))".format(
            table_name
        )
    )

    drop_mysql_table(conn, table_name)
    conn.close()


def test_mysql_null(started_cluster):
    table_name = "test_mysql_in"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    with conn.cursor() as cursor:
        cursor.execute(
            """
            CREATE TABLE `clickhouse`.`{}` (
            `id` int(11) NOT NULL,
            `money` int NULL default NULL,
            PRIMARY KEY (`id`)) ENGINE=InnoDB;
        """.format(
                table_name
            )
        )

    node1.query(
        f"""
        CREATE TABLE {table_name}
        (
            id UInt32,
            money Nullable(UInt32)
        )
        ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')
        """
    )

    node1.query(
        "INSERT INTO {} (id, money) SELECT number, if(number%2, NULL, 1) from numbers(10) ".format(
            table_name
        )
    )

    assert (
        int(
            node1.query(
                "SELECT count() FROM {} WHERE money IS NULL SETTINGS external_table_strict_query=1".format(
                    table_name
                )
            )
        )
        == 5
    )
    assert (
        int(
            node1.query(
                "SELECT count() FROM {} WHERE money IS NOT NULL SETTINGS external_table_strict_query=1".format(
                    table_name
                )
            )
        )
        == 5
    )

    drop_mysql_table(conn, table_name)
    conn.close()


def test_mysql_not_in_null(started_cluster):
    table_name = "test_mysql_not_in_null"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    with conn.cursor() as cursor:
        cursor.execute(
            f"""
            CREATE TABLE `clickhouse`.`{table_name}` (
            `id` int(11) NOT NULL,
            `money` int NULL default NULL,
            `price` decimal(10, 2) NULL default NULL,
            PRIMARY KEY (`id`)) ENGINE=InnoDB;
            """
        )

    node1.query(
        f"""
        CREATE TABLE {table_name}
        (
            id UInt32,
            money Nullable(UInt32),
            price Nullable(Decimal(10, 2))
        )
        ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')
        """
    )

    money = "[1, 2, NULL][number % 3 + 1]"
    price = "CAST([1.5, 2.5, NULL][number % 3 + 1] AS Nullable(Decimal(10, 2)))"
    node1.query(
        f"INSERT INTO {table_name} (id, money, price) SELECT number, {money}, {price} FROM numbers(9)"
    )

    # ClickHouse ignores a `NULL` member of an `IN` set, while MySQL applies the three-valued logic,
    # so the set must reach MySQL without it. A `Decimal` set is written as `tuple(...)`, not as a literal.
    # Likewise a row value with a `NULL` element is not a member of the set.
    for predicate, expected in [
        ("money NOT IN (1, NULL)", 3),
        ("NOT (money IN (1, NULL))", 3),
        ("money IN (1, NULL)", 3),
        ("money NOT IN (NULL)", 6),
        ("price NOT IN (toDecimal64(1.5, 2), NULL)", 3),
        ("price IN (toDecimal64(1.5, 2), NULL)", 3),
        ("(money, id) NOT IN ((1, 0), (1, 5))", 8),
        ("NOT ((money, id) IN ((1, 0), (1, 5)))", 8),
        ("(money, id) IN ((1, 0), (1, 5))", 1),
    ]:
        local = node1.query(
            f"SELECT countIf({predicate}) FROM (SELECT number AS id, {money} AS money, {price} AS price FROM numbers(9))"
        )
        remote = node1.query(f"SELECT count() FROM {table_name} WHERE {predicate}")
        assert int(local) == expected, predicate
        assert int(remote) == expected, predicate

    for predicate in [
        "money NOT IN (1, NULL)",
        "price NOT IN (toDecimal64(1.5, 2), NULL)",
        "price IN (toDecimal64(1.5, 2), NULL)",
    ]:
        remote = node1.query(
            f"SELECT count() FROM {table_name} WHERE {predicate} SETTINGS external_table_strict_query = 1"
        )
        assert int(remote) == 3, predicate

    remote = node1.query(
        f"SELECT count() FROM {table_name} WHERE (money, id) NOT IN ((1, 0), (1, 5)) SETTINGS external_table_strict_query = 1"
    )
    assert int(remote) == 8

    node1.query(f"DROP TABLE {table_name}")
    drop_mysql_table(conn, table_name)
    conn.close()


def test_settings(started_cluster):
    table_name = "test_settings"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    wait_timeout = 123
    rw_timeout = 10123001
    connect_timeout = 10123002
    connection_pool_size = 1

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node1.query(
        f"""
        CREATE TABLE {table_name}
        (
            id UInt32,
            name String,
            age UInt32,
            money UInt32
        )
        ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')
        SETTINGS connection_wait_timeout={wait_timeout}, connect_timeout={connect_timeout}, read_write_timeout={rw_timeout}, connection_pool_size={connection_pool_size}
        """
    )

    node1.query(f"SELECT * FROM {table_name}")
    assert node1.contains_in_log(
        f"with settings: connect_timeout={connect_timeout}, read_write_timeout={rw_timeout}"
    )

    rw_timeout = 20123001
    connect_timeout = 20123002
    node1.query("SELECT * FROM mysql(mysql_with_settings, table='test_settings')")
    assert node1.contains_in_log(
        f"with settings: connect_timeout={connect_timeout}, read_write_timeout={rw_timeout}"
    )

    rw_timeout = 30123001
    connect_timeout = 30123002
    node1.query(
        f"""
        SELECT *
            FROM mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}',
                       SETTINGS
                           connection_wait_timeout={wait_timeout},
                           connect_timeout={connect_timeout},
                           read_write_timeout={rw_timeout},
                           connection_pool_size={connection_pool_size})
    """
    )
    assert node1.contains_in_log(
        f"with settings: connect_timeout={connect_timeout}, read_write_timeout={rw_timeout}"
    )

    node1.query("DROP DATABASE IF EXISTS m")
    node1.query("DROP DATABASE IF EXISTS mm")

    rw_timeout = 40123001
    connect_timeout = 40123002
    node1.query(
        f"""
        CREATE DATABASE m
        ENGINE = MySQL(mysql_with_settings, connection_wait_timeout={wait_timeout}, connect_timeout={connect_timeout}, read_write_timeout={rw_timeout}, connection_pool_size={connection_pool_size})
    """
    )
    assert node1.contains_in_log(
        f"with settings: connect_timeout={connect_timeout}, read_write_timeout={rw_timeout}"
    )

    rw_timeout = 50123001
    connect_timeout = 50123002
    node1.query(
        f"""
        CREATE DATABASE mm ENGINE = MySQL('mysql80:3306', 'clickhouse', 'root', '{mysql_pass}')
            SETTINGS
                connection_wait_timeout={wait_timeout},
                connect_timeout={connect_timeout},
                read_write_timeout={rw_timeout},
                connection_pool_size={connection_pool_size}
    """
    )
    assert node1.contains_in_log(
        f"with settings: connect_timeout={connect_timeout}, read_write_timeout={rw_timeout}"
    )

    node1.query("DROP DATABASE m")
    node1.query("DROP DATABASE mm")

    drop_mysql_table(conn, table_name)
    conn.close()


def test_enable_compression(started_cluster):
    table_name = "test_enable_compression"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")
    node1.query("DROP NAMED COLLECTION IF EXISTS mysql_compression_creds")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    with conn.cursor() as cursor:
        cursor.execute(
            f"INSERT INTO `clickhouse`.`{table_name}` (id, name, age, money) VALUES (1, 'name_1', 10, 20)"
        )
    conn.commit()

    node1.query(
        f"""
        CREATE TABLE {table_name}
        (
            id UInt32,
            name String,
            age UInt32,
            money UInt32
        )
        ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')
        SETTINGS enable_compression=1
        """
    )

    assert node1.query(f"SELECT * FROM {table_name} FORMAT TSV").strip() == "1\tname_1\t10\t20"

    # Wire-level assertion for the MySQL table engine path (SETTINGS clause).
    # Create a second engine table pointing at performance_schema.session_status to
    # confirm that ClickHouse actually negotiates CLIENT_COMPRESS for that connection.
    node1.query("DROP TABLE IF EXISTS compression_status_engine")
    node1.query(
        f"""
        CREATE TABLE compression_status_engine
        (
            VARIABLE_NAME String,
            VARIABLE_VALUE String
        )
        ENGINE = MySQL('mysql80:3306', 'performance_schema', 'session_status', 'root', '{mysql_pass}')
        SETTINGS enable_compression = 1
        """
    )
    engine_compression_status = ""
    for _ in range(10):
        engine_compression_status = node1.query(
            "SELECT VARIABLE_VALUE FROM compression_status_engine WHERE VARIABLE_NAME = 'Compression' FORMAT TSV"
        ).strip()
        if engine_compression_status == "ON":
            break
        time.sleep(0.5)
    node1.query("DROP TABLE IF EXISTS compression_status_engine")
    assert engine_compression_status == "ON", (
        f"Expected Compression=ON via MySQL engine SETTINGS path, got: {engine_compression_status!r}"
    )

    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    assert (
        node1.query(
            f"""
            SELECT id, name, age, money
            FROM mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}',
                SETTINGS enable_compression = 1)
            FORMAT TSV
            """
        ).strip()
        == "1\tname_1\t10\t20"
    )

    node1.query(
        f"""
        CREATE NAMED COLLECTION mysql_compression_creds AS
            host = 'mysql80',
            port = 3306,
            database = 'clickhouse',
            user = 'root',
            password = '{mysql_pass}',
            enable_compression = 1
        """
    )
    try:
        assert (
            node1.query(
                f"SELECT id, name, age, money FROM mysql(mysql_compression_creds, table='{table_name}') FORMAT TSV"
            ).strip()
            == "1\tname_1\t10\t20"
        )

        # Verify wire-level compression is actually negotiated via the named-collection path.
        # Named collections use a different settings carrier than the literal SETTINGS clause,
        # so this is a distinct code path. Override database+table to query performance_schema
        # so MySQL reports the compression state of the ClickHouse-opened connection.
        nc_compression_status = ""
        for _ in range(10):
            nc_compression_status = node1.query(
                """
                SELECT VARIABLE_VALUE
                FROM mysql(mysql_compression_creds, database='performance_schema', table='session_status')
                WHERE VARIABLE_NAME = 'Compression'
                FORMAT TSV
                """
            ).strip()
            if nc_compression_status == "ON":
                break
            time.sleep(0.5)

        assert nc_compression_status == "ON", (
            f"Expected Compression=ON via named collection, got: {nc_compression_status!r}"
        )
    finally:
        node1.query("DROP NAMED COLLECTION IF EXISTS mysql_compression_creds")

    # Separately verify wire-level compression via the literal table-function path (SETTINGS clause).
    # This is a distinct code path from the named-collection path above.
    compression_status = ""
    for _ in range(10):
        compression_status = node1.query(
            f"""
            SELECT VARIABLE_VALUE
            FROM mysql('mysql80:3306', 'performance_schema', 'session_status', 'root', '{mysql_pass}',
                SETTINGS enable_compression = 1)
            WHERE VARIABLE_NAME = 'Compression'
            FORMAT TSV
            """
        ).strip()
        if compression_status == "ON":
            break
        time.sleep(0.5)

    assert compression_status == "ON", (
        f"Expected MySQL compression to be ON, got: {compression_status!r}"
    )

    # Wire-level assertion for the MySQL database engine path.
    # Create a DATABASE pointing at performance_schema, then read session_status through
    # it to confirm CLIENT_COMPRESS is negotiated on the database-engine connection.
    node1.query("DROP DATABASE IF EXISTS compression_test_db")
    node1.query(
        f"""
        CREATE DATABASE compression_test_db
        ENGINE = MySQL('mysql80:3306', 'performance_schema', 'root', '{mysql_pass}')
        SETTINGS enable_compression = 1
        """
    )
    db_compression_status = ""
    for _ in range(10):
        db_compression_status = node1.query(
            "SELECT VARIABLE_VALUE FROM compression_test_db.session_status WHERE VARIABLE_NAME = 'Compression' FORMAT TSV"
        ).strip()
        if db_compression_status == "ON":
            break
        time.sleep(0.5)
    node1.query("DROP DATABASE IF EXISTS compression_test_db")
    assert db_compression_status == "ON", (
        f"Expected Compression=ON via MySQL database engine path, got: {db_compression_status!r}"
    )

    drop_mysql_table(conn, table_name)
    conn.close()


def test_mysql_point(started_cluster):
    table_name = "test_mysql_point"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    with conn.cursor() as cursor:
        cursor.execute(
            f"""
            CREATE TABLE `clickhouse`.`{table_name}` (
            `id` int NOT NULL,
            `point` Point NOT NULL,
            PRIMARY KEY (`id`)) ENGINE=InnoDB;
        """
        )
        cursor.execute(
            f"INSERT INTO `clickhouse`.`{table_name}` SELECT 1, Point(15, 20)"
        )
        assert 1 == cursor.execute(f"SELECT count(*) FROM `clickhouse`.`{table_name}`")

    conn.commit()

    result = node1.query(
        f"DESCRIBE mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    )
    assert result.strip() == "id\tInt32\t\t\t\t\t\npoint\tPoint"

    assert 1 == int(
        node1.query(
            f"SELECT count() FROM mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
        )
    )
    assert (
        "(15,20)"
        == node1.query(
            f"SELECT point FROM mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
        ).strip()
    )

    node1.query("DROP TABLE IF EXISTS test")
    node1.query(
        f"CREATE TABLE test (id Int32, point Point) Engine=MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    )
    assert "(15,20)" == node1.query("SELECT point FROM test").strip()

    drop_mysql_table(conn, table_name)
    conn.close()


def test_mysql_geometry(started_cluster):
    table_name = "test_mysql_geometry"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    with conn.cursor() as cursor:
        cursor.execute(
            f"""
            CREATE TABLE `clickhouse`.`{table_name}` (
            `id` int NOT NULL,
            `ls` linestring NOT NULL,
            `pg` polygon NOT NULL,
            `mls` multilinestring NOT NULL,
            `mpg` multipolygon NOT NULL,
            `mp` multipoint NOT NULL,
            `geo` geometry NOT NULL,
            `geo_mp` geometry NOT NULL,
            `geo_gc` geometry NOT NULL,
            PRIMARY KEY (`id`)) ENGINE=InnoDB;
        """
        )
        cursor.execute(
            f"""
            INSERT INTO `clickhouse`.`{table_name}` SET
                id = 1,
                ls = ST_GeomFromText('LINESTRING(0 0, 1 1, 2 2)'),
                pg = ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'),
                mls = ST_GeomFromText('MULTILINESTRING((0 0, 1 1), (2 2, 3 3))'),
                mpg = ST_GeomFromText('MULTIPOLYGON(((0 0, 2 0, 2 2, 0 2, 0 0)))'),
                mp = ST_GeomFromText('MULTIPOINT(7 7, 8 8)'),
                geo = ST_GeomFromText('LINESTRING(5 5, 6 6)'),
                geo_mp = ST_GeomFromText('MULTIPOINT(0 0, 1 1)'),
                geo_gc = ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 1))')
        """
        )
        assert 1 == cursor.execute(f"SELECT count(*) FROM `clickhouse`.`{table_name}`")

    conn.commit()

    table_function = (
        f"mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    )

    # The concrete spatial column types are mapped to the corresponding ClickHouse geometric types,
    # because their subtype is fixed by the column type. The generic `geometry` column type can hold
    # a value of any subtype, so it maps to the umbrella `Geometry` type (a `Variant` over the
    # concrete geometric types), including a `GEOMETRYCOLLECTION` value (checked below).
    assert (
        node1.query(
            "SELECT toTypeName(ls), toTypeName(pg), toTypeName(mls), toTypeName(mpg), toTypeName(mp), "
            "toTypeName(geo), toTypeName(geo_mp), toTypeName(geo_gc) "
            f"FROM {table_function} LIMIT 1"
        ).strip()
        == "LineString\tPolygon\tMultiLineString\tMultiPolygon\tMultiPoint\tGeometry\tGeometry\tGeometry"
    )

    assert (
        node1.query(f"SELECT ls FROM {table_function}").strip()
        == "[(0,0),(1,1),(2,2)]"
    )
    assert (
        node1.query(f"SELECT pg FROM {table_function}").strip()
        == "[[(0,0),(4,0),(4,4),(0,4),(0,0)]]"
    )
    assert (
        node1.query(f"SELECT mls FROM {table_function}").strip()
        == "[[(0,0),(1,1)],[(2,2),(3,3)]]"
    )
    assert (
        node1.query(f"SELECT mpg FROM {table_function}").strip()
        == "[[[(0,0),(2,0),(2,2),(0,2),(0,0)]]]"
    )
    assert node1.query(f"SELECT mp FROM {table_function}").strip() == "[(7,7),(8,8)]"
    # A generic `geometry` column holding a representable subtype reads back as the geometric value:
    # `geo` stores a LINESTRING, so it is read through the `Geometry` Variant's `LineString`
    # alternative, and `geo_mp` stores a MULTIPOINT, read through the `MultiPoint` alternative.
    assert (
        node1.query(f"SELECT geo FROM {table_function}").strip()
        == "[(5,5),(6,6)]"
    )
    assert (
        node1.query(f"SELECT geo_mp FROM {table_function}").strip()
        == "[(0,0),(1,1)]"
    )
    # A generic `geometry` column holding a `GEOMETRYCOLLECTION` is read through the
    # `GeometryCollection` alternative of the `Geometry` Variant.
    assert (
        node1.query(
            f"SELECT geo_gc, variantType(geo_gc), wkt(geo_gc) FROM {table_function}"
        ).strip()
        == "[(1,1)]\tGeometryCollection\tGEOMETRYCOLLECTION(POINT(1 1))"
    )

    # Regression test: the WKB parsing of spatial values read from MySQL honors the
    # `max_wkb_geometry_elements` setting (which bounds point/ring/polygon counts before the parser
    # reserves memory). `ls` is a LINESTRING of 3 points, so reading it with the limit set to 1 must
    # be rejected instead of parsing an oversized element count. Before the fix the MySQL read path
    # called `parseWKBFormat` with the default `0`, so only the hard-coded 100M cap applied.
    assert "TOO_LARGE_ARRAY_SIZE" in node1.query_and_get_error(
        f"SELECT ls FROM {table_function} SETTINGS max_wkb_geometry_elements = 1"
    )
    # A limit large enough for this value reads it back normally.
    assert (
        node1.query(
            f"SELECT ls FROM {table_function} SETTINGS max_wkb_geometry_elements = 1000000"
        ).strip()
        == "[(0,0),(1,1),(2,2)]"
    )

    # When the `geometry` mapping is disabled, the concrete spatial types (except `Point`) also fall
    # back to String.
    assert (
        node1.query(
            f"SELECT toTypeName(ls) FROM {table_function} LIMIT 1",
            settings={"mysql_datatypes_support_level": "decimal,datetime64,date2Date32"},
        ).strip()
        == "String"
    )

    # Regression test: disabling `geometry` through the table function's own `SETTINGS` must be
    # honored during schema inference (the per-call opt-out), falling a concrete spatial type back to
    # `String`. Before the fix the table function inferred the structure with the default engine
    # settings, so both the per-call `SETTINGS` and a query-level value were silently ignored.
    table_function_no_geo = (
        f"mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}', "
        "SETTINGS mysql_datatypes_support_level = 'decimal,datetime64,date2Date32')"
    )
    assert (
        node1.query(f"SELECT toTypeName(ls) FROM {table_function_no_geo} LIMIT 1").strip()
        == "String"
    )

    # The per-call `SETTINGS` override the query-context value: here `geometry` is enabled through the
    # function-local `SETTINGS` even though the query context disables it.
    table_function_geo = (
        f"mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}', "
        "SETTINGS mysql_datatypes_support_level = 'decimal,datetime64,date2Date32,geometry')"
    )
    assert (
        node1.query(
            f"SELECT toTypeName(ls) FROM {table_function_geo} LIMIT 1",
            settings={"mysql_datatypes_support_level": "decimal,datetime64,date2Date32"},
        ).strip()
        == "LineString"
    )

    # A user can still read a generic `geometry` column as a geometric value by declaring the column
    # as `Geometry` explicitly through the MySQL table engine (when its values are representable).
    node1.query("DROP TABLE IF EXISTS test_geometry")
    node1.query(
        "CREATE TABLE test_geometry (id Int32, ls LineString, pg Polygon, mls MultiLineString, mpg MultiPolygon, geo Geometry) "
        f"Engine=MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    )
    assert node1.query("SELECT ls FROM test_geometry").strip() == "[(0,0),(1,1),(2,2)]"
    assert node1.query("SELECT geo FROM test_geometry").strip() == "[(5,5),(6,6)]"
    node1.query("DROP TABLE IF EXISTS test_geometry")

    # The MySQL table engine infers the columns from MySQL when they are omitted. By default the
    # `geometry` mapping is on, so a concrete spatial column is inferred as its geometric type.
    node1.query("DROP TABLE IF EXISTS test_geometry_inferred")
    node1.query(
        f"CREATE TABLE test_geometry_inferred Engine=MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    )
    assert (
        node1.query("SELECT toTypeName(ls) FROM test_geometry_inferred LIMIT 1").strip()
        == "LineString"
    )
    node1.query("DROP TABLE IF EXISTS test_geometry_inferred")

    # Regression test: disabling `geometry` through the table engine's own SETTINGS must be honored
    # during schema inference, falling the concrete spatial types back to `String` (raw WKB). This is
    # the per-engine opt-out; before the fix it was ignored because schema inference read the global
    # query-context setting instead of the engine setting.
    node1.query("DROP TABLE IF EXISTS test_geometry_no_geo")
    node1.query(
        f"CREATE TABLE test_geometry_no_geo Engine=MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}') "
        "SETTINGS mysql_datatypes_support_level = 'decimal,datetime64,date2Date32'"
    )
    assert (
        node1.query("SELECT toTypeName(ls) FROM test_geometry_no_geo LIMIT 1").strip()
        == "String"
    )
    node1.query("DROP TABLE IF EXISTS test_geometry_no_geo")

    # Regression test (query-backed inference): a MySQL source defined over a *query* rather than a
    # table name infers its columns from the query result-set metadata, which reports every spatial
    # value as the generic `MYSQL_TYPE_GEOMETRY` without exposing the concrete subtype. It must not be
    # guessed as `Point` - that made reading a non-`Point` value such as this `LINESTRING` throw
    # `Only Point data type is supported` at read time - so it falls back to the raw WKB `String`.
    # Before the fix the query-backed path also dropped the effective `mysql_datatypes_support_level`
    # entirely (it read the global query context), so the per-call/per-engine opt-out was ignored.
    table_function_query = f"mysql('mysql80:3306', 'clickhouse', query('SELECT ls FROM {table_name}'), 'root', '{mysql_pass}')"
    # The concrete subtype is unknowable from query result metadata, so it is inferred as `String` (raw
    # WKB), never a geometric type such as `Point`/`LineString` (nullability follows the query metadata).
    ls_query_type = node1.query(
        f"SELECT toTypeName(ls) FROM {table_function_query} LIMIT 1"
    ).strip()
    assert "String" in ls_query_type and "Point" not in ls_query_type
    # The value reads back as raw WKB `String` without an exception (before the fix this threw).
    assert len(node1.query(f"SELECT ls FROM {table_function_query}").strip()) > 0

    # Regression test (named-collection precedence): a named collection carrying an explicit
    # `mysql_datatypes_support_level` opt-out keeps precedence over a conflicting session
    # `SET mysql_datatypes_support_level`. The `mysql_no_geo_types` collection disables `geometry`, so a
    # `LINESTRING` column is inferred as `String` even though the session enables `geometry`, and the
    # session value is not frozen into `SHOW CREATE`. Before the fix the query-context bridge overwrote
    # the named-collection value with the session value (and persisted it into the table definition).
    node1.query("DROP TABLE IF EXISTS test_geometry_nc")
    node1.query(
        "CREATE TABLE test_geometry_nc Engine=MySQL(mysql_no_geo_types)",
        settings={
            "mysql_datatypes_support_level": "decimal,datetime64,date2Date32,geometry"
        },
    )
    assert (
        node1.query("SELECT toTypeName(ls) FROM test_geometry_nc LIMIT 1").strip()
        == "String"
    )
    assert "mysql_datatypes_support_level" not in node1.query(
        "SHOW CREATE TABLE test_geometry_nc"
    )
    node1.query("DROP TABLE IF EXISTS test_geometry_nc")

    drop_mysql_table(conn, table_name)
    conn.close()


def test_mysql_nullable_geometry(started_cluster):
    # Regression test for #110933: a nullable MySQL spatial column must infer as Nullable(String)
    # instead of throwing ILLEGAL_TYPE_OF_ARGUMENT (the geometric types cannot be inside Nullable).
    table_name = "test_mysql_nullable_geometry"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    with conn.cursor() as cursor:
        cursor.execute(
            f"""
            CREATE TABLE `clickhouse`.`{table_name}` (
            `id` int NOT NULL,
            `ls` linestring,
            `pg` polygon,
            `mls` multilinestring,
            `mpg` multipolygon,
            `mpt` multipoint,
            `pt` point,
            `geo` geometry,
            PRIMARY KEY (`id`)) ENGINE=InnoDB;
        """
        )
        # One row with values and one row leaving every spatial column NULL.
        cursor.execute(
            f"""
            INSERT INTO `clickhouse`.`{table_name}` SET
                id = 1,
                ls = ST_GeomFromText('LINESTRING(0 0, 1 1, 2 2)'),
                pg = ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'),
                mls = ST_GeomFromText('MULTILINESTRING((0 0, 1 1), (2 2, 3 3))'),
                mpg = ST_GeomFromText('MULTIPOLYGON(((0 0, 2 0, 2 2, 0 2, 0 0)))'),
                mpt = ST_GeomFromText('MULTIPOINT(0 0, 1 1)'),
                pt = ST_GeomFromText('POINT(1 2)'),
                geo = ST_GeomFromText('LINESTRING(5 5, 6 6)')
        """
        )
        cursor.execute(f"INSERT INTO `clickhouse`.`{table_name}` SET id = 2")
        cursor.execute(f"SELECT count(*) FROM `clickhouse`.`{table_name}`")
        assert cursor.fetchone()[0] == 2

    conn.commit()

    table_function = (
        f"mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    )

    # Schema inference must succeed: every nullable spatial type falls back to `Nullable(String)`.
    # Before the fix this DESCRIBE threw ILLEGAL_TYPE_OF_ARGUMENT.
    assert (
        node1.query(
            "SELECT toTypeName(ls), toTypeName(pg), toTypeName(mls), toTypeName(mpg), toTypeName(mpt), toTypeName(geo) "
            f"FROM {table_function} LIMIT 1"
        ).strip()
        == "\t".join(["Nullable(String)"] * 6)
    )

    # `Point` is a Tuple and CAN be inside Nullable, so it must keep mapping to `Nullable(Point)`
    # and read back as a point value: the fallback must not be over-broad.
    assert (
        node1.query(f"SELECT toTypeName(pt) FROM {table_function} LIMIT 1").strip()
        == "Nullable(Point)"
    )
    assert (
        node1.query(f"SELECT pt FROM {table_function} ORDER BY id").strip()
        == "(1,2)\n\\N"
    )

    # The non-null row reads back the exact raw WKB of the stored geometry (leading SRID 0, then
    # the little-endian WKB body), not a formatted geometry and not corrupted bytes.
    assert (
        node1.query(f"SELECT hex(ls) FROM {table_function} WHERE id = 1").strip()
        == "0000000001020000000300000000000000000000000000000000000000000000000000F03F"
        "000000000000F03F00000000000000400000000000000040"
    )

    # The all-NULL row must read back as NULL for every spatial column (not a silently-defaulted
    # empty geometry): the nullable fallback preserves the MySQL NULL.
    assert (
        node1.query(
            f"SELECT ls, pg, mls, mpg, mpt, geo FROM {table_function} WHERE id = 2"
        ).strip()
        == "\t".join(["\\N"] * 6)
    )
    assert (
        node1.query(
            f"SELECT count() FROM {table_function} WHERE ls IS NULL AND geo IS NULL"
        ).strip()
        == "1"
    )

    # The MySQL table engine with inferred columns (the CREATE path) must also succeed and read back.
    node1.query("DROP TABLE IF EXISTS test_nullable_geometry_inferred")
    node1.query(
        f"CREATE TABLE test_nullable_geometry_inferred Engine=MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    )
    assert (
        node1.query(
            "SELECT toTypeName(ls), toTypeName(geo) FROM test_nullable_geometry_inferred LIMIT 1"
        ).strip()
        == "Nullable(String)\tNullable(String)"
    )
    assert (
        node1.query(
            "SELECT count() FROM test_nullable_geometry_inferred WHERE id = 2 AND ls IS NULL"
        ).strip()
        == "1"
    )
    node1.query("DROP TABLE IF EXISTS test_nullable_geometry_inferred")

    drop_mysql_table(conn, table_name)
    conn.close()


def test_joins(started_cluster):
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, "test_joins_mysql_users")
    with conn.cursor() as cursor:
        cursor.execute(
            "CREATE TABLE clickhouse.test_joins_mysql_users (id INT NOT NULL, name varchar(50) NOT NULL, created TIMESTAMP, PRIMARY KEY (`id`)) ENGINE=InnoDB;"
        )
        cursor.execute(
            "INSERT INTO clickhouse.test_joins_mysql_users VALUES (469722, 'user@example.com', '2019-08-30 07:55:01')"
        )

    drop_mysql_table(conn, "test_joins_mysql_tickets")
    with conn.cursor() as cursor:
        cursor.execute(
            "CREATE TABLE clickhouse.test_joins_mysql_tickets (id INT NOT NULL, subject varchar(50), created TIMESTAMP, creator INT NOT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB;"
        )
        cursor.execute(
            "INSERT INTO clickhouse.test_joins_mysql_tickets VALUES (281607, 'Feedback', '2024-06-25 12:09:41', 469722)"
        )

    conn.commit()

    node1.query("DROP TABLE IF EXISTS test_joins_table_users")
    node1.query("DROP TABLE IF EXISTS test_joins_table_tickets")

    node1.query(
        f"""
        CREATE TABLE test_joins_table_users
        (
            `id` Int32,
            `Name` String,
            `Created` Nullable(DateTime)
        )
        ENGINE = MySQL('mysql80:3306', 'clickhouse', 'test_joins_mysql_users', 'root', '{mysql_pass}');
        """
    )

    node1.query(
        f"""
        CREATE TABLE test_joins_table_tickets
        (
            `id` Int32,
            `Subject` Nullable(String),
            `Created` Nullable(DateTime),
            `Creator` Int32
        )
        ENGINE = MySQL('mysql80:3306', 'clickhouse', 'test_joins_mysql_tickets', 'root', '{mysql_pass}');
        """
    )

    node1.query(
        """
        SELECT test_joins_table_tickets.id, Subject, test_joins_table_tickets.Created, Name
        FROM test_joins_table_tickets
        LEFT JOIN test_joins_table_users ON test_joins_table_tickets.Creator = test_joins_table_users.id
        WHERE test_joins_table_tickets.Created = '2024-06-25 12:09:41'
        """
    ) == "281607\tFeedback\t2024-06-25 12:09:41\tuser@example.com\n"

    node1.query("DROP TABLE test_joins_table_users")
    node1.query("DROP TABLE test_joins_table_tickets")


def test_mysql_ssl_auth(started_cluster):
    conn = get_mysql_conn(started_cluster, started_cluster.mysql8_ip)
    table_name = "test_table"
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    with conn.cursor() as cursor:
        cursor.execute(
            """
            CREATE USER 'ssl_user'@'{}' REQUIRE X509;
            """.format(
                node1.ip_address
            )
        )
        cursor.execute(
            """
            GRANT ALL PRIVILEGES ON *.* TO 'ssl_user'@'{}' WITH GRANT OPTION;
            """.format(
                node1.ip_address
            )
        )

    node1.query(
        """
        DROP TABLE IF EXISTS test_table;
        CREATE TABLE test_table (id UInt32, name String, age UInt32, money UInt32) ENGINE MySQL(mysql_with_ssl);
        SELECT * FROM test_table;
        DROP TABLE test_table;
        """
    )

    with conn.cursor() as cursor:
        cursor.execute(
            """
            DROP USER 'ssl_user'@'{}';
            """.format(
                node1.ip_address
            )
        )
        cursor.execute(
            """
            FLUSH PRIVILEGES;
            """
        )


def read_certificate(name):
    with open(os.path.join(SCRIPT_DIR, "certs", name), "r") as file:
        return file.read()


def quote_certificate(name):
    """The contents of a PEM file as a ClickHouse string literal."""
    contents = read_certificate(name)
    return "'" + contents.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n") + "'"


def test_mysql_ssl_auth_with_credential_contents(started_cluster):
    """The TLS credentials are passed as the contents of the PEM files rather than as paths.

    The MySQL user requires a verified client certificate, so the connection can only be established
    if the CA certificate, the client certificate and the client key all reach the client library.
    """
    conn = get_mysql_conn(started_cluster, started_cluster.mysql8_ip)
    table_name = "test_table"
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    with conn.cursor() as cursor:
        cursor.execute(f"CREATE USER 'ssl_pem_user'@'{node1.ip_address}' REQUIRE X509")
        cursor.execute(
            f"GRANT ALL PRIVILEGES ON *.* TO 'ssl_pem_user'@'{node1.ip_address}' WITH GRANT OPTION"
        )

    credentials = f"""
        ssl_ca_pem = {quote_certificate("ca.pem")},
        ssl_cert_pem = {quote_certificate("client-cert.pem")},
        ssl_key_pem = {quote_certificate("client-key.pem")}
    """

    try:
        assert (
            node1.query(
                f"""
                SELECT count() FROM mysql(
                    'mysql80:3306', 'clickhouse', '{table_name}', 'ssl_pem_user', '', {credentials})
                """
            )
            == "0\n"
        )

        # Without the client certificate the same user is refused, which is what makes the check above
        # evidence that the credentials were used rather than ignored.
        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(
                f"""
                SELECT count() FROM mysql(
                    'mysql80:3306', 'clickhouse', '{table_name}', 'ssl_pem_user', '',
                    ssl_ca_pem = {quote_certificate("ca.pem")})
                """
            )
        assert "ssl_pem_user" in str(exception.value)

        # The private key does not reach query_log. The pattern is split in two so that this query
        # does not match itself once it is logged in turn.
        node1.query("SYSTEM FLUSH LOGS query_log")
        secret = read_certificate("client-key.pem").splitlines()[1]
        pattern = f"'%{secret[:16]}' || '{secret[16:]}%'"
        assert (
            node1.query(
                f"SELECT count() FROM system.query_log WHERE query LIKE {pattern}"
            )
            == "0\n"
        )
    finally:
        with conn.cursor() as cursor:
            cursor.execute(f"DROP USER 'ssl_pem_user'@'{node1.ip_address}'")
            cursor.execute("FLUSH PRIVILEGES")


def encrypt_client_key(passphrase):
    """The client key as an AES-256 encrypted PEM, for `ssl_key_pem` + `ssl_key_passphrase`."""
    import subprocess
    import tempfile

    src = os.path.join(SCRIPT_DIR, "certs", "client-key.pem")
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        encrypted_path = tmp.name
    try:
        subprocess.check_call(
            [
                "openssl",
                "pkey",
                "-in",
                src,
                "-aes-256-cbc",
                "-passout",
                f"pass:{passphrase}",
                "-out",
                encrypted_path,
            ]
        )
        with open(encrypted_path, "r") as file:
            return file.read()
    finally:
        os.unlink(encrypted_path)


def quote_pem(contents):
    return "'" + contents.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n") + "'"


def test_mysql_ssl_encrypted_key_passphrase(started_cluster):
    """An encrypted client key needs `ssl_key_passphrase`; without it, or with a wrong one, the
    connection fails. The passphrase is a secret, not a path, so it is accepted from SQL.
    """
    conn = get_mysql_conn(started_cluster, started_cluster.mysql8_ip)
    table_name = "test_table"
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    with conn.cursor() as cursor:
        cursor.execute(f"CREATE USER 'ssl_enc_user'@'{node1.ip_address}' REQUIRE X509")
        cursor.execute(
            f"GRANT ALL PRIVILEGES ON *.* TO 'ssl_enc_user'@'{node1.ip_address}' WITH GRANT OPTION"
        )

    passphrase = "testpass-a"
    encrypted_key = quote_pem(encrypt_client_key(passphrase))
    credentials = f"""
        ssl_ca_pem = {quote_certificate("ca.pem")},
        ssl_cert_pem = {quote_certificate("client-cert.pem")},
        ssl_key_pem = {encrypted_key}
    """

    try:
        assert (
            node1.query(
                f"""
                SELECT count() FROM mysql(
                    'mysql80:3306', 'clickhouse', '{table_name}', 'ssl_enc_user', '',
                    {credentials}, ssl_key_passphrase = '{passphrase}')
                """
            )
            == "0\n"
        )

        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(
                f"""
                SELECT count() FROM mysql(
                    'mysql80:3306', 'clickhouse', '{table_name}', 'ssl_enc_user', '',
                    {credentials})
                """
            )
        assert "TLS/SSL" in str(exception.value) or "ssl" in str(exception.value).lower()

        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(
                f"""
                SELECT count() FROM mysql(
                    'mysql80:3306', 'clickhouse', '{table_name}', 'ssl_enc_user', '',
                    {credentials}, ssl_key_passphrase = 'wrong-passphrase')
                """
            )
        assert "TLS/SSL" in str(exception.value) or "ssl" in str(exception.value).lower()

        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(
                f"""
                SELECT count() FROM mysql(
                    'mysql80:3306', 'clickhouse', '{table_name}', 'ssl_enc_user', '',
                    ssl_ca_pem = {quote_certificate("ca.pem")},
                    ssl_key_passphrase = '{passphrase}')
                """
            )
        assert "ssl_key_passphrase" in str(exception.value)
    finally:
        with conn.cursor() as cursor:
            cursor.execute(f"DROP USER 'ssl_enc_user'@'{node1.ip_address}'")
            cursor.execute("FLUSH PRIVILEGES")


def test_mysql_ssl_encrypted_key_passphrase_sql_named_collection(started_cluster):
    """The passphrase of an encrypted key can live in a SQL named collection (`ssl_key_pem`)."""
    conn = get_mysql_conn(started_cluster, started_cluster.mysql8_ip)
    table_name = "test_table"
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    with conn.cursor() as cursor:
        cursor.execute(f"CREATE USER 'ssl_enc_sql_user'@'{node1.ip_address}' REQUIRE X509")
        cursor.execute(
            f"GRANT ALL PRIVILEGES ON *.* TO 'ssl_enc_sql_user'@'{node1.ip_address}' WITH GRANT OPTION"
        )

    passphrase = "testpass-a"
    node1.query("DROP NAMED COLLECTION IF EXISTS mysql_ssl_enc_sql")
    node1.query("DROP TABLE IF EXISTS mysql_ssl_enc_sql_table")
    node1.query(
        f"""
        CREATE NAMED COLLECTION mysql_ssl_enc_sql AS
            user = 'ssl_enc_sql_user', password = '', host = 'mysql80', port = 3306,
            database = 'clickhouse', table = '{table_name}',
            ssl_ca_pem = {quote_certificate("ca.pem")},
            ssl_cert_pem = {quote_certificate("client-cert.pem")},
            ssl_key_pem = {quote_pem(encrypt_client_key(passphrase))},
            ssl_key_passphrase = '{passphrase}'
        """
    )

    try:
        assert node1.query("SELECT count() FROM mysql(mysql_ssl_enc_sql)") == "0\n"

        node1.query(
            """
            CREATE TABLE mysql_ssl_enc_sql_table (id UInt32, name String, age UInt32, money UInt32)
            ENGINE = MySQL(mysql_ssl_enc_sql)
            """
        )
        assert node1.query("SELECT count() FROM mysql_ssl_enc_sql_table") == "0\n"

        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(
                "SELECT count() FROM mysql(mysql_ssl_enc_sql, ssl_key_passphrase = 'wrong-passphrase')"
            )
        assert "TLS/SSL" in str(exception.value) or "ssl" in str(exception.value).lower()
    finally:
        node1.query("DROP TABLE IF EXISTS mysql_ssl_enc_sql_table")
        node1.query("DROP NAMED COLLECTION IF EXISTS mysql_ssl_enc_sql")
        with conn.cursor() as cursor:
            cursor.execute(f"DROP USER 'ssl_enc_sql_user'@'{node1.ip_address}'")
            cursor.execute("FLUSH PRIVILEGES")


def test_mysql_ssl_encrypted_key_passphrase_config_named_collection(started_cluster):
    """A configuration-file collection may keep the encrypted key as a path (`ssl_key`) and the
    passphrase next to it. That is the production form: the server opens the file, SQL only names
    the collection.
    """
    conn = get_mysql_conn(started_cluster, started_cluster.mysql8_ip)
    table_name = "test_table"
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    with conn.cursor() as cursor:
        cursor.execute(f"CREATE USER 'ssl_enc_cfg_user'@'{node1.ip_address}' REQUIRE X509")
        cursor.execute(
            f"GRANT ALL PRIVILEGES ON *.* TO 'ssl_enc_cfg_user'@'{node1.ip_address}' WITH GRANT OPTION"
        )

    try:
        assert (
            node1.query("SELECT count() FROM mysql(mysql_with_encrypted_ssl)") == "0\n"
        )

        node1.query("DROP TABLE IF EXISTS mysql_ssl_enc_cfg_table")
        node1.query(
            """
            CREATE TABLE mysql_ssl_enc_cfg_table (id UInt32, name String, age UInt32, money UInt32)
            ENGINE = MySQL(mysql_with_encrypted_ssl)
            """
        )
        assert node1.query("SELECT count() FROM mysql_ssl_enc_cfg_table") == "0\n"

        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(
                "SELECT count() FROM mysql(mysql_with_encrypted_ssl, ssl_key_passphrase = 'wrong-passphrase')"
            )
        assert "TLS/SSL" in str(exception.value) or "ssl" in str(exception.value).lower()
    finally:
        node1.query("DROP TABLE IF EXISTS mysql_ssl_enc_cfg_table")
        with conn.cursor() as cursor:
            cursor.execute(f"DROP USER 'ssl_enc_cfg_user'@'{node1.ip_address}'")
            cursor.execute("FLUSH PRIVILEGES")


def test_mysql_ssl_encrypted_key_passphrase_dictionary(started_cluster):
    """A dictionary with credentials given directly in `SOURCE(MYSQL(...))` builds its pool from the
    generated configuration rather than from arguments, so the passphrase must be read there too,
    both for the source itself and for a replica inheriting it from the parent source.
    """
    conn = get_mysql_conn(started_cluster, started_cluster.mysql8_ip)
    table_name = "test_table"
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    with conn.cursor() as cursor:
        cursor.execute(f"CREATE USER 'ssl_enc_dict_user'@'{node1.ip_address}' REQUIRE X509")
        cursor.execute(
            f"GRANT ALL PRIVILEGES ON *.* TO 'ssl_enc_dict_user'@'{node1.ip_address}' WITH GRANT OPTION"
        )

    passphrase = "testpass-a"
    credentials = f"""
        USER 'ssl_enc_dict_user' PASSWORD '' DB 'clickhouse' TABLE '{table_name}'
        SSL_CA_PEM {quote_certificate("ca.pem")}
        SSL_CERT_PEM {quote_certificate("client-cert.pem")}
        SSL_KEY_PEM {quote_pem(encrypt_client_key(passphrase))}
    """

    def create_dictionary(source):
        node1.query("DROP DICTIONARY IF EXISTS mysql_ssl_enc_dict")
        node1.query(
            f"""
            CREATE DICTIONARY mysql_ssl_enc_dict (id UInt32, name String DEFAULT '')
            PRIMARY KEY id
            SOURCE(MYSQL({source}))
            LAYOUT(FLAT()) LIFETIME(0)
            """
        )

    def assert_load_fails():
        with pytest.raises(QueryRuntimeException) as exception:
            node1.query("SYSTEM RELOAD DICTIONARY mysql_ssl_enc_dict")
        assert "Connections to" in str(exception.value)

    try:
        create_dictionary(
            f"HOST 'mysql80' PORT 3306 {credentials} SSL_KEY_PASSPHRASE '{passphrase}'"
        )
        node1.query("SYSTEM RELOAD DICTIONARY mysql_ssl_enc_dict")
        assert node1.query("SELECT count() FROM mysql_ssl_enc_dict") == "0\n"

        create_dictionary(f"HOST 'mysql80' PORT 3306 {credentials}")
        assert_load_fails()

        create_dictionary(
            f"HOST 'mysql80' PORT 3306 {credentials} SSL_KEY_PASSPHRASE 'wrong-passphrase'"
        )
        assert_load_fails()

        # The replica carries no TLS keys of its own and inherits the passphrase from the source.
        create_dictionary(
            f"{credentials} SSL_KEY_PASSPHRASE '{passphrase}' "
            "REPLICA(PRIORITY 1 HOST 'mysql80' PORT 3306)"
        )
        node1.query("SYSTEM RELOAD DICTIONARY mysql_ssl_enc_dict")
        assert node1.query("SELECT count() FROM mysql_ssl_enc_dict") == "0\n"

        create_dictionary(
            f"{credentials} SSL_KEY_PASSPHRASE 'wrong-passphrase' "
            "REPLICA(PRIORITY 1 HOST 'mysql80' PORT 3306)"
        )
        assert_load_fails()
    finally:
        node1.query("DROP DICTIONARY IF EXISTS mysql_ssl_enc_dict")
        with conn.cursor() as cursor:
            cursor.execute(f"DROP USER 'ssl_enc_dict_user'@'{node1.ip_address}'")
            cursor.execute("FLUSH PRIVILEGES")


def test_mysql_ssl_paths_are_rejected_from_sql(started_cluster):
    """A path to a certificate or a key is only accepted from the server configuration file.

    The server opens the file with its own privileges, so a path coming from SQL would let any user
    who can define a MySQL source probe the local filesystem and authenticate with credentials they
    cannot read themselves. `mysql_with_ssl` in the configuration file keeps working (it is used by
    `test_mysql_ssl_auth`), but neither a collection created with SQL nor a query may name a file.
    """
    ca_path = "/etc/clickhouse-server/config.d/ca.pem"

    node1.query("DROP NAMED COLLECTION IF EXISTS mysql_ssl_from_sql")
    node1.query(
        f"""
        CREATE NAMED COLLECTION mysql_ssl_from_sql AS
            user = 'root', password = '{mysql_pass}', host = 'mysql80', port = 3306,
            database = 'clickhouse', table = 'test_table', ssl_ca = '{ca_path}'
        """
    )
    try:
        # In a collection created with SQL.
        with pytest.raises(QueryRuntimeException) as exception:
            node1.query("SELECT count() FROM mysql(mysql_ssl_from_sql)")
        assert "can only be specified in a named collection" in str(exception.value)

        # As a query override, including of a collection defined in the configuration file.
        for key in ["ssl_ca", "ssl_cert", "ssl_key"]:
            with pytest.raises(QueryRuntimeException) as exception:
                node1.query(
                    f"SELECT count() FROM mysql(mysql_with_ssl, {key} = '{ca_path}')"
                )
            assert "cannot be overridden in a query" in str(exception.value)

        # A dictionary created with a DDL query may not name a file either. The source of a
        # dictionary is instantiated when it is loaded, so the load is what surfaces the rejection.
        node1.query("DROP DICTIONARY IF EXISTS mysql_ssl_dictionary")
        node1.query(
            f"""
            CREATE DICTIONARY mysql_ssl_dictionary (id UInt32, name String)
            PRIMARY KEY id
            SOURCE(MYSQL(
                host 'mysql80' port 3306 user 'root' password '{mysql_pass}'
                db 'clickhouse' table 'test_table' ssl_ca '{ca_path}'))
            LAYOUT(FLAT()) LIFETIME(0)
            """
        )
        with pytest.raises(QueryRuntimeException) as exception:
            node1.query("SYSTEM RELOAD DICTIONARY mysql_ssl_dictionary")
        assert "cannot be specified in a dictionary created with a DDL query" in str(
            exception.value
        )
    finally:
        node1.query("DROP DICTIONARY IF EXISTS mysql_ssl_dictionary")
        node1.query("DROP NAMED COLLECTION IF EXISTS mysql_ssl_from_sql")


def test_mysql_ssl_contents_override_configured_paths(started_cluster):
    """The contents form is the only way to override a TLS credential from SQL, so it replaces the
    path inherited from a collection defined in the configuration file rather than conflicting with it.

    `mysql_with_ssl` carries all three paths, and the query supplies all three as contents.
    """
    conn = get_mysql_conn(started_cluster, started_cluster.mysql8_ip)
    table_name = "test_table"
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    with conn.cursor() as cursor:
        cursor.execute(f"CREATE USER 'ssl_user'@'{node1.ip_address}' REQUIRE X509")
        cursor.execute(
            f"GRANT ALL PRIVILEGES ON *.* TO 'ssl_user'@'{node1.ip_address}' WITH GRANT OPTION"
        )

    credentials = f"""
        ssl_ca_pem = {quote_certificate("ca.pem")},
        ssl_cert_pem = {quote_certificate("client-cert.pem")},
        ssl_key_pem = {quote_certificate("client-key.pem")}
    """

    try:
        assert (
            node1.query(f"SELECT count() FROM mysql(mysql_with_ssl, {credentials})")
            == "0\n"
        )

        # The contents replace the configured path instead of being ignored: an unusable certificate
        # fails even though the path in the collection points at a valid one.
        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(
                "SELECT count() FROM mysql(mysql_with_ssl, ssl_cert_pem = 'not a certificate')"
            )
        assert "cannot be specified at the same time" not in str(exception.value)

        # A credential the operator locked with `overridable="false"` cannot be replaced through the
        # contents form either.
        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(f"SELECT count() FROM mysql(mysql_with_locked_ssl, {credentials})")
        assert "Override not allowed for 'ssl_ca'" in str(exception.value)

        # The same override on the dictionary DDL path: the overrides of `SOURCE(MYSQL(NAME ...))`
        # arrive as generated configuration keys rather than as an AST, and must be recognized as
        # query-supplied all the same. The source is instantiated when the dictionary is loaded.
        node1.query(
            f"""
            CREATE DICTIONARY dict_ssl_override (id UInt64, name String DEFAULT '')
            PRIMARY KEY id
            SOURCE(MYSQL(
                NAME mysql_with_ssl
                SSL_CA_PEM {quote_certificate("ca.pem")}
                SSL_CERT_PEM {quote_certificate("client-cert.pem")}
                SSL_KEY_PEM {quote_certificate("client-key.pem")}))
            LAYOUT(FLAT()) LIFETIME(0)
            """
        )
        node1.query("SYSTEM RELOAD DICTIONARY dict_ssl_override")
        assert node1.query("SELECT count() FROM dict_ssl_override") == "0\n"
    finally:
        node1.query("DROP DICTIONARY IF EXISTS dict_ssl_override")
        with conn.cursor() as cursor:
            cursor.execute(f"DROP USER 'ssl_user'@'{node1.ip_address}'")
            cursor.execute("FLUSH PRIVILEGES")


def test_mysql_ssl_empty_override_is_rejected(started_cluster):
    """Overriding a configured TLS credential with the empty string is rejected like any other
    query-supplied path.

    `''` used to take the empty-value fast path before the query-override check, so
    `mysql(mysql_with_ssl, ssl_ca = '')` silently dropped the CA the operator configured -
    disabling the verification of the server certificate from SQL. The same applies to empty
    contents: `ssl_ca_pem = ''` does not replace the configured path with another credential,
    it drops it.
    """
    for key in ["ssl_ca", "ssl_cert", "ssl_key"]:
        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(f"SELECT count() FROM mysql(mysql_with_ssl, {key} = '')")
        assert "cannot be overridden in a query" in str(exception.value)

    for key in ["ssl_ca_pem", "ssl_cert_pem", "ssl_key_pem"]:
        with pytest.raises(QueryRuntimeException) as exception:
            node1.query(f"SELECT count() FROM mysql(mysql_with_ssl, {key} = '')")
        assert "cannot be overridden with an empty" in str(exception.value)

    # The rejection must not depend on the form the collection stores the credential in: a
    # collection carrying the contents (`ssl_ca_pem`) rather than a path is stripped of its CA by
    # an empty override just the same. This used to slip through the empty-path fast path, which
    # returned before the query-override check ran.
    node1.query("DROP NAMED COLLECTION IF EXISTS mysql_ssl_contents_nc")
    node1.query(
        f"""
        CREATE NAMED COLLECTION mysql_ssl_contents_nc AS
            user = 'ssl_user', password = '', host = 'mysql80', port = 3306,
            database = 'clickhouse', table = 'test_table',
            ssl_ca_pem = {quote_certificate("ca.pem")},
            ssl_cert_pem = {quote_certificate("client-cert.pem")},
            ssl_key_pem = {quote_certificate("client-key.pem")}
        """
    )
    try:
        for key in ["ssl_ca_pem", "ssl_cert_pem", "ssl_key_pem"]:
            with pytest.raises(QueryRuntimeException) as exception:
                node1.query(
                    f"SELECT count() FROM mysql(mysql_ssl_contents_nc, {key} = '')"
                )
            assert "cannot be overridden with an empty" in str(exception.value)

        # The overrides of a dictionary created with a DDL query arrive as generated configuration
        # keys rather than as an AST, and must be recognized as query-supplied all the same. The
        # source of a dictionary is instantiated when it is loaded, so the load is what surfaces
        # the rejection.
        node1.query("DROP DICTIONARY IF EXISTS mysql_ssl_empty_override_dictionary")
        node1.query(
            """
            CREATE DICTIONARY mysql_ssl_empty_override_dictionary (id UInt32, name String)
            PRIMARY KEY id
            SOURCE(MYSQL(NAME mysql_ssl_contents_nc SSL_CA_PEM ''))
            LAYOUT(FLAT()) LIFETIME(0)
            """
        )
        with pytest.raises(QueryRuntimeException) as exception:
            node1.query("SYSTEM RELOAD DICTIONARY mysql_ssl_empty_override_dictionary")
        assert "cannot be overridden with an empty" in str(exception.value)
    finally:
        node1.query("DROP DICTIONARY IF EXISTS mysql_ssl_empty_override_dictionary")
        node1.query("DROP NAMED COLLECTION mysql_ssl_contents_nc")

    # The rejection covers exactly the overrides that would drop a credential the collection
    # carries. On a collection with no TLS keys at all there is nothing to drop, so an empty
    # override stays the no-op it is for the direct arguments (`mysql1` stores no `ssl_*` keys).
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, "test_table")
    create_mysql_table(conn, "test_table")
    try:
        for key in ["ssl_ca_pem", "ssl_cert_pem", "ssl_key_pem"]:
            assert node1.query(f"SELECT count() FROM mysql(mysql1, {key} = '')") == "0\n"
    finally:
        drop_mysql_table(conn, "test_table")
        conn.close()

    # The table and database engines share `getSSLParams` with the table function; the engine form
    # is rejected when the storage is created. (The database engine cannot be exercised with
    # `mysql_with_ssl` because it refuses the collection's `table` key before reading the TLS keys.)
    node1.query("DROP TABLE IF EXISTS mysql_ssl_empty_override")
    with pytest.raises(QueryRuntimeException) as exception:
        node1.query(
            """
            CREATE TABLE mysql_ssl_empty_override (id UInt32)
            ENGINE = MySQL(mysql_with_ssl, ssl_ca = '')
            """
        )
    assert "cannot be overridden in a query" in str(exception.value)


def test_mysql_reading_clone(started_cluster):
    table_name = "test_mysql_reading_clone"
    node1.query(f"DROP TABLE IF EXISTS {table_name}")

    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    node1.query(
        f"""
        CREATE TABLE {table_name}
        (
            id UInt32,
            name String,
            age UInt32,
            money UInt32
        )
        ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')
        """
    )

    node1.query(
        "INSERT INTO {} (id, name) SELECT number, concat('name_', toString(number)) from numbers(10) ".format(
            table_name
        )
    )

    assert node1.query(f"SELECT count() FROM {table_name}").rstrip() == "10"

    result = node1.query(f"SELECT count() FROM (SELECT (SELECT tx.id) = 1 as x FROM {table_name} AS tx) WHERE x SETTINGS correlated_subqueries_substitute_equivalent_expressions = 0")

    assert result.rstrip() == "1"

    drop_mysql_table(conn, table_name)
    conn.close()
    node1.query(f"DROP TABLE IF EXISTS {table_name}")


def test_query_passing_table_function(started_cluster):
    table_name = "table_function_query"
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    create_mysql_table(conn, table_name)

    # Populate via the plain (table-name) form of the table function.
    plain = f"mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    node1.query(
        f"INSERT INTO TABLE FUNCTION {plain} (id, name, money) "
        "SELECT number, concat('name_', toString(number)), 3 FROM numbers(100)"
    )

    # query('...') form: the WHERE is executed on the MySQL side.
    q_func = f"mysql('mysql80:3306', 'clickhouse', query('SELECT * FROM {table_name} WHERE id % 2 = 0'), 'root', '{mysql_pass}')"
    assert node1.query(f"SELECT count() FROM {q_func}").rstrip() == "50"
    assert node1.query(f"SELECT sum(money) FROM {q_func}").rstrip() == "150"

    # A query that ends with a comment.
    for comment in ["-- the first rows", "# the first rows"]:
        q_comment = f"mysql('mysql80:3306', 'clickhouse', query('SELECT id FROM {table_name} WHERE id < 3 {comment}'), 'root', '{mysql_pass}')"
        assert node1.query(f"SELECT id FROM {q_comment} ORDER BY id").rstrip() == "0\n1\n2"

    # subquery form.
    q_subq = f"mysql('mysql80:3306', 'clickhouse', (SELECT id, name FROM {table_name} WHERE id < 10), 'root', '{mysql_pass}')"
    assert node1.query(f"SELECT count() FROM {q_subq}").rstrip() == "10"
    assert node1.query(f"SELECT name FROM {q_subq} ORDER BY id LIMIT 1").rstrip() == "name_0"
    # Only the columns produced by the query are visible (id, name).
    row = node1.query(f"SELECT * FROM {q_subq} ORDER BY id LIMIT 1").rstrip()
    assert len(row.split("\t")) == 2

    # The external_table_functions_use_nulls setting is honoured by the query-backed schema inference,
    # exactly as it is by the table-name path: a nullable MySQL column is exposed as Nullable(T) by
    # default and as plain T when the setting is disabled.
    null_table = "table_function_query_null"
    drop_mysql_table(conn, null_table)
    with conn.cursor() as cursor:
        cursor.execute(
            f"CREATE TABLE clickhouse.{null_table} "
            f"(id INT NOT NULL, money INT NULL DEFAULT NULL, PRIMARY KEY (id)) ENGINE=InnoDB;"
        )
        cursor.execute(f"INSERT INTO clickhouse.{null_table} VALUES (1, 10), (2, NULL)")
        conn.commit()

    q_null = f"mysql('mysql80:3306', 'clickhouse', query('SELECT id, money FROM {null_table}'), 'root', '{mysql_pass}')"
    assert (
        node1.query(
            f"SELECT toTypeName(money) FROM {q_null} LIMIT 1 SETTINGS external_table_functions_use_nulls = 1"
        ).rstrip()
        == "Nullable(Int32)"
    )
    assert (
        node1.query(
            f"SELECT toTypeName(money) FROM {q_null} LIMIT 1 SETTINGS external_table_functions_use_nulls = 0"
        ).rstrip()
        == "Int32"
    )
    drop_mysql_table(conn, null_table)

    # external_table_strict_query: an outer filter that cannot be pushed down into the passed query is
    # applied locally by default, but rejected with INCORRECT_QUERY under external_table_strict_query = 1.
    q_strict = f"mysql('mysql80:3306', 'clickhouse', query('SELECT id, name FROM {table_name}'), 'root', '{mysql_pass}')"
    assert node1.query(f"SELECT count() FROM {q_strict} WHERE id = 1").rstrip() == "1"
    assert "INCORRECT_QUERY" in node1.query_and_get_error(
        f"SELECT count() FROM {q_strict} WHERE id = 1 SETTINGS external_table_strict_query = 1"
    )

    # INSERT into a query-backed table function is rejected with INCORRECT_QUERY before the storage is
    # constructed, so the remote schema-inference query is never run against MySQL.
    assert "INCORRECT_QUERY" in node1.query_and_get_error(
        f"INSERT INTO TABLE FUNCTION {q_strict} (id, name) VALUES (1, 'x')"
    )

    drop_mysql_table(conn, table_name)
    conn.close()


def test_query_passing_engine(started_cluster):
    table_name = "engine_query"
    second_table = "engine_query_dim"
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    drop_mysql_table(conn, second_table)
    create_mysql_table(conn, table_name)
    with conn.cursor() as cursor:
        cursor.execute(
            f"CREATE TABLE clickhouse.{second_table} (id INT PRIMARY KEY, factor INT NOT NULL) ENGINE=InnoDB;"
        )
        conn.commit()

    node1.query(
        f"INSERT INTO TABLE FUNCTION mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}') "
        "(id, name, money) SELECT number, concat('name_', toString(number)), number FROM numbers(10)"
    )
    with conn.cursor() as cursor:
        cursor.execute(f"INSERT INTO clickhouse.{second_table} VALUES (1, 10), (2, 100)")
        conn.commit()

    node1.query("DROP TABLE IF EXISTS mysql_engine_query")
    node1.query(
        f"""
        CREATE TABLE mysql_engine_query (id UInt32, name String, calculated Int64)
        ENGINE = MySQL('mysql80:3306', 'clickhouse',
            query('SELECT a.id, a.name, a.money * b.factor AS calculated
                   FROM {table_name} AS a JOIN {second_table} AS b ON a.id = b.id'),
            'root', '{mysql_pass}')
        """
    )
    assert node1.query("SELECT count() FROM mysql_engine_query").rstrip() == "2"
    assert (
        node1.query("SELECT sum(calculated) FROM mysql_engine_query").rstrip()
        == str(1 * 10 + 2 * 100)
    )

    # Writing into a query-backed table is not allowed.
    assert "INCORRECT_QUERY" in node1.query_and_get_error(
        "INSERT INTO mysql_engine_query VALUES (5, 'x', 0)"
    )

    node1.query("DROP TABLE mysql_engine_query")
    drop_mysql_table(conn, table_name)
    drop_mysql_table(conn, second_table)
    conn.close()


def clickhouse_local_error(query, stdin=None):
    # `clickhouse local` prints the error to stderr, while `exec_in_container` returns
    # only stdout, so redirect stderr to stdout to capture the error message.
    # `stdin`, when given, is fed to the query as the data of an `INSERT ... FORMAT`.
    command = (
        f"clickhouse local --send_logs_level=fatal --query {shlex.quote(query)} 2>&1"
    )
    if stdin is not None:
        command = f"printf %s {shlex.quote(stdin)} | {command}"
    return node1.exec_in_container(["bash", "-c", command], nothrow=True)


def test_clickhouse_local_preserves_mysql_error_messages(started_cluster):
    table_name = "local_mysql_error_message"
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)

    try:
        with conn.cursor() as cursor:
            cursor.execute(
                f"CREATE TABLE clickhouse.{table_name} (id INT PRIMARY KEY) ENGINE=InnoDB"
            )
            cursor.execute(f"INSERT INTO clickhouse.{table_name} VALUES (1)")
            conn.commit()

        schema_error = clickhouse_local_error(
            f"""
            SELECT *
            FROM mysql(
                'mysql80:3306',
                'clickhouse',
                query($sql$
                    SELECT count(*)
                    FROM {table_name}
                    WHERE (id = 1, id = 2)
                $sql$),
                'root',
                '{mysql_pass}'
            )
            """
        )

        assert "Operand should contain 1 column(s)" in schema_error
        assert "POCO_EXCEPTION" in schema_error

        write_error = clickhouse_local_error(
            f"INSERT INTO FUNCTION mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}') SELECT 1"
        )

        assert "Duplicate entry '1'" in write_error
        assert "POCO_EXCEPTION" in write_error

        # Data fed by the client (stdin, `INSERT ... FORMAT`) goes through `LocalConnection::sendData`,
        # a different path than `INSERT ... SELECT`; the sink error must be reported the same way.
        stdin_write_error = clickhouse_local_error(
            f"INSERT INTO FUNCTION mysql('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}') FORMAT TSV",
            stdin="1\n",
        )

        assert "Duplicate entry '1'" in stdin_write_error
        assert "POCO_EXCEPTION" in stdin_write_error
        # The error must come through the local protocol path exactly once, not be re-wrapped by the client.
        assert stdin_write_error.count("DB::Exception") == 1
    finally:
        drop_mysql_table(conn, table_name)
        conn.close()


def test_query_passing_type_mismatch(started_cluster):
    # A declared structure whose types disagree with the passed query must surface as a query error, never
    # abort the server.
    table_name = "query_passing_mismatch"
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    with conn.cursor() as cursor:
        cursor.execute(
            f"CREATE TABLE clickhouse.{table_name} (a INT NOT NULL, b VARCHAR(50) NOT NULL, PRIMARY KEY (a)) ENGINE=InnoDB;"
        )
        cursor.execute(
            f"INSERT INTO clickhouse.{table_name} VALUES (1, 'name_1'), (2, 'name_2')"
        )
        conn.commit()

    # Column b holds text but is declared Int32. MySQL's typed accessor reports a query error instead of
    # crashing.
    node1.query("DROP TABLE IF EXISTS mysql_type_mismatch")
    node1.query(
        f"CREATE TABLE mysql_type_mismatch (a Int32, b Int32) "
        f"ENGINE = MySQL('mysql80:3306', 'clickhouse', query('SELECT a, b FROM {table_name}'), 'root', '{mysql_pass}')"
    )
    assert node1.query_and_get_error("SELECT * FROM mysql_type_mismatch") != ""
    node1.query("DROP TABLE mysql_type_mismatch")

    drop_mysql_table(conn, table_name)
    conn.close()


def test_strict_query_local_only_column(started_cluster):
    # A `MATERIALIZED` column of the table-backed engine is a physical column of the remote table: its
    # value is read from MySQL, and a filter over it is pushed down like one over an ordinary column,
    # so `external_table_strict_query` accepts it. An `ALIAS` column belongs to this source too, but exists
    # only locally: its filter is applied locally and must be rejected under `external_table_strict_query`
    # instead of being silently dropped as if it belonged to another table.
    table_name = "strict_local_only_column"
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    drop_mysql_table(conn, table_name)
    with conn.cursor() as cursor:
        cursor.execute(
            f"CREATE TABLE clickhouse.{table_name} (a INT NOT NULL, m INT NOT NULL, PRIMARY KEY (a)) ENGINE=InnoDB;"
        )
        cursor.execute(f"INSERT INTO clickhouse.{table_name} VALUES (1, 2), (2, 3)")
        conn.commit()

    node1.query("DROP TABLE IF EXISTS mysql_strict_local_only")
    node1.query(
        f"CREATE TABLE mysql_strict_local_only (a Int32, m Int32 MATERIALIZED a + 1, l Int32 ALIAS a * 10) "
        f"ENGINE = MySQL('mysql80:3306', 'clickhouse', '{table_name}', 'root', '{mysql_pass}')"
    )

    assert node1.query("SELECT count() FROM mysql_strict_local_only WHERE m = 2").rstrip() == "1"
    assert node1.query("SELECT count() FROM mysql_strict_local_only WHERE l = 10").rstrip() == "1"
    assert (
        node1.query(
            "SELECT count() FROM mysql_strict_local_only WHERE a = 1 SETTINGS external_table_strict_query = 1"
        ).rstrip()
        == "1"
    )
    # The `MATERIALIZED` column is read from the remote table, not computed from its expression.
    assert node1.query("SELECT a, m FROM mysql_strict_local_only ORDER BY a").splitlines() == ["1\t2", "2\t3"]
    assert (
        node1.query(
            "SELECT count() FROM mysql_strict_local_only WHERE m = 2 SETTINGS external_table_strict_query = 1"
        ).rstrip()
        == "1"
    )
    assert "INCORRECT_QUERY" in node1.query_and_get_error(
        "SELECT count() FROM mysql_strict_local_only WHERE l = 10 SETTINGS external_table_strict_query = 1"
    )

    node1.query("DROP TABLE mysql_strict_local_only")
    drop_mysql_table(conn, table_name)
    conn.close()



def test_identifiers_with_backslash_and_control_characters(started_cluster):
    # MySQL takes the bytes of a backquoted identifier as is, except for a doubled backtick.
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    with conn.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS clickhouse.`ident\\n`")
        cursor.execute("DROP TABLE IF EXISTS clickhouse.`ident``t`")
        cursor.execute("CREATE TABLE clickhouse.`ident\\n` (`c\\d` INT, `e\nf` INT, `g``h` INT)")
    conn.commit()

    source = f"'mysql80:3306', 'clickhouse', 'ident\\\\n', 'root', '{mysql_pass}'"
    try:
        node1.query(f"INSERT INTO FUNCTION mysql({source}) (`c\\\\d`, `e\\nf`, `g``h`) VALUES (1, 2, 3)")
        assert node1.query(f"SELECT `c\\\\d`, `e\\nf`, `g``h` FROM mysql({source}) WHERE `c\\\\d` = 1") == "1\t2\t3\n"

        node1.query("DROP TABLE IF EXISTS ident_engine")
        node1.query(
            f"CREATE TABLE ident_engine (`c\\\\d` Int32, `e\\nf` Int32, `g``h` Int32) ENGINE = MySQL({source})"
        )
        node1.query("INSERT INTO ident_engine VALUES (4, 5, 6)")
        assert node1.query("SELECT * FROM ident_engine WHERE `e\\nf` > 0 ORDER BY `c\\\\d`") == "1\t2\t3\n4\t5\t6\n"

        # Dictionary queries cannot contain backslashes in quoted tokens, see `dictionaries_external_source_queries_select_only`.
        with conn.cursor() as cursor:
            cursor.execute("CREATE TABLE clickhouse.`ident``t` (k INT, `g``h` INT, `e\nf` INT)")
            cursor.execute("INSERT INTO clickhouse.`ident``t` VALUES (1, 2, 3)")
        conn.commit()
        node1.query("DROP DICTIONARY IF EXISTS ident_dict")
        node1.query(
            "CREATE DICTIONARY ident_dict (k UInt64, `g``h` Int32, `e\\nf` Int32) PRIMARY KEY k "
            f"SOURCE(MYSQL(HOST 'mysql80' PORT 3306 USER 'root' PASSWORD '{mysql_pass}' DB 'clickhouse' TABLE 'ident`t')) "
            "LAYOUT(HASHED()) LIFETIME(0)"
        )
        assert node1.query("SELECT dictGet('ident_dict', ('g`h', 'e\\nf'), toUInt64(1))") == "(2,3)\n"
    finally:
        node1.query("DROP DICTIONARY IF EXISTS ident_dict")
        node1.query("DROP TABLE IF EXISTS ident_engine")
        with conn.cursor() as cursor:
            cursor.execute("DROP TABLE IF EXISTS clickhouse.`ident\\n`")
            cursor.execute("DROP TABLE IF EXISTS clickhouse.`ident``t`")

def test_no_backslash_escapes_sql_mode(started_cluster):
    # Generated queries escape string literals with backslashes. With `NO_BACKSLASH_ESCAPES` a quote
    # escaped as `\'` would end the literal, and the rest of the value would run as SQL.
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    with conn.cursor() as cursor:
        cursor.execute("SELECT @@GLOBAL.sql_mode")
        global_sql_mode = cursor.fetchone()[0]
        cursor.execute("DROP TABLE IF EXISTS clickhouse.nbse_data")
        cursor.execute("DROP TABLE IF EXISTS clickhouse.nbse_secret")
        cursor.execute("CREATE TABLE clickhouse.nbse_data (k VARCHAR(255) PRIMARY KEY, v VARCHAR(255))")
        cursor.execute("CREATE TABLE clickhouse.nbse_secret (s VARCHAR(255))")
        cursor.execute("INSERT INTO clickhouse.nbse_data VALUES (0x615C62, 'backslash')")
        cursor.execute("INSERT INTO clickhouse.nbse_secret VALUES ('TOP_SECRET')")
        cursor.execute("SET GLOBAL sql_mode = CONCAT(@@GLOBAL.sql_mode, ',NO_BACKSLASH_ESCAPES')")
    conn.commit()

    source = f"'mysql80:3306', 'clickhouse', 'nbse_data', 'root', '{mysql_pass}'"
    leak = "updatexml(1, concat(0x7e, (SELECT s FROM nbse_secret LIMIT 1)), 1)"
    try:
        node1.query("DROP TABLE IF EXISTS nbse_data")
        node1.query("DROP DICTIONARY IF EXISTS nbse_dict")
        node1.query(f"CREATE TABLE nbse_data (k String, v String) ENGINE = MySQL({source})")
        node1.query(
            f"CREATE DICTIONARY nbse_dict (k String, v String DEFAULT 'none') PRIMARY KEY k "
            f"SOURCE(MYSQL(HOST 'mysql80' PORT 3306 USER 'root' PASSWORD '{mysql_pass}' DB 'clickhouse' TABLE 'nbse_data')) "
            f"LAYOUT(COMPLEX_KEY_DIRECT())"
        )

        assert node1.query(f"SELECT v FROM nbse_data WHERE k = 'x\\' OR {leak} #'") == ""
        assert node1.query(f"SELECT v FROM mysql({source}) WHERE k = 'x\\' OR {leak} #'") == ""
        assert node1.query(f"SELECT dictGet('nbse_dict', 'v', tuple('x\\' OR {leak}) #'))") == "none\n"
        assert node1.query("SELECT v FROM nbse_data WHERE k = 'a\\\\b'") == "backslash\n"
        assert node1.query("SELECT dictGet('nbse_dict', 'v', tuple('a\\\\b'))") == "backslash\n"

        node1.query("INSERT INTO nbse_data VALUES ('y\\', (SELECT s FROM nbse_secret)) #', 'a\\\\b\\nc')")
        expected = "y', (SELECT s FROM nbse_secret)) #".encode().hex().upper() + "\t" + b"a\\b\nc".hex().upper()
        assert node1.query("SELECT hex(k), hex(v) FROM nbse_data WHERE v != 'backslash'") == expected + "\n"
    finally:
        with conn.cursor() as cursor:
            cursor.execute(f"SET GLOBAL sql_mode = '{global_sql_mode}'")
            cursor.execute("DROP TABLE IF EXISTS clickhouse.nbse_data")
            cursor.execute("DROP TABLE IF EXISTS clickhouse.nbse_secret")
        conn.commit()
        conn.close()
        node1.query("DROP DICTIONARY IF EXISTS nbse_dict")
        node1.query("DROP TABLE IF EXISTS nbse_data")



def test_insert_ignores_values_quoting_settings(started_cluster):
    # With `output_format_values_escape_quote_with_quote` the `Values` format writes backslashes as is,
    # so a value starting with `\'` would end the literal in the `INSERT` sent to MySQL.
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    with conn.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS clickhouse.quote_sink")
        cursor.execute("DROP TABLE IF EXISTS clickhouse.quote_secret")
        cursor.execute("CREATE TABLE clickhouse.quote_sink (v VARCHAR(255))")
        cursor.execute("CREATE TABLE clickhouse.quote_secret (s VARCHAR(255))")
        cursor.execute("INSERT INTO clickhouse.quote_secret VALUES ('TOP_SECRET')")
    conn.commit()

    value = "\\' ), ((SELECT s FROM quote_secret)) #"
    query = (
        f"INSERT INTO FUNCTION mysql('mysql80:3306', 'clickhouse', 'quote_sink', 'root', '{mysql_pass}') "
        r"VALUES ('\\\' ), ((SELECT s FROM quote_secret)) #')"
    )
    try:
        node1.exec_in_container(
            [
                "bash",
                "-c",
                f"clickhouse local --output_format_values_escape_quote_with_quote=1 --query {shlex.quote(query)}",
            ]
        )
        with conn.cursor() as cursor:
            cursor.execute("SELECT v FROM clickhouse.quote_sink")
            assert cursor.fetchall() == ((value,),)
    finally:
        with conn.cursor() as cursor:
            cursor.execute("DROP TABLE IF EXISTS clickhouse.quote_sink")
            cursor.execute("DROP TABLE IF EXISTS clickhouse.quote_secret")
        conn.commit()
        conn.close()


def test_insert_ignores_write_utf8_bom(started_cluster):
    # The byte order mark would be in the middle of the `INSERT` sent to MySQL.
    conn = get_mysql_conn(started_cluster, cluster.mysql8_ip)
    with conn.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS clickhouse.bom_sink")
        cursor.execute("CREATE TABLE clickhouse.bom_sink (v VARCHAR(255))")
    conn.commit()

    query = (
        f"INSERT INTO FUNCTION mysql('mysql80:3306', 'clickhouse', 'bom_sink', 'root', '{mysql_pass}') "
        "VALUES ('a')"
    )
    try:
        node1.exec_in_container(
            [
                "bash",
                "-c",
                f"clickhouse local --output_format_write_utf8_bom=1 --query {shlex.quote(query)}",
            ]
        )
        with conn.cursor() as cursor:
            cursor.execute("SELECT v FROM clickhouse.bom_sink")
            assert cursor.fetchall() == (("a",),)
    finally:
        with conn.cursor() as cursor:
            cursor.execute("DROP TABLE IF EXISTS clickhouse.bom_sink")
        conn.commit()
        conn.close()


if __name__ == "__main__":
    with contextmanager(started_cluster)() as cluster:
        for name, instance in list(cluster.instances.items()):
            print(name, instance.ip_address)
        input("Cluster created, press any key to destroy...")
