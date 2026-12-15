import logging
import os
import time
import warnings

import pymysql
import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import mysql_pass
from helpers.test_tools import assert_eq_with_retry

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1",
    with_mysql8=True,
    dictionaries=["configs/dictionaries/simple_dictionary.xml"],
    main_configs=[
        "configs/ssl_conf.xml",
        "configs/client.xml",
        "configs/named_coll.xml",
        "configs/server.crt",
        "configs/server.key",
    ],
    user_configs=["configs/user_admin.xml", "configs/user_default.xml"],
)
node2 = cluster.add_instance(
    "node2",
    with_mysql8=True,
    dictionaries=["configs/dictionaries/simple_dictionary.xml"],
    main_configs=[
        "configs/dictionaries/lazy_load.xml",
        "configs/allow_remote_node.xml",
    ],
    user_configs=["configs/user_admin.xml", "configs/user_default.xml"],
)
node3 = cluster.add_instance(
    "node3",
    main_configs=["configs/allow_remote_node.xml"],
    dictionaries=[
        "configs/dictionaries/dictionary_with_conflict_name.xml",
        "configs/dictionaries/conflict_name_dictionary.xml",
    ],
    user_configs=["configs/user_admin.xml"],
)
node4 = cluster.add_instance(
    "node4",
    # The `default` user has a password here, and a dictionary that reads this server
    # without credentials does not authenticate as `default`:
    # see `test_clickhouse_local_without_credentials`.
    main_configs=["configs/dictionaries_use_sql_security.xml"],
    dictionaries=["configs/dictionaries/dictionary_without_credentials.xml"],
    user_configs=["configs/user_admin.xml", "configs/config_password.xml"],
)
node5 = cluster.add_instance(
    "node5",
    # Check that the cluster can start when the dictionary with the bad source query
    # was created using DDL
    clickhouse_path_dir="node5",
    main_configs=["configs/allow_remote_node.xml"],
    dictionaries=["configs/dictionaries/dictionary_with_insert_query.xml"],
    user_configs=["configs/user_admin.xml"],
)


def create_mysql_conn(user, password, hostname, port):
    logging.debug(
        "Created MySQL connection user:{}, password:{}, host:{}, port{}".format(
            user, password, hostname, port
        )
    )
    return pymysql.connect(user=user, password=password, host=hostname, port=port)


def execute_mysql_query(connection, query):
    logging.debug("Execute MySQL query:{}".format(query))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with connection.cursor() as cursor:
            cursor.execute(query)
        connection.commit()


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        for clickhouse in [node1, node2, node3, node4, node5]:
            clickhouse.query("CREATE DATABASE test", user="admin")
            clickhouse.query(
                "CREATE TABLE test.xml_dictionary_table (id UInt64, SomeValue1 UInt8, SomeValue2 String) ENGINE = MergeTree() ORDER BY id",
                user="admin",
            )
            clickhouse.query(
                "INSERT INTO test.xml_dictionary_table SELECT number, number % 23, hex(number) from numbers(1000)",
                user="admin",
            )
        yield cluster

    finally:
        cluster.shutdown()


@pytest.mark.parametrize(
    "clickhouse,name,layout",
    [
        pytest.param(
            node1,
            "complex_node1_hashed",
            "LAYOUT(COMPLEX_KEY_HASHED())",
            id="complex_node1_hashed",
        ),
        pytest.param(
            node1,
            "complex_node1_cache",
            "LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 10))",
            id="complex_node1_cache",
        ),
        pytest.param(
            node2,
            "complex_node2_hashed",
            "LAYOUT(COMPLEX_KEY_HASHED())",
            id="complex_node2_hashed",
        ),
        pytest.param(
            node2,
            "complex_node2_cache",
            "LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 10))",
            id="complex_node2_cache",
        ),
    ],
)
def test_create_and_select_mysql(started_cluster, clickhouse, name, layout):
    mysql_conn = create_mysql_conn(
        "root", mysql_pass, started_cluster.mysql8_ip, started_cluster.mysql8_port
    )
    execute_mysql_query(mysql_conn, "DROP DATABASE IF EXISTS create_and_select")
    execute_mysql_query(mysql_conn, "CREATE DATABASE create_and_select")
    execute_mysql_query(
        mysql_conn,
        "CREATE TABLE create_and_select.{} (key_field1 int, key_field2 bigint, value1 text, value2 float, PRIMARY KEY (key_field1, key_field2))".format(
            name
        ),
    )
    values = []
    for i in range(1000):
        values.append(
            "(" + ",".join([str(i), str(i * i), str(i) * 5, str(i * 3.14)]) + ")"
        )
    execute_mysql_query(
        mysql_conn,
        "INSERT INTO create_and_select.{} VALUES ".format(name) + ",".join(values),
    )

    clickhouse.query(
        f"""
    CREATE DICTIONARY default.{name} (
        key_field1 Int32,
        key_field2 Int64,
        value1 String DEFAULT 'xxx',
        value2 Float32 DEFAULT '42.42'
    )
    PRIMARY KEY key_field1, key_field2
    SOURCE(MYSQL(
        USER 'root'
        PASSWORD '{mysql_pass}'
        DB 'create_and_select'
        TABLE '{name}'
        REPLICA(PRIORITY 1 HOST '127.0.0.1' PORT 3333)
        REPLICA(PRIORITY 2 HOST 'mysql80' PORT 3306)
    ))
    {layout}
    LIFETIME(MIN 1 MAX 3)
    """
    )

    for i in range(172, 200):
        assert (
            clickhouse.query(
                "SELECT dictGetString('default.{}', 'value1', tuple(toInt32({}), toInt64({})))".format(
                    name, i, i * i
                )
            )
            == str(i) * 5 + "\n"
        )
        stroka = clickhouse.query(
            "SELECT dictGetFloat32('default.{}', 'value2', tuple(toInt32({}), toInt64({})))".format(
                name, i, i * i
            )
        ).strip()
        value = float(stroka)
        assert int(value) == int(i * 3.14)

    for i in range(1000):
        values.append(
            "(" + ",".join([str(i), str(i * i), str(i) * 3, str(i * 2.718)]) + ")"
        )
    execute_mysql_query(
        mysql_conn,
        "REPLACE INTO create_and_select.{} VALUES ".format(name) + ",".join(values),
    )

    clickhouse.query("SYSTEM RELOAD DICTIONARY 'default.{}'".format(name))

    for i in range(172, 200):
        assert (
            clickhouse.query(
                "SELECT dictGetString('default.{}', 'value1', tuple(toInt32({}), toInt64({})))".format(
                    name, i, i * i
                )
            )
            == str(i) * 3 + "\n"
        )
        string = clickhouse.query(
            "SELECT dictGetFloat32('default.{}', 'value2', tuple(toInt32({}), toInt64({})))".format(
                name, i, i * i
            )
        ).strip()
        value = float(string)
        assert int(value) == int(i * 2.718)

    clickhouse.query(
        "select dictGetUInt8('xml_dictionary', 'SomeValue1', toUInt64(17))"
    ) == "17\n"
    clickhouse.query(
        "select dictGetString('xml_dictionary', 'SomeValue2', toUInt64(977))"
    ) == str(hex(977))[2:] + "\n"
    clickhouse.query(f"drop dictionary default.{name}")


def test_restricted_database(started_cluster):
    for node in [node1, node2]:
        node.query("DROP DATABASE IF EXISTS restricted_db", user="admin")
        node.query("CREATE DATABASE restricted_db", user="admin")
        node.query(
            "CREATE TABLE restricted_db.table_in_restricted_db AS test.xml_dictionary_table",
            user="admin",
        )

    with pytest.raises(QueryRuntimeException):
        node1.query(
            """
        CREATE DICTIONARY restricted_db.some_dict(
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' TABLE 'table_in_restricted_db' DB 'restricted_db'))
        LIFETIME(MIN 1 MAX 10)
        """
        )

    with pytest.raises(QueryRuntimeException):
        node1.query(
            """
        CREATE DICTIONARY default.some_dict(
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' TABLE 'table_in_restricted_db' DB 'restricted_db'))
        LIFETIME(MIN 1 MAX 10)
        """
        )

        node1.query(
            "SELECT dictGetUInt8('default.some_dict', 'SomeValue1', toUInt64(17))"
        ) == "17\n"

    # with lazy load we don't need query to get exception
    with pytest.raises(QueryRuntimeException):
        node2.query(
            """
        CREATE DICTIONARY restricted_db.some_dict(
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' TABLE 'table_in_restricted_db' DB 'restricted_db'))
        LIFETIME(MIN 1 MAX 10)
        """
        )

    with pytest.raises(QueryRuntimeException):
        node2.query(
            """
        CREATE DICTIONARY default.some_dict(
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' TABLE 'table_in_restricted_db' DB 'restricted_db'))
        LIFETIME(MIN 1 MAX 10)
        """
        )
    for node in [node1, node2]:
        node.query("DROP DICTIONARY IF EXISTS default.some_dict", user="admin")
        node.query("DROP DATABASE restricted_db", user="admin")


def test_conflicting_name(started_cluster):
    assert (
        node3.query(
            "select dictGetUInt8('test.conflicting_dictionary', 'SomeValue1', toUInt64(17))"
        )
        == "17\n"
    )

    with pytest.raises(QueryRuntimeException):
        node3.query(
            """
        CREATE DICTIONARY test.conflicting_dictionary(
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' TABLE 'xml_dictionary_table' DB 'test'))
        LIFETIME(MIN 1 MAX 10)
        """
        )

    # old version still works
    node3.query(
        "select dictGetUInt8('test.conflicting_dictionary', 'SomeValue1', toUInt64(17))"
    ) == "17\n"


def test_with_insert_query(started_cluster):
    try:
        node5.query(
            """
        CREATE DICTIONARY test.ddl_dictionary_with_insert_query (
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(HOST 'localhost' PORT 9000 USER 'default' QUERY 'insert into test.xml_dictionary_table values (234432, 29, "htms")'))
        LIFETIME(MIN 0 MAX 0)
        """
        )
        assert "Invalid dictionary should not be created" and False
    except QueryRuntimeException as ex:
        assert "(SYNTAX_ERROR)" in str(ex)
        assert (
            "Syntax error (Query for ClickHouse dictionary test.ddl_dictionary_with_insert_query)"
            in str(ex)
        )

    try:
        node5.query(
            """
        SELECT dictGet('test.dictionary_with_insert_query', 'SomeValue1', 432234)
        """
        )
    except QueryRuntimeException as ex:
        assert "Only SELECT query can be used as a dictionary source" in str(ex)


def test_http_dictionary_restrictions(started_cluster):
    try:
        node3.query(
            """
        CREATE DICTIONARY test.restricted_http_dictionary (
            id UInt64,
            value String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(HTTP(URL 'http://somehost.net' FORMAT TabSeparated))
        LIFETIME(1)
        """
        )
        node3.query(
            "SELECT dictGetString('test.restricted_http_dictionary', 'value', toUInt64(1))"
        )
    except QueryRuntimeException as ex:
        assert "is not allowed in configuration file" in str(ex)
    node3.query("DROP DICTIONARY test.restricted_http_dictionary")


def test_file_dictionary_restrictions(started_cluster):
    try:
        node3.query(
            """
        CREATE DICTIONARY test.restricted_file_dictionary (
            id UInt64,
            value String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(FILE(PATH '/usr/bin/cat' FORMAT TabSeparated))
        LIFETIME(1)
        """
        )
        node3.query(
            "SELECT dictGetString('test.restricted_file_dictionary', 'value', toUInt64(1))"
        )
    except QueryRuntimeException as ex:
        assert "is not inside" in str(ex)
    node3.query("DROP DICTIONARY test.restricted_file_dictionary")


def test_dictionary_with_where(started_cluster):
    mysql_conn = create_mysql_conn(
        "root", mysql_pass, started_cluster.mysql8_ip, started_cluster.mysql8_port
    )
    execute_mysql_query(
        mysql_conn, "DROP DATABASE IF EXISTS dictionary_with_where"
    )
    execute_mysql_query(
        mysql_conn, "CREATE DATABASE dictionary_with_where"
    )
    execute_mysql_query(
        mysql_conn,
        "CREATE TABLE dictionary_with_where.special_table (key_field1 int, value1 text, PRIMARY KEY (key_field1))",
    )
    execute_mysql_query(
        mysql_conn,
        "INSERT INTO dictionary_with_where.special_table VALUES (1, 'abcabc'), (2, 'qweqwe')",
    )

    node1.query(
        f"""
    CREATE DICTIONARY default.special_dict (
        key_field1 Int32,
        value1 String DEFAULT 'xxx'
    )
    PRIMARY KEY key_field1
    SOURCE(MYSQL(
        USER 'root'
        PASSWORD '{mysql_pass}'
        DB 'dictionary_with_where'
        TABLE 'special_table'
        REPLICA(PRIORITY 1 HOST 'mysql80' PORT 3306)
        WHERE 'value1 = \\'qweqwe\\' OR value1 = \\'it\\'\\'s ㈲\\''
    ))
    LAYOUT(FLAT())
    LIFETIME(MIN 1 MAX 3)
    """
    )

    node1.query("SYSTEM RELOAD DICTIONARY default.special_dict")

    assert (
        node1.query(
            "SELECT dictGetString('default.special_dict', 'value1', toUInt64(2))"
        )
        == "qweqwe\n"
    )
    node1.query("DROP DICTIONARY default.special_dict")
    execute_mysql_query(mysql_conn, "DROP TABLE dictionary_with_where.special_table")
    execute_mysql_query(mysql_conn, "DROP DATABASE dictionary_with_where")


def test_clickhouse_remote(started_cluster):
    with pytest.raises(QueryRuntimeException):
        node3.query(
            """
        CREATE DICTIONARY test.clickhouse_remote(
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(HOST 'node4' PORT 9000 USER 'default' TABLE 'xml_dictionary_table' DB 'test'))
        LIFETIME(MIN 1 MAX 10)
        """
        )
        for i in range(5):
            node3.query("system reload dictionary test.clickhouse_remote")
            time.sleep(0.5)

    node3.query("detach dictionary if exists test.clickhouse_remote")

    with pytest.raises(QueryRuntimeException):
        node3.query(
            """
            CREATE DICTIONARY test.clickhouse_remote(
                id UInt64,
                SomeValue1 UInt8,
                SomeValue2 String
            )
            PRIMARY KEY id
            LAYOUT(FLAT())
            SOURCE(CLICKHOUSE(HOST 'node4' PORT 9000 USER 'default' PASSWORD 'default' TABLE 'xml_dictionary_table' DB 'test'))
            LIFETIME(MIN 1 MAX 10)
            """
        )

    node3.query("attach dictionary test.clickhouse_remote")
    node3.query("drop dictionary test.clickhouse_remote")

    node3.query(
        """
        CREATE DICTIONARY test.clickhouse_remote(
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(HOST 'node4' PORT 9000 USER 'default' PASSWORD 'default' TABLE 'xml_dictionary_table' DB 'test'))
        LIFETIME(MIN 1 MAX 10)
        """
    )

    node3.query(
        "select dictGetUInt8('test.clickhouse_remote', 'SomeValue1', toUInt64(17))"
    ) == "17\n"


# https://github.com/ClickHouse/ClickHouse/issues/48597
def test_clickhouse_remote_same_name(started_cluster):
    # A dictionary must not read itself, but that can only happen when the source is this very server.
    # A table on another server that merely happens to share the dictionary's database and table name
    # is a different object, and reading it is exactly what the dictionary is for.
    node4.query("DROP TABLE IF EXISTS test.same_name", user="admin")
    node4.query(
        "CREATE TABLE test.same_name (id UInt64, SomeValue1 UInt8, SomeValue2 String) ENGINE = MergeTree() ORDER BY id",
        user="admin",
    )
    node4.query("INSERT INTO test.same_name VALUES (17, 17, 'remote')", user="admin")

    node3.query("DROP DICTIONARY IF EXISTS test.same_name", user="admin")
    node3.query(
        """
        CREATE DICTIONARY test.same_name(
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(HOST 'node4' PORT 9000 USER 'default' PASSWORD 'default' TABLE 'same_name' DB 'test'))
        LIFETIME(MIN 1 MAX 10)
        """,
        user="admin",
    )

    assert (
        node3.query(
            "SELECT dictGetUInt8('test.same_name', 'SomeValue1', toUInt64(17))",
            user="admin",
        )
        == "17\n"
    )

    # A source on the local server that names the dictionary itself is still refused.
    node3.query("DROP DICTIONARY IF EXISTS test.self_reference", user="admin")
    node3.query(
        """
        CREATE DICTIONARY test.self_reference(
            id UInt64,
            SomeValue1 UInt8,
            SomeValue2 String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(TABLE 'self_reference' DB 'test'))
        LIFETIME(MIN 1 MAX 10)
        """,
        user="admin",
    )
    with pytest.raises(QueryRuntimeException, match="cannot be dictionary table"):
        node3.query(
            "SELECT dictGetUInt8('test.self_reference', 'SomeValue1', toUInt64(17))",
            user="admin",
        )

    node3.query("DROP DICTIONARY test.same_name", user="admin")
    node3.query("DROP DICTIONARY test.self_reference", user="admin")
    node4.query("DROP TABLE test.same_name", user="admin")


# https://github.com/ClickHouse/ClickHouse/issues/38450
#  suggests placing 'secure' in named_collections
def test_secure(started_cluster):
    # `CREATE DICTIONARY` with a named collection requires `NAMED COLLECTION` on it, which only `admin` has
    node1.query("DROP TABLE IF EXISTS test.foo_dict")
    node1.query("CREATE TABLE test.foo_dict(`id` UInt64, `value` String) ENGINE = Log")
    node1.query("INSERT INTO test.foo_dict values (1, 'value1')")

    # No named collection, secure is set in DDL
    node1.query("DROP DICTIONARY IF EXISTS test.clickhouse_secure")
    node1.query(
        """
        CREATE DICTIONARY test.clickhouse_secure(
            id UInt64,
            value String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(
            HOST 'localhost'
            PORT 9440 USER 'default'
            TABLE 'foo_dict' DB 'test'
            SECURE 1
            ))
        LIFETIME(MIN 1 MAX 10)
            """
    )
    value = node1.query(
        "SELECT dictGet('test.clickhouse_secure', 'value', toUInt64(1))"
    )
    assert value == "value1\n"

    # Secure set in named collection
    node1.query("DROP DICTIONARY IF EXISTS test.clickhouse_secure")
    node1.query(
        """
        CREATE DICTIONARY test.clickhouse_secure(
            id UInt64,
            value String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(
            NAME 'nc_secure_1'
            TABLE 'foo_dict' DB 'test'
            ))
        LIFETIME(MIN 1 MAX 10)
            """,
        user="admin",
    )
    value = node1.query(
        "SELECT dictGet('test.clickhouse_secure', 'value', toUInt64(1))"
    )
    assert value == "value1\n"

    # Secure is not set
    node1.query("DROP DICTIONARY IF EXISTS test.clickhouse_secure")
    node1.query(
        """
        CREATE DICTIONARY test.clickhouse_secure(
            id UInt64,
            value String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(
            NAME 'nc_no_secure'
            TABLE 'foo_dict' DB 'test'
            ))
        LIFETIME(MIN 1 MAX 10)
            """,
        user="admin",
    )
    with pytest.raises(QueryRuntimeException) as excinfo:
        node1.query("SELECT dictGet('test.clickhouse_secure', 'value', toUInt64(1))")
    error = str(excinfo.value)
    assert (
        "Unexpected packet from server localhost:9440" in error
        or "Connection reset by peer" in error
    )

    # Secure is set to 0 in named collection
    node1.query("DROP DICTIONARY IF EXISTS test.clickhouse_secure")
    node1.query(
        """
        CREATE DICTIONARY test.clickhouse_secure(
            id UInt64,
            value String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(
            NAME 'nc_secure_0'
            TABLE 'foo_dict' DB 'test'
            ))
        LIFETIME(MIN 1 MAX 10)
            """,
        user="admin",
    )
    with pytest.raises(QueryRuntimeException) as excinfo:
        node1.query("SELECT dictGet('test.clickhouse_secure', 'value', toUInt64(1))")
    error = str(excinfo.value)
    assert (
        "Unexpected packet from server localhost:9440" in error
        or "Connection reset by peer" in error
    )

    # Secure is set to 0 in named collection and in 1 in DDL
    node1.query("DROP DICTIONARY IF EXISTS test.clickhouse_secure")
    create_with_override = """
        CREATE DICTIONARY test.clickhouse_secure(
            id UInt64,
            value String
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(
            NAME 'nc_secure_0'
            TABLE 'foo_dict' DB 'test'
            SECURE 1
            ))
        LIFETIME(MIN 1 MAX 10)
            """
    # A named collection requires `NAMED COLLECTION` on it, and overriding a stored key `SHOW NAMED COLLECTIONS SECRETS`:
    # `default` has neither, `admin` has both
    assert "ACCESS_DENIED" in node1.query_and_get_error(create_with_override)
    node1.query(create_with_override, user="admin")
    value = node1.query(
        "SELECT dictGet('test.clickhouse_secure', 'value', toUInt64(1))"
    )
    assert value == "value1\n"

    node1.query("DROP DICTIONARY test.clickhouse_secure")
    node1.query("DROP TABLE test.foo_dict")


def test_named_collection(started_cluster):
    node1.query(
        """
        CREATE DICTIONARY test.clickhouse_named_collection(
            id UInt64,
            SomeValue1 UInt8
        )
        PRIMARY KEY id
        LAYOUT(FLAT())
        SOURCE(CLICKHOUSE(NAME click1))
        LIFETIME(MIN 1 MAX 10)
        """,
        user="admin",
    )

    node1.query(
        "select dictGetUInt8('test.clickhouse_named_collection', 'SomeValue1', toUInt64(23))"
    ) == "0\n"

    node1.query("DROP DICTIONARY test.clickhouse_named_collection")


def test_clickhouse_local_without_credentials(started_cluster):
    # On node4 the `default` user has a password, so a dictionary that reads this server
    # without `user` and `password` could not authenticate as `default` with an empty
    # password. With `dictionaries_without_credentials_use_sql_security` enabled in
    # `access_control_improvements`, nobody authenticates.
    as_default = {"user": "default", "password": "default"}
    get = "SELECT dictGet('{}', 'SomeValue2', toUInt64(17))"
    create = """
        CREATE OR REPLACE DICTIONARY test.{}
        (id UInt64, SomeValue1 UInt8, SomeValue2 String)
        PRIMARY KEY id LAYOUT(DIRECT())
        SOURCE(CLICKHOUSE({} TABLE 'xml_dictionary_table' DB 'test'))
        """

    node4.query("DROP DICTIONARY IF EXISTS test.without_credentials SYNC", **as_default)
    node4.query("DROP DICTIONARY IF EXISTS test.with_credentials SYNC", **as_default)
    node4.query("DROP USER IF EXISTS dictionary_creator", **as_default)

    # A dictionary from a configuration file has no creator: it reads without a user.
    assert (
        node4.query(get.format("xml_dictionary_without_credentials"), **as_default)
        == "11\n"
    )

    # A dictionary created by a query reads its source as the user who created it.
    node4.query("CREATE USER dictionary_creator", **as_default)
    node4.query(
        "GRANT CREATE DICTIONARY, DROP DICTIONARY, dictGet ON test.* "
        "TO dictionary_creator",
        **as_default,
    )
    node4.query(
        "GRANT SELECT ON test.xml_dictionary_table TO dictionary_creator",
        **as_default,
    )
    node4.query(create.format("without_credentials", ""), user="dictionary_creator")
    assert "DEFINER = dictionary_creator SQL SECURITY DEFINER" in node4.query(
        "SHOW CREATE DICTIONARY test.without_credentials", **as_default
    )
    assert node4.query(get.format("test.without_credentials"), **as_default) == "11\n"

    node4.query(
        "REVOKE SELECT ON test.xml_dictionary_table FROM dictionary_creator",
        **as_default,
    )
    assert "ACCESS_DENIED" in node4.query_and_get_error(
        get.format("test.without_credentials"), **as_default
    )

    # A source with credentials authenticates as before.
    node4.query(create.format("with_credentials", "USER 'default'"), **as_default)
    assert "AUTHENTICATION_FAILED" in node4.query_and_get_error(
        get.format("test.with_credentials"), **as_default
    )
    node4.query(
        create.format("with_credentials", "USER 'default' PASSWORD 'default'"),
        **as_default,
    )
    assert node4.query(get.format("test.with_credentials"), **as_default) == "11\n"

    node4.query("DROP DICTIONARY test.without_credentials SYNC", **as_default)
    node4.query("DROP DICTIONARY test.with_credentials SYNC", **as_default)
    node4.query("DROP USER dictionary_creator", **as_default)


# The periodic updater of dictionaries wakes every 5 seconds, so a check with `LIFETIME(1)` can take that long.
DICTIONARY_UPDATE_RETRIES = {"retry_count": 60, "sleep_time": 1}


def test_clickhouse_remote_invalidate_query(started_cluster):
    # The source is on another server, so the invalidate query is sent through `RemoteQueryExecutor`,
    # and the structure of its result is unknown in advance.
    as_default = {"user": "default", "password": "default"}
    dict_info = "FROM system.dictionaries WHERE database = 'test' AND name = 'invalidate_query_dict'"
    # Invalidate queries seen by the source server.
    checks = (
        "SELECT count() FROM system.query_log WHERE type != 'QueryStart' "
        "AND query LIKE 'SELECT max(upd) FROM test.invalidate_query_src%'"
    )

    def count_checks():
        node4.query("SYSTEM FLUSH LOGS query_log", **as_default)
        return int(node4.query(checks, **as_default))

    node3.query("DROP DICTIONARY IF EXISTS test.invalidate_query_dict SYNC")
    node4.query("DROP TABLE IF EXISTS test.invalidate_query_src SYNC", **as_default)
    try:
        node4.query(
            "CREATE TABLE test.invalidate_query_src (id UInt64, val String, upd DateTime) ENGINE = Memory",
            **as_default,
        )
        node4.query(
            "INSERT INTO test.invalidate_query_src VALUES (1, 'a', '2020-01-01 00:00:00')",
            **as_default,
        )
        node3.query(
            """
            CREATE DICTIONARY test.invalidate_query_dict (id UInt64, val String)
            PRIMARY KEY id
            SOURCE(CLICKHOUSE(HOST 'node4' PORT 9000 USER 'default' PASSWORD 'default' DB 'test'
                TABLE 'invalidate_query_src' INVALIDATE_QUERY 'SELECT max(upd) FROM test.invalidate_query_src'))
            LAYOUT(FLAT())
            LIFETIME(1)
            """
        )
        assert (
            node3.query(
                "SELECT dictGet('test.invalidate_query_dict', 'val', toUInt64(1))"
            )
            == "a\n"
        )

        # The first periodic check always reloads: there is no previous invalidate query response to compare with.
        # The reloaded dictionary is a new object, so its `query_count` is 0 again (the `dictGet` above made it 1).
        assert_eq_with_retry(
            node3, f"SELECT query_count {dict_info}", "0", **DICTIONARY_UPDATE_RETRIES
        )

        # A new row that does not change the invalidate query result.
        node4.query(
            "INSERT INTO test.invalidate_query_src VALUES (2, 'b', '2019-01-01 00:00:00')",
            **as_default,
        )
        c0 = count_checks()
        for _ in range(DICTIONARY_UPDATE_RETRIES["retry_count"]):
            if count_checks() >= c0 + 2:
                break
            time.sleep(DICTIONARY_UPDATE_RETRIES["sleep_time"])
        assert count_checks() >= c0 + 2
        # Two checks have passed since the insert, the dictionary must not have been reloaded.
        assert (
            node3.query("SELECT dictHas('test.invalidate_query_dict', toUInt64(2))")
            == "0\n"
        )

        # A new row that changes the invalidate query result.
        node4.query(
            "INSERT INTO test.invalidate_query_src VALUES (3, 'c', '2021-01-01 00:00:00')",
            **as_default,
        )
        assert_eq_with_retry(
            node3,
            "SELECT dictHas('test.invalidate_query_dict', toUInt64(3))",
            "1",
            **DICTIONARY_UPDATE_RETRIES,
        )
        assert (
            node3.query(
                "SELECT dictGet('test.invalidate_query_dict', 'val', toUInt64(2)), "
                "dictGet('test.invalidate_query_dict', 'val', toUInt64(3))"
            )
            == "b\tc\n"
        )
        assert node3.query(f"SELECT last_exception {dict_info}") == "\n"
    finally:
        node3.query("DROP DICTIONARY IF EXISTS test.invalidate_query_dict SYNC")
        node4.query("DROP TABLE IF EXISTS test.invalidate_query_src SYNC", **as_default)


def test_clickhouse_remote_invalidate_query_sparse_column(started_cluster):
    # The result of an invalidate query is not always a full column: a column of a `MergeTree` table with many
    # default values is read as a sparse column. The result was written to text by the serialization of the type,
    # which works only with a full column, and the first periodic check of the dictionary ended in a segmentation
    # fault. Here the invalidate query is sent to another server through `RemoteQueryExecutor`.
    as_default = {"user": "default", "password": "default"}
    dict_info = "FROM system.dictionaries WHERE database = 'test' AND name = 'sparse_invalidate_dict'"

    node3.query("DROP DICTIONARY IF EXISTS test.sparse_invalidate_dict SYNC")
    node4.query("DROP TABLE IF EXISTS test.sparse_invalidate_src SYNC", **as_default)
    try:
        node4.query(
            """
            CREATE TABLE test.sparse_invalidate_src (id UInt64, val String, tag String, pair Tuple(String, UInt64))
            ENGINE = MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5
            """,
            **as_default,
        )
        node4.query(
            "INSERT INTO test.sparse_invalidate_src SELECT number, 'v' || number, if(number = 0, 'first', ''), "
            "(if(number = 0, 'first', ''), 0) FROM numbers(1000)",
            **as_default,
        )
        # The column `tag` is sparse.
        assert (
            node4.query(
                "SELECT serialization_kind FROM system.parts_columns WHERE database = 'test' "
                "AND table = 'sparse_invalidate_src' AND active AND column = 'tag'",
                **as_default,
            )
            == "Sparse\n"
        )

        node3.query(
            """
            CREATE DICTIONARY test.sparse_invalidate_dict (id UInt64, val String)
            PRIMARY KEY id
            SOURCE(CLICKHOUSE(HOST 'node4' PORT 9000 USER 'default' PASSWORD 'default' DB 'test'
                TABLE 'sparse_invalidate_src' INVALIDATE_QUERY 'SELECT tag FROM test.sparse_invalidate_src LIMIT 1'))
            LAYOUT(FLAT())
            LIFETIME(1)
            """
        )
        assert (
            node3.query(
                "SELECT dictGet('test.sparse_invalidate_dict', 'val', toUInt64(1))"
            )
            == "v1\n"
        )

        # The first periodic check always reloads: there is no previous response of the invalidate query to compare
        # with. The reloaded dictionary is a new object, so its `query_count` is 0 again (the `dictGet` above made it 1).
        assert_eq_with_retry(
            node3, f"SELECT query_count {dict_info}", "0", **DICTIONARY_UPDATE_RETRIES
        )
        assert (
            node3.query(f"SELECT status, query_count, last_exception {dict_info}")
            == "LOADED\t0\t\n"
        )
        assert (
            node3.query(
                "SELECT dictGet('test.sparse_invalidate_dict', 'val', toUInt64(2))"
            )
            == "v2\n"
        )
    finally:
        node3.query("DROP DICTIONARY IF EXISTS test.sparse_invalidate_dict SYNC")
        node4.query(
            "DROP TABLE IF EXISTS test.sparse_invalidate_src SYNC", **as_default
        )
