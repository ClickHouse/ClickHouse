import datetime
import os
import pymongo
import pytest
import urllib

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import mongo_pass
from helpers.test_tools import TSV, wait_condition

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))


@pytest.fixture(scope="module")
def started_cluster(request):
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node",
            with_mongo=True,
            main_configs=["configs/named_collections.xml"],
            user_configs=["configs/users.xml"],
        )
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def get_mongo_connection(started_cluster, secure=False, with_credentials=True):
    if secure:
        return pymongo.MongoClient(
            f"mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@localhost:{started_cluster.mongo_secure_port}/?tls=true&tlsAllowInvalidCertificates=true&tlsAllowInvalidHostnames=true"
        )
    if with_credentials:
        return pymongo.MongoClient(
            f"mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@localhost:{started_cluster.mongo_port}"
        )

    return pymongo.MongoClient(
        "mongodb://localhost:{}".format(started_cluster.mongo_no_cred_port)
    )


def test_simple_select(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster)
    db = mongo_connection["test_simple_select"]
    try:
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    simple_mongo_table = db["simple_table"]
    data = []
    for i in range(0, 100):
        data.append({"key": i, "data": hex(i * i)})
    simple_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]
    assert (
        node.query(
            f"SELECT COUNT() FROM mongodb('mongo1:27017', 'test_simple_select', 'simple_table', 'root', '{mongo_pass}', structure='key UInt64, data String')"
        )
        == "100\n"
    )
    assert (
        node.query(
            f"SELECT sum(key) FROM mongodb('mongo1:27017', 'test_simple_select', 'simple_table', 'root', '{mongo_pass}', structure='key UInt64, data String')"
        )
        == str(sum(range(0, 100))) + "\n"
    )
    assert (
        node.query(
            f"SELECT sum(key) FROM mongodb('mongo1:27017', 'test_simple_select', 'simple_table', 'root', '{mongo_pass}', 'key UInt64, data String')"
        )
        == str(sum(range(0, 100))) + "\n"
    )

    assert (
        node.query(
            f"SELECT data FROM mongodb('mongo1:27017', 'test_simple_select', 'simple_table', 'root', '{mongo_pass}', structure='key UInt64, data String') WHERE key = 42"
        )
        == hex(42 * 42) + "\n"
    )
    simple_mongo_table.drop()


def test_simple_select_uri(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster)
    db = mongo_connection["test_simple_select_uri"]
    try:
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    simple_mongo_table = db["simple_table"]
    data = []
    for i in range(0, 100):
        data.append({"key": i, "data": hex(i * i)})
    simple_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]
    assert (
        node.query(
            f"SELECT COUNT() FROM mongodb('mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@mongo1:27017/test_simple_select_uri', 'simple_table', structure='key UInt64, data String')"
        )
        == "100\n"
    )
    assert (
        node.query(
            f"SELECT sum(key) FROM mongodb('mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@mongo1:27017/test_simple_select_uri', 'simple_table', structure='key UInt64, data String')"
        )
        == str(sum(range(0, 100))) + "\n"
    )
    assert (
        node.query(
            f"SELECT sum(key) FROM mongodb('mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@mongo1:27017/test_simple_select_uri', 'simple_table', 'key UInt64, data String')"
        )
        == str(sum(range(0, 100))) + "\n"
    )

    assert (
        node.query(
            f"SELECT data FROM mongodb('mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@mongo1:27017/test_simple_select_uri', 'simple_table', structure='key UInt64, data String') WHERE key = 42"
        )
        == hex(42 * 42) + "\n"
    )
    simple_mongo_table.drop()


def test_complex_data_type(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster)
    db = mongo_connection["test_complex_data_type"]
    try:
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    incomplete_mongo_table = db["complex_table"]
    data = []
    for i in range(0, 100):
        data.append({"key": i, "data": hex(i * i), "dict": {"a": i, "b": str(i)}})
    incomplete_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]

    assert (
        node.query(
            f"""
            SELECT COUNT()
            FROM mongodb('mongo1:27017',
                         'test_complex_data_type',
                         'complex_table',
                         'root',
                         '{mongo_pass}',
                         structure='key UInt64, data String, dict Map(UInt64, String)')"""
        )
        == "100\n"
    )
    assert (
        node.query(
            f"""
            SELECT sum(key)
            FROM mongodb('mongo1:27017',
                         'test_complex_data_type',
                         'complex_table',
                         'root',
                         '{mongo_pass}',
                         structure='key UInt64, data String, dict Map(UInt64, String)')"""
        )
        == str(sum(range(0, 100))) + "\n"
    )

    assert (
        node.query(
            f"""
            SELECT data
            FROM mongodb('mongo1:27017',
                         'test_complex_data_type',
                         'complex_table',
                         'root',
                         '{mongo_pass}',
                         structure='key UInt64, data String, dict Map(UInt64, String)')
            WHERE key = 42
            """
        )
        == hex(42 * 42) + "\n"
    )
    incomplete_mongo_table.drop()


def test_incorrect_data_type(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster)
    db = mongo_connection["test_incorrect_data_type"]
    try:
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    strange_mongo_table = db["strange_table"]
    data = []
    for i in range(0, 100):
        data.append({"key": i, "data": hex(i * i), "aaaa": "Hello"})
    strange_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]

    with pytest.raises(QueryRuntimeException):
        node.query(
            f"SELECT aaaa FROM mongodb('mongo1:27017', 'test_incorrect_data_type', 'strange_table', 'root', '{mongo_pass}', structure='key UInt64, data String')"
        )

    strange_mongo_table.drop()


def test_secure_connection(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster, secure=True)
    db = mongo_connection["test_secure_connection"]
    try:
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    simple_mongo_table = db["simple_table"]
    data = []
    for i in range(0, 100):
        data.append({"key": i, "data": hex(i * i)})
    simple_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]

    assert (
        node.query(
            f"""SELECT COUNT()
               FROM mongodb('mongo_secure:27017',
                            'test_secure_connection',
                            'simple_table',
                            'root',
                            '{mongo_pass}',
                            structure='key UInt64, data String',
                            options='tls=true&tlsAllowInvalidCertificates=true&tlsAllowInvalidHostnames=true')"""
        )
        == "100\n"
    )
    assert (
        node.query(
            f"""SELECT sum(key)
               FROM mongodb('mongo_secure:27017',
                            'test_secure_connection',
                            'simple_table',
                            'root',
                            '{mongo_pass}',
                            structure='key UInt64, data String',
                            options='tls=true&tlsAllowInvalidCertificates=true&tlsAllowInvalidHostnames=true')"""
        )
        == str(sum(range(0, 100))) + "\n"
    )
    assert (
        node.query(
            f"""SELECT sum(key)
               FROM mongodb('mongo_secure:27017',
                            'test_secure_connection',
                            'simple_table',
                            'root',
                            '{mongo_pass}',
                            'key UInt64, data String',
                            'tls=true&tlsAllowInvalidCertificates=true&tlsAllowInvalidHostnames=true')"""
        )
        == str(sum(range(0, 100))) + "\n"
    )

    assert (
        node.query(
            f"""SELECT data
               FROM mongodb('mongo_secure:27017',
                            'test_secure_connection',
                            'simple_table',
                            'root',
                            '{mongo_pass}',
                            'key UInt64, data String',
                            'tls=true&tlsAllowInvalidCertificates=true&tlsAllowInvalidHostnames=true')
               WHERE key = 42"""
        )
        == hex(42 * 42) + "\n"
    )
    simple_mongo_table.drop()


def test_secure_connection_with_validation(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster, secure=True)
    db = mongo_connection["test_secure_connection_with_validation"]
    try:
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    simple_mongo_table = db["simple_table"]
    data = []
    for i in range(0, 100):
        data.append({"key": i, "data": hex(i * i)})
    simple_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]
    with pytest.raises(QueryRuntimeException):
        node.query(
            f"""SELECT COUNT() FROM mongodb('mongo_secure:27017',
                   'test_secure_connection_with_validation',
                   'simple_table',
                   'root',
                   '{mongo_pass}',
                   structure='key UInt64, data String',
                   options='tls=true')"""
        )

    simple_mongo_table.drop()


def test_secure_connection_uri(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster, secure=True)
    db = mongo_connection["test_secure_connection_uri"]
    try:
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    simple_mongo_table = db["simple_table"]
    data = []
    for i in range(0, 100):
        data.append({"key": i, "data": hex(i * i)})
    simple_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]

    assert (
        node.query(
            f"""SELECT COUNT()
               FROM mongodb('mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@mongo_secure:27017/test_secure_connection_uri?tls=true&tlsAllowInvalidCertificates=true&tlsAllowInvalidHostnames=true',
                            'simple_table',
                            'key UInt64, data String')"""
        )
        == "100\n"
    )
    assert (
        node.query(
            f"""SELECT sum(key)
               FROM mongodb('mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@mongo_secure:27017/test_secure_connection_uri?tls=true&tlsAllowInvalidCertificates=true&tlsAllowInvalidHostnames=true',
                            'simple_table',
                            'key UInt64, data String')"""
        )
        == str(sum(range(0, 100))) + "\n"
    )
    assert (
        node.query(
            f"""SELECT sum(key)
               FROM mongodb('mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@mongo_secure:27017/test_secure_connection_uri?tls=true&tlsAllowInvalidCertificates=true&tlsAllowInvalidHostnames=true',
                            'simple_table',
                            'key UInt64, data String')"""
        )
        == str(sum(range(0, 100))) + "\n"
    )

    assert (
        node.query(
            f"""SELECT data
               FROM mongodb('mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@mongo_secure:27017/test_secure_connection_uri?tls=true&tlsAllowInvalidCertificates=true&tlsAllowInvalidHostnames=true',
                            'simple_table',
                            'key UInt64, data String')
               WHERE key = 42"""
        )
        == hex(42 * 42) + "\n"
    )
    simple_mongo_table.drop()


def test_no_credentials(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster, with_credentials=False)
    db = mongo_connection["test_no_credentials"]
    simple_mongo_table = db["simple_table"]
    data = []
    for i in range(0, 100):
        data.append({"key": i, "data": hex(i * i)})
    simple_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]
    assert (
        node.query(
            "SELECT count() FROM mongodb('mongo_no_cred:27017', 'test_no_credentials', 'simple_table', '', '', structure='key UInt64, data String')"
        )
        == "100\n"
    )
    simple_mongo_table.drop()


def test_auth_source(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster, with_credentials=False)
    admin_db = mongo_connection["admin"]
    try:
        admin_db.command(
            "createUser",
            "root",
            pwd=mongo_pass,
            roles=[{"role": "userAdminAnyDatabase", "db": "admin"}, "readWriteAnyDatabase"],
        )
    except pymongo.errors.OperationFailure:
        pass
    simple_mongo_table = admin_db["simple_table"]
    data = []
    for i in range(0, 50):
        data.append({"key": i, "data": hex(i * i)})
    simple_mongo_table.insert_many(data)
    db = mongo_connection["test_auth_source"]
    simple_mongo_table = db["simple_table"]
    data = []
    for i in range(0, 100):
        data.append({"key": i, "data": hex(i * i)})
    simple_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]
    with pytest.raises(QueryRuntimeException):
        node.query(
            f"SELECT count() FROM mongodb('mongo_no_cred:27017', 'test_auth_source', 'simple_table', 'root', '{mongo_pass}', structure='key UInt64, data String')"
        )

    assert (
        node.query(
            f"SELECT count() FROM mongodb('mongo_no_cred:27017', 'test_auth_source', 'simple_table', 'root', '{mongo_pass}', structure='key UInt64, data String', options='authSource=admin')"
        )
        == "100\n"
    )

    simple_mongo_table.drop()


def test_missing_columns(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster)
    db = mongo_connection["test_missing_columns"]
    try:
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    simple_mongo_table = db["simple_table"]
    data = []
    for i in range(0, 10):
        data.append({"key": i, "data": hex(i * i)})
    for i in range(0, 10):
        data.append({"key": i})
    simple_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]
    result = node.query(
        f"SELECT count() FROM mongodb('mongo1:27017', 'test_missing_columns', 'simple_table', 'root', '{mongo_pass}', structure='key UInt64, data Nullable(String)') WHERE isNull(data)"
    )
    assert result == "10\n"
    simple_mongo_table.drop()


def test_oid(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster)
    db = mongo_connection["test_oid"]
    db.command("dropAllUsersFromDatabase")
    db.command("createUser", "root", pwd="clickhouse", roles=["readWrite"])
    oid_mongo_table = db["oid_table"]
    inserted_result = oid_mongo_table.insert_many(
        [
            {"key": "oid1"},
            {"key": "oid2"},
            {"key": "oid3"},
        ]
    )
    ids = inserted_result.inserted_ids

    node = started_cluster.instances["node"]
    table_definitions = [
        "mongodb('mongo1:27017', 'test_oid', 'oid_table', 'root', 'clickhouse', '_id String, key String')",
        "mongodb('mongodb://root:clickhouse@mongo1:27017/test_oid', 'oid_table', '_id String, key String')",
    ]

    for table_definition in table_definitions:
        assert node.query(f"SELECT COUNT() FROM {table_definition}") == "3\n"

        assert node.query(f"SELECT _id FROM {table_definition} WHERE _id = '{str(ids[0])}'") == f"{str(ids[0])}\n"
        assert node.query(f"SELECT key FROM {table_definition} WHERE _id = '{str(ids[0])}'") == "oid1\n"
        assert (node.query(f"SELECT key FROM {table_definition} WHERE _id != '{str(ids[0])}' ORDER BY key") ==
                "oid2\noid3\n")
        assert (node.query(f"SELECT key FROM {table_definition} WHERE _id in ['{ids[0]}', '{ids[1]}'] ORDER BY key")
                == "oid1\noid2\n")
        assert (node.query(f"SELECT key FROM {table_definition} WHERE _id not in ['{ids[0]}', '{ids[1]}'] ORDER BY key")
                == "oid3\n")

        with pytest.raises(QueryRuntimeException):
            node.query(f"SELECT * FROM {table_definition} WHERE _id = 'not-oid'")
        with pytest.raises(QueryRuntimeException):
            node.query(f"SELECT * FROM {table_definition} WHERE _id != 'not-oid'")
        with pytest.raises(QueryRuntimeException):
            node.query(f"SELECT * FROM {table_definition} WHERE _id = 1234567")
        with pytest.raises(QueryRuntimeException):
            node.query(f"SELECT * FROM {table_definition} WHERE _id != 1234567")
        with pytest.raises(QueryRuntimeException):
            node.query(f"SELECT key FROM {table_definition} WHERE _id in ['{ids[0]}', 'not-oid']")
        with pytest.raises(QueryRuntimeException):
            node.query(f"SELECT key FROM {table_definition} WHERE _id not in ['{ids[0]}', 'not-oid']")
        with pytest.raises(QueryRuntimeException):
            node.query(f"SELECT key FROM {table_definition} WHERE _id in ['nope', 'not-oid']")
        with pytest.raises(QueryRuntimeException):
            node.query(f"SELECT key FROM {table_definition} WHERE _id not in ['nope', 'not-oid']")

    table_definition = ("mongodb('mongo1:27017', 'test_oid', 'oid_table', 'root', 'clickhouse', '_id String, key String', "
                        "'', 'key)")
    with pytest.raises(QueryRuntimeException):
        node.query(f"SELECT * FROM {table_definition} WHERE key = 'not-oid'")

    table_definition = ("mongodb('mongodb://root:clickhouse@mongo1:27017/test_oid', 'oid_table', '_id String, key String', "
                        "'key')")
    with pytest.raises(QueryRuntimeException):
        node.query(f"SELECT * FROM {table_definition} WHERE key = 'not-oid'")


    oid_mongo_table.drop()

def test_datetime_condition(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster, with_credentials=False)
    db = mongo_connection["test_datetime_condition"]
    datetime_mongo_table = db["datetime_mongo_table"]
    data = []

    data.append({"key": 0, "timestamp": datetime.datetime(2025, 1, 11, 0, 0, 0)})
    data.append({"key": 1, "timestamp": datetime.datetime(2025, 1, 15, 0, 0, 0)})
    data.append({"key": 2, "timestamp": datetime.datetime(2025, 1, 20, 0, 0, 0)})

    datetime_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]
    table_func = "mongodb('mongo_no_cred:27017', 'test_datetime_condition', 'datetime_mongo_table', '', '', structure='key UInt64, timestamp DateTime')"

    assert TSV(node.query(f"SELECT count(), any(toTypeName(timestamp)) FROM {table_func}")) == TSV("3\tDateTime\n")

    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp = '2025-01-11 00:00:00'")) == TSV("1\n")
    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp = toDateTime('2025-01-11 00:00:00')" )) == TSV("1\n")

    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp > '2025-01-11 00:00:00'")) == TSV("2\n")
    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp > toDateTime('2025-01-11 00:00:00')")) == TSV("2\n")

    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp > '2025-01-11 00:00:00' AND key = 2")) == TSV("1\n")
    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp > toDateTime('2025-01-11 00:00:00') AND key = 2")) == TSV("1\n")

    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp > '2025-01-11 00:00:00' OR key = 0")) == TSV("3\n")
    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp > toDateTime('2025-01-11 00:00:00') OR key = 0")) == TSV("3\n")

    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp IN '2025-01-11 00:00:00'")) == TSV("1\n")
    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp IN ('2025-01-11 00:00:00', '2025-01-15 00:00:00', '2025-01-30 00:00:00')")) == TSV("2\n")
    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE timestamp IN ['2025-01-11 00:00:00', '2025-01-15 00:00:00', '2025-01-30 00:00:00']")) == TSV("2\n")

    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE '2025-01-11 00:00:00' = timestamp")) == TSV("1\n")
    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE toDateTime('2025-01-11 00:00:00') = timestamp" )) == TSV("1\n")

    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE '2025-01-11 00:00:00' < timestamp")) == TSV("2\n")
    assert TSV(node.query(f"SELECT count() FROM {table_func} WHERE toDateTime('2025-01-11 00:00:00') < timestamp")) == TSV("2\n")

    datetime_mongo_table.drop()


def test_order_by_array_with_limit(started_cluster):
    client = get_mongo_connection(started_cluster, with_credentials=False)
    collection = client["test_order_by_array"]["arrays"]
    collection.drop()
    # The smallest and largest array elements both give a different first row from lexicographic order.
    collection.insert_many(
        [
            {"id": 1, "k": 0, "a": [2, 0]},
            {"id": 2, "k": 0, "a": [1, 9]},
            {"id": 3, "k": 0, "a": [1, 10]},
        ]
    )

    node = started_cluster.instances["node"]
    table = "mongodb('mongo_no_cred:27017', 'test_order_by_array', 'arrays', '', '', structure='id Int32, k Int32, a Array(Int32)')"
    assert node.query(f"SELECT id FROM {table} ORDER BY a LIMIT 1") == "2\n"
    assert node.query(f"SELECT id FROM {table} ORDER BY a DESC LIMIT 1") == "1\n"
    assert node.query(f"SELECT id FROM {table} ORDER BY k, a LIMIT 1") == "2\n"
    assert node.query(f"SELECT id FROM {table} ORDER BY a LIMIT 1 OFFSET 1") == "3\n"
    collection.drop()


def test_limit(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster, with_credentials=False)
    db = mongo_connection["test_limit"]
    group_by_limit_mongo_table = db["group_by_limit_mongo_table"]
    data = []

    for i in range(0, 100):
        data.append({"key": i % 10, "value": i})

    group_by_limit_mongo_table.insert_many(data)

    node = started_cluster.instances["node"]
    table_func = "mongodb('mongo_no_cred:27017', 'test_limit', 'group_by_limit_mongo_table', '', '', structure='key UInt64, value UInt64')"

    assert TSV(node.query(f"SELECT sum(value) FROM {table_func} GROUP BY key ORDER BY key LIMIT 1 SETTINGS mongodb_throw_on_unsupported_query = 0")) == TSV("450\n")
    assert TSV(node.query(f"SELECT value FROM {table_func} ORDER BY value LIMIT 5 SETTINGS mongodb_throw_on_unsupported_query = 1")) == TSV("0\n1\n2\n3\n4\n")
    assert TSV(node.query(f"SELECT value FROM {table_func} ORDER BY value LIMIT 5 OFFSET 5 SETTINGS mongodb_throw_on_unsupported_query = 1")) == TSV("5\n6\n7\n8\n9\n")

    group_by_limit_mongo_table.drop()


def test_named_collection(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster)
    db = mongo_connection["test_named_collection"]
    try:
        db.command("dropAllUsersFromDatabase")
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    simple_table = db["simple_table"]
    data = [{"key": 1, "data": "a"}, {"key": 2, "data": "b"}]
    simple_table.insert_many(data)

    node = started_cluster.instances["node"]
    # Use named collection 'mongo1_nc' (defined in configs/named_collections.xml) and override
    # database and collection via key-value arguments. This should be accepted and forwarded
    # to the storage configuration.
    result = node.query(
        "SELECT count() FROM mongodb(mongo1_nc, structure='key UInt64, data String')"
    )
    assert result == "2\n"

    simple_table.drop()

def test_named_collection_overrides(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster)
    db = mongo_connection["test_named_collection_overrides"]
    try:
        db.command("dropAllUsersFromDatabase")
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    override_table = db["override_collection"]
    data = [{"key": 1, "data": "a"}, {"key": 2, "data": "b"}]
    override_table.insert_many(data)

    node = started_cluster.instances["node"]
    # Use named collection 'mongo1_nc' (defined in configs/named_collections.xml) and override
    # database and collection via key-value arguments. This should be accepted and forwarded
    # to the storage configuration.
    result = node.query("SELECT sum(key) FROM mongodb(mongo1_nc, database = 'test_named_collection_overrides', collection = 'override_collection', structure='key UInt64, data String')")
    assert result == "3\n"

    override_table.drop()


def test_oid_columns_named_argument(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster)
    db = mongo_connection["test_oid_columns_named_argument"]
    try:
        db.command("createUser", "root", pwd=mongo_pass, roles=["readWrite"])
    except pymongo.errors.OperationFailure:
        pass
    oid_table = db["oid_table"]
    data = [{"key": i, "data": hex(i * i)} for i in range(0, 100)]
    oid_table.insert_many(data)

    node = started_cluster.instances["node"]
    # `oid_columns` passed as a named argument must be accepted. It used to be rejected with
    # BAD_ARGUMENTS ("Expected key-value defined argument") because the named-argument
    # allowlist in getKeyValueMongoDBArgument did not include `oid_columns`. Use the URI form,
    # where `oid_columns` follows `structure` directly (as documented).
    assert (
        node.query(
            f"SELECT count() FROM mongodb('mongodb://root:{urllib.parse.quote_plus(mongo_pass)}@mongo1:27017/test_oid_columns_named_argument', 'oid_table', structure='key UInt64, data String', oid_columns='_id')"
        )
        == "100\n"
    )

    # A named `oid_columns` must also take effect (not merely be accepted) in the `host:port`
    # form when `options` is omitted. The named argument is stripped to a positional value, so it
    # used to land in the `options` slot and be silently ignored. With `oid_columns='data'` the
    # `data` column is treated as an oid, so filtering by a non-oid string must raise.
    long_form = (
        "mongodb('mongo1:27017', 'test_oid_columns_named_argument', 'oid_table', 'root', "
        f"'{mongo_pass}', structure='key UInt64, data String', oid_columns='data')"
    )
    with pytest.raises(QueryRuntimeException):
        node.query(f"SELECT * FROM {long_form} WHERE data = 'not-oid'")

    # Sanity check: without `oid_columns`, `data` is a plain string column and the same filter
    # just matches no rows instead of raising. This confirms the failure above is caused by
    # `oid_columns` taking effect.
    plain_form = (
        "mongodb('mongo1:27017', 'test_oid_columns_named_argument', 'oid_table', 'root', "
        f"'{mongo_pass}', structure='key UInt64, data String')"
    )
    assert node.query(f"SELECT count() FROM {plain_form} WHERE data = 'not-oid'") == "0\n"

    # A named `options` combined with a positional `oid_columns` must keep both values in their
    # canonical slots. The positional `oid_columns` used to overwrite the `options` slot, so the
    # connection `options` were lost and `oid_columns` was never set. With a valid `options` and
    # the positional `'data'` bound to `oid_columns`, a plain count must still succeed (proving the
    # connection `options` survived) and filtering `data` by a non-oid string must raise (proving
    # the positional `oid_columns` took effect).
    mixed_form = (
        "mongodb('mongo1:27017', 'test_oid_columns_named_argument', 'oid_table', 'root', "
        f"'{mongo_pass}', structure='key UInt64, data String', options='connectTimeoutMS=20000', 'data')"
    )
    assert node.query(f"SELECT count() FROM {mixed_form}") == "100\n"
    with pytest.raises(QueryRuntimeException):
        node.query(f"SELECT * FROM {mixed_form} WHERE data = 'not-oid'")

    oid_table.drop()


def test_block_boundary(started_cluster):
    mongo_connection = get_mongo_connection(started_cluster, with_credentials=False)
    db = mongo_connection["test_block_boundary"]
    block_boundary_table = db["block_boundary_table"]
    block_boundary_table.insert_many([{"key": i} for i in range(0, 25)])

    node = started_cluster.instances["node"]
    table_func = "mongodb('mongo_no_cred:27017', 'test_block_boundary', 'block_boundary_table', '', '', structure='key UInt64')"

    # The document at each block boundary used to be returned twice.
    for max_block_size in [10, 25, 100]:
        assert TSV(node.query(f"SELECT count(), uniqExact(key) FROM {table_func} SETTINGS max_block_size = {max_block_size}")) == TSV("25\t25\n")

    block_boundary_table.drop()


@pytest.fixture(scope="module")
def malformed_cursor_batch_server(started_cluster):
    node = started_cluster.instances["node"]
    port_file = "/tmp/malformed_cursor_batch_server.port"
    node.copy_file_to_container(
        os.path.join(SCRIPT_DIR, "malformed_cursor_batch_server.py"),
        "/tmp/malformed_cursor_batch_server.py",
    )
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"rm -f {port_file}; python3 /tmp/malformed_cursor_batch_server.py {port_file}"
            " > /var/log/clickhouse-server/malformed_cursor_batch_server.log 2>&1",
        ],
        detach=True,
    )
    # The server binds to port 0 in the container of `node`, and writes the port to the port file when it listens.
    port = wait_condition(
        lambda: node.exec_in_container(
            ["bash", "-c", f"cat {port_file} 2>/dev/null"], nothrow=True
        ).strip(),
        lambda reply: reply.isdigit(),
        max_attempts=40,
        delay=0.5,
    )
    return f"127.0.0.1:{port}"


def test_malformed_cursor_batch(started_cluster, malformed_cursor_batch_server):
    # A MongoDB server that returned a malformed document in a cursor batch used to abort the ClickHouse server
    # (`BSON_ASSERT` in `_mongoc_cursor_response_read` of the C driver). Now the query fails with an exception
    # (upstream CDRIVER-6559 since 2.5.10).
    # The fake MongoDB server answers `find` and `getMore` with hand-encoded replies.
    # The collection name selects the reply.
    node = started_cluster.instances["node"]

    def select(collection):
        return (
            f"SELECT * FROM mongodb('{malformed_cursor_batch_server}', 'db', '{collection}', '', '', 'v String', "
            "'serverSelectionTimeoutMS=30000&socketTimeoutMS=30000')"
        )

    # The fake server is good enough for the driver when all documents are valid.
    assert node.query(select("valid")) == "hello\nhello\n"
    assert node.query(select("empty")) == ""

    for collection in [
        # Neither a short length nor a missing NUL terminator must abort the process.
        "short",
        "nonnul",
        # Reject a bad document after reading a valid one, even when the cursor is still open.
        "after_valid",
        # The same validation must apply to a `getMore` reply.
        "next_batch",
    ]:
        error = node.query_and_get_error(select(collection))
        assert "Invalid server reply: element of cursor batch is" in error, (collection, error)
        assert node.query("SELECT 1") == "1\n", collection
