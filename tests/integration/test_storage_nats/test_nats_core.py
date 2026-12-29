import asyncio
import io
import json
import logging
import random
import threading
import time
import uuid

import avro.datafile
import avro.io
import nats
import pytest
from google.protobuf.internal.encoder import _VarintBytes

from helpers.cluster import ClickHouseCluster, nats_connect_ssl
from helpers.config_cluster import nats_user, nats_pass
from helpers.network import PartitionManager
from helpers.test_tools import TSV

from . import common as nats_helpers
from . import nats_pb2

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=[
        "configs/nats.xml",
        "configs/macros.xml",
        "configs/named_collection.xml",
    ],
    user_configs=["configs/users.xml"],
    with_nats=True,
    clickhouse_path_dir="clickhouse_path",
)

# Helpers

async def publish_messages(cluster_inst, subject, messages=(), bytes=None):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    for message in messages:
        await nc.publish(subject, message.encode())
    if bytes is not None:
        await nc.publish(subject, bytes)
    await nc.flush()
    logging.debug("Finished publishing to " + subject)

    await nc.close()


# Fixtures


@pytest.fixture(scope="module")
def nats_cluster():
    try:
        cluster.start()
        logging.debug("nats_id is {}".format(instance.cluster.nats_docker_id))

        yield cluster

    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def nats_setup_teardown():
    logging.debug("NATS is available - running test")

    instance.query("DROP DATABASE IF EXISTS test SYNC")
    instance.query("CREATE DATABASE test")

    yield  # run test

    instance.query("DROP DATABASE test")


# Tests

def test_nats_select_empty(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'empty',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        """
    )

    nats_helpers.wait_for_table_is_ready(instance, "test.nats")
    assert int(instance.query("SELECT count() FROM test.nats")) == 0


def test_nats_select(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'select',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "select", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_json_without_delimiter(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'json',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = ""
    for i in range(25):
        messages += json.dumps({"key": i, "value": i}) + "\n"

    all_messages = [messages]
    asyncio.run(publish_messages(nats_cluster, "json", all_messages))

    messages = ""
    for i in range(25, 50):
        messages += json.dumps({"key": i, "value": i}) + "\n"
    all_messages = [messages]
    asyncio.run(publish_messages(nats_cluster, "json", all_messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_csv_with_delimiter(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'csv',
                     nats_format = 'CSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = []
    for i in range(50):
        messages.append("{i}, {i}".format(i=i))

    asyncio.run(publish_messages(nats_cluster, "csv", messages))
    time.sleep(1)

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_tsv_with_delimiter(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'tsv',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = []
    for i in range(50):
        messages.append("{i}\t{i}".format(i=i))

    asyncio.run(publish_messages(nats_cluster, "tsv", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")

#


def test_nats_macros(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = '{nats_url}',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = '{nats_subjects}',
                     nats_format = '{nats_format}';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    message = ""
    for i in range(50):
        message += json.dumps({"key": i, "value": i}) + "\n"
    asyncio.run(publish_messages(nats_cluster, "test_subject", [message]))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_materialized_view(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'mv',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view1 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE TABLE test.view2 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer1 TO test.view1 AS
            SELECT * FROM test.nats;
        CREATE MATERIALIZED VIEW test.consumer2 TO test.view2 AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "mv", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view1 ORDER BY key")
    nats_helpers.check_query_result(instance, "SELECT * FROM test.view2 ORDER BY key")


def test_nats_materialized_view_with_subquery(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'mvsq',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM (SELECT * FROM test.nats);
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "mvsq", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_materialized_column(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64, value2 UInt64 MATERIALIZED value + 1,
                                _subject String MATERIALIZED concat('computed-', toString(key)))
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'mvmaterialized',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n'
            SQL SECURITY DEFINER;
        CREATE TABLE test.view1 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE TABLE test.view2 (key UInt64, value UInt64, value2 UInt64, subject String)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer1 TO test.view1 AS
            SELECT * FROM test.nats;
        CREATE MATERIALIZED VIEW test.consumer2 TO test.view2 AS
            SELECT key, value, value2, _subject AS subject FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = [json.dumps({"key": i, "value": i}) for i in range(50)]
    asyncio.run(publish_messages(nats_cluster, "mvmaterialized", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view1 ORDER BY key")
    nats_helpers.wait_query_result(
        instance, "SELECT count() FROM test.view2 WHERE value2 = value + 1 AND subject = concat('computed-', toString(key))", 50
    )
    assert int(instance.query("SELECT count() FROM test.view2")) == 50


def test_nats_materialized_column_from_subcolumn(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, payload Tuple(x UInt64), value UInt64 MATERIALIZED payload.x)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'mvsubcolumn',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n'
            SQL SECURITY DEFINER;
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query("CREATE MATERIALIZED VIEW test.consumer TO test.view AS SELECT key, value FROM test.nats")
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = [json.dumps({"key": i, "payload": {"x": i}}) for i in range(50)]
    asyncio.run(publish_messages(nats_cluster, "mvsubcolumn", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_materialized_column_shadowed_subcolumn(nats_cluster):
    # The table takes `a.x.y` from the column `a.x`, not from the path `x.y` of `a`.
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, `a.x` Tuple(y UInt64), a Tuple(x Tuple(y UInt64)), value UInt64 MATERIALIZED `a.x.y`)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'mvshadowedsubcolumn',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n'
            SQL SECURITY DEFINER;
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query("CREATE MATERIALIZED VIEW test.consumer TO test.view AS SELECT key, value FROM test.nats")
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = [json.dumps({"key": i, "a.x": {"y": i}, "a": {"x": {"y": i + 1000}}}) for i in range(50)]
    asyncio.run(publish_messages(nats_cluster, "mvshadowedsubcolumn", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_materialized_column_from_alias(nats_cluster):
    # The expressions read the ALIAS columns `_subject` and `_table`, not the virtual columns that they override.
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, _subject String ALIAS concat('computed-', toString(key)), value String MATERIALIZED _subject,
                                _table UInt64 ALIAS key + 100, value2 UInt64 MATERIALIZED _table + 1)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'mvalias',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n'
            SQL SECURITY DEFINER;
        CREATE TABLE test.view (key UInt64, value String, value2 UInt64, subject String)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query("CREATE MATERIALIZED VIEW test.consumer TO test.view AS SELECT key, value, value2, _subject AS subject FROM test.nats")
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = [json.dumps({"key": i}) for i in range(50)]
    asyncio.run(publish_messages(nats_cluster, "mvalias", messages))

    expected = "value = concat('computed-', toString(key)) AND value2 = key + 101 AND subject = value"
    nats_helpers.wait_query_result(instance, f"SELECT count() FROM test.view WHERE {expected}", 50)
    assert int(instance.query("SELECT count() FROM test.view")) == 50


def wait_for_log_count_above(fragment, count, timeout=60):
    deadline = time.monotonic() + timeout
    while (current := int(instance.count_in_log(fragment))) <= count:
        assert time.monotonic() < deadline, "No new log line with: " + fragment
        time.sleep(0.5)
    return current


def test_nats_materialized_column_needs_definer(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64 MATERIALIZED key + 1)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'mvneedsdefiner',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    # Without a definer the background consumption has no user, so it does not compute the column.
    refusal = "Cannot compute the MATERIALIZED column .value. of a NATS table without a user"
    refused_before = int(instance.count_in_log(refusal))
    instance.query("CREATE MATERIALIZED VIEW test.consumer TO test.view AS SELECT key, value FROM test.nats")
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")
    wait_for_log_count_above(refusal, refused_before)

    instance.query("ALTER TABLE test.nats MODIFY SQL SECURITY DEFINER DEFINER = CURRENT_USER")
    messages = [json.dumps({"key": i}) for i in range(50)]
    asyncio.run(publish_messages(nats_cluster, "mvneedsdefiner", messages))

    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.view WHERE value = key + 1", 50)
    assert int(instance.query("SELECT count() FROM test.view")) == 50


def test_nats_materialized_column_definer_rights(nats_cluster):
    user = "nats_mat_definer"
    instance.query(
        f"""
        DROP USER IF EXISTS {user};
        DROP DATABASE IF EXISTS nats_mat_secret SYNC;
        CREATE DATABASE nats_mat_secret;
        CREATE TABLE nats_mat_secret.data (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
        INSERT INTO nats_mat_secret.data VALUES (1, 'one'), (2, 'two');
        CREATE DICTIONARY nats_mat_secret.dict (id UInt64, v String) PRIMARY KEY id
            SOURCE(CLICKHOUSE(DB 'nats_mat_secret' TABLE 'data')) LAYOUT(FLAT()) LIFETIME(0);
        CREATE USER {user};
        GRANT CREATE TABLE ON test.* TO {user};
        GRANT NATS ON *.* TO {user};
        GRANT dictGet ON nats_mat_secret.dict TO {user};
        """
    )
    try:
        instance.query(
            """
            CREATE TABLE test.nats (key UInt64, value String MATERIALIZED dictGet('nats_mat_secret.dict', 'v', key))
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = 'clickhouse',
                         nats_password = 'ClickHouse_NATS_P@ssw0rd',
                         nats_subjects = 'mvdefinerrights',
                         nats_format = 'JSONEachRow',
                         nats_row_delimiter = '\\n'
                SQL SECURITY DEFINER
            """,
            user=user,
        )
        nats_helpers.wait_for_table_is_ready(instance, "test.nats")

        # The column is computed with the rights of the definer, so a revoked grant stops the consumption.
        instance.query(
            f"""
            REVOKE dictGet ON nats_mat_secret.dict FROM {user};
            CREATE TABLE test.view (key UInt64, value String) ENGINE = MergeTree() ORDER BY key;
            """
        )
        denied = "necessary to have the grant dictGet ON nats_mat_secret.dict"
        denied_before = int(instance.count_in_log(denied))
        instance.query("CREATE MATERIALIZED VIEW test.consumer TO test.view AS SELECT key, value FROM test.nats")
        nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")
        denied_count = wait_for_log_count_above(denied, denied_before)

        asyncio.run(publish_messages(nats_cluster, "mvdefinerrights", [json.dumps({"key": 1})]))
        wait_for_log_count_above(denied, denied_count + 1)
        assert int(instance.query("SELECT count() FROM test.view")) == 0

        instance.query(f"GRANT dictGet ON nats_mat_secret.dict TO {user}")
        asyncio.run(publish_messages(nats_cluster, "mvdefinerrights", [json.dumps({"key": 2})]))
        result = instance.query_with_retry(
            "SELECT value FROM test.view WHERE key = 2",
            retry_count=60,
            sleep_time=0.5,
            check_callback=lambda result: result == "two\n",
        )
        assert result == "two\n"
    finally:
        instance.query(
            f"""
            DROP TABLE IF EXISTS test.consumer SYNC;
            DROP TABLE IF EXISTS test.nats SYNC;
            DROP USER IF EXISTS {user};
            DROP DATABASE IF EXISTS nats_mat_secret SYNC;
            """
        )


def test_nats_protobuf(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value String)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'pb',
                     nats_format = 'Protobuf',
                     nats_schema = 'nats.proto:ProtoKeyValue';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    def produce_messages(range):
        data = b""
        for i in range:
            msg = nats_pb2.ProtoKeyValue()
            msg.key = i
            msg.value = str(i)
            serialized_msg = msg.SerializeToString()
            data = data + _VarintBytes(len(serialized_msg)) + serialized_msg
        asyncio.run(publish_messages(nats_cluster, "pb", bytes=data))

    produce_messages(range(0, 20))
    produce_messages(range(20, 21))
    produce_messages(range(21, 50))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_big_message(nats_cluster):
    # Create batchs of messages of size ~100Kb
    nats_messages = 100
    batch_messages = 1000
    messages = [
        json.dumps({"key": i, "value": "x" * 100}) * batch_messages
        for i in range(nats_messages)
    ]

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value String)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'big',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, value String)
            ENGINE = MergeTree
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    asyncio.run(publish_messages(nats_cluster, "big", messages))

    result = instance.query_with_retry(
        "SELECT count() FROM test.view",
        retry_count = 300,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == batch_messages * nats_messages)

    assert (
        int(result) == nats_messages * batch_messages
    ), "ClickHouse lost some messages: {}".format(result)


def test_nats_message_with_malformed_headers(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'malformed_headers',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    asyncio.run(nats_helpers.publish_with_malformed_headers(nats_cluster, "malformed_headers", 20, 10))

    expected = "[{}]".format(",".join(str(key) for key in range(1, 21)))
    result = instance.query_with_retry(
        "SELECT groupArray(key) FROM (SELECT key FROM test.view ORDER BY key)",
        retry_count = 60,
        sleep_time = 1,
        check_callback = lambda keys: keys.strip() == expected)
    assert result.strip() == expected


def test_nats_mv_combo(nats_cluster):
    NUM_MV = 5
    NUM_CONSUMERS = 4

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'combo',
                     nats_num_consumers = {},
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        """.format(
            NUM_CONSUMERS
        )
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    for mv_id in range(NUM_MV):
        instance.query(
            """
            CREATE TABLE test.combo_{0} (key UInt64, value UInt64)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.combo_{0}_mv TO test.combo_{0} AS
                SELECT * FROM test.nats;
            """.format(
                mv_id
            )
        )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    i = [0]
    messages_num = 10000

    def produce():
        messages = []
        for _ in range(messages_num):
            messages.append(json.dumps({"key": i[0], "value": i[0]}))
            i[0] += 1
        asyncio.run(publish_messages(nats_cluster, "combo", messages))

    threads = []
    threads_num = 20

    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        time.sleep(random.uniform(0, 1))
        thread.start()

    time_limit_sec = 300
    deadline = time.monotonic() + time_limit_sec

    while time.monotonic() < deadline:
        result = 0
        for mv_id in range(NUM_MV):
            result += int(
                instance.query("SELECT count() FROM test.combo_{0}".format(mv_id))
            )
        if int(result) == messages_num * threads_num * NUM_MV:
            break
        time.sleep(1)

    for thread in threads:
        thread.join()

    assert (
        int(result) == messages_num * threads_num * NUM_MV
    ), "ClickHouse lost some messages: {}".format(result)


def test_nats_insert(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'insert',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
    """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    insert_messages = []

    async def sub_to_nats():
        nc = await nats_connect_ssl(nats_cluster)
        sub = await nc.subscribe("insert")
        await sub.unsubscribe(50)
        async for msg in sub.messages:
            insert_messages.append(msg.data.decode())

        await sub.drain()
        await nc.drain()

    def run_sub():
        asyncio.run(sub_to_nats())

    thread = threading.Thread(target=run_sub)
    thread.start()
    time.sleep(1)

    instance.query_with_retry("INSERT INTO test.nats VALUES {}".format(values))
    thread.join()

    result = "\n".join(insert_messages)
    nats_helpers.check_result(result, True)


def test_nats_insert_plain_tcp_full_send_buffer(nats_cluster):
    # `nats1` requires TLS, so a second server in its container listens on plain TCP.
    nats_cluster.exec_in_container(
        nats_cluster.nats_docker_id, ["/nats-server", "-p", "4445"], detach=True
    )
    plain_url = "nats://{}:4445".format(nats_cluster.get_instance_ip("nats1"))

    async def connect():
        deadline = time.monotonic() + 60
        while True:
            try:
                return await nats.connect(plain_url, allow_reconnect=False, connect_timeout=2)
            except Exception:
                if time.monotonic() > deadline:
                    raise
                await asyncio.sleep(0.2)

    async def wait_for_server():
        await (await connect()).close()

    # The table connects to the server when it is created.
    asyncio.run(wait_for_server())
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value String)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4445',
                     nats_subjects = 'plain_tcp',
                     nats_format = 'JSONEachRow';
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    messages_num = 3000

    async def insert_and_receive():
        nc = await connect()
        keys = []

        async def on_message(msg):
            keys.append(json.loads(msg.data)["key"])

        await nc.subscribe("plain_tcp", cb=on_message)
        await nc.flush()

        # Several batches of the producer (at most 1000 messages each), each one much larger than the socket buffers.
        with PartitionManager() as pm:
            # Keeps the sent data in flight, so a send would block.
            pm.add_network_delay(instance, 5)
            await asyncio.get_running_loop().run_in_executor(
                None,
                instance.query,
                f"INSERT INTO test.nats SELECT number, repeat('x', 10000) FROM numbers({messages_num})",
            )

        # Answered after everything that the server sent to this subscriber before.
        await nc.flush(timeout=60)
        await nc.close()
        return keys

    keys = asyncio.run(insert_and_receive())
    assert sorted(keys) == list(range(messages_num)), f"{len(keys)} messages, {len(set(keys))} distinct keys"


@pytest.mark.parametrize("ddl", ["DROP", "DETACH"])
def test_nats_insert_racing_drop(nats_cluster, ddl):
    # The table shutdown stops the event loop that sends the producer's messages, so the INSERT must fail, not wait forever.
    table = f"test.nats_racing_{ddl.lower()}"
    instance.query(
        f"""
        CREATE TABLE {table} (key UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = '{nats_user}',
                     nats_password = '{nats_pass}',
                     nats_subjects = 'insert_racing_{ddl.lower()}',
                     nats_format = 'TSV';
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, table)

    query_id = f"nats_insert_racing_{ddl.lower()}_{uuid.uuid4().hex}"
    result = {}

    def insert():
        result["error"] = instance.query_and_get_error(
            f"INSERT INTO {table} SELECT number FROM numbers(50000000)", query_id=query_id, timeout=120
        )
        result["end"] = time.monotonic()

    thread = threading.Thread(target=insert, daemon=True)
    thread.start()

    deadline = time.monotonic() + 60
    written_rows = f"SELECT sum(written_rows) FROM system.processes WHERE query_id = '{query_id}'"
    while instance.query(written_rows).strip() == "0":
        assert time.monotonic() < deadline, "the INSERT did not start"
        time.sleep(0.1)

    instance.query(f"{ddl} TABLE {table}")
    ddl_end = time.monotonic()
    thread.join(timeout=60)
    assert not thread.is_alive(), f"the INSERT hangs after {ddl} TABLE"
    assert "Table is detached" in result["error"] and "(ABORTED)" in result["error"], result["error"]
    # A flush onto the stopped event loop would wait for its 10 s timeout.
    assert result["end"] - ddl_end < 9, result["end"] - ddl_end


def test_nats_insert_materialized_column(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (a UInt64, m UInt64 MATERIALIZED a * 10, b UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'insert_materialized',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
    """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    async def insert_and_receive():
        nc = await nats_connect_ssl(nats_cluster)
        sub = await nc.subscribe("insert_materialized")
        await nc.flush()
        await asyncio.to_thread(
            instance.query_with_retry, "INSERT INTO test.nats (a, b) VALUES (1, 2), (3, 4)"
        )
        messages = [(await sub.next_msg(60)).data.decode() for _ in range(2)]
        await nc.drain()
        return messages

    # The MATERIALIZED column sits between the ordinary ones and is not written to the messages.
    assert asyncio.run(insert_and_receive()) == ["1\t2\n", "3\t4\n"]


def test_fetching_messages_without_mv(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'insert',
                     nats_queue_group = 'consumers_group',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
    """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    insert_messages = []

    async def sub_to_nats():
        nc = await nats_connect_ssl(nats_cluster)
        sub = await nc.subscribe("insert", "consumers_group")

        try:
            for i in range(50):
                msg = await sub.next_msg(120)
                insert_messages.append(msg.data.decode())
        except asyncio.exceptions.TimeoutError as ex:
            logging.debug("receive message timeout: " + str(ex))

        await sub.drain()
        await nc.drain()

    def run_sub():
        asyncio.run(sub_to_nats())

    thread = threading.Thread(target=run_sub)
    thread.start()
    time.sleep(1)

    instance.query_with_retry("INSERT INTO test.nats VALUES {}".format(values))
    thread.join()

    result = "\n".join(insert_messages)
    nats_helpers.check_result(result, True)


def test_nats_many_subjects_insert_wrong(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'insert1,insert2.>,insert3.*.foo',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
    """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    # This NATS engine reads from multiple subjects
    assert (
        "This NATS engine reads from multiple subjects. You must specify `stream_like_engine_insert_queue` to choose the subject to write to"
        in instance.query_and_get_error(
            "INSERT INTO test.nats VALUES {}".format(values)
        )
    )

    # Can not publish to wildcard subject
    assert(
        "Can not publish to wildcard subject"
        in
        instance.query_and_get_error("INSERT INTO test.nats SETTINGS stream_like_engine_insert_queue='insert2.>' VALUES {}".format(values))
    )
    assert(
        "Can not publish to wildcard subject"
        in
        instance.query_and_get_error("INSERT INTO test.nats SETTINGS stream_like_engine_insert_queue='insert3.*.foo' VALUES {}".format(values)))

    # Selected subject is not among engine subjects
    assert(
        "Selected subject is not among engine subjects"
        in
        instance.query_and_get_error("INSERT INTO test.nats SETTINGS stream_like_engine_insert_queue='insert4' VALUES {}".format(values)))
    assert(
        "Selected subject is not among engine subjects"
        in
        instance.query_and_get_error("INSERT INTO test.nats SETTINGS stream_like_engine_insert_queue='insert3.foo.baz' VALUES {}".format(values)))
    assert(
        "Selected subject is not among engine subjects"
        in
        instance.query_and_get_error("INSERT INTO test.nats SETTINGS stream_like_engine_insert_queue='foo.insert2' VALUES {}".format(values)))


def test_nats_many_subjects_insert_right(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'right_insert1,right_insert2',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
    """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    insert_messages = []

    async def sub_to_nats():
        nc = await nats_connect_ssl(nats_cluster)
        sub = await nc.subscribe("right_insert1")
        await sub.unsubscribe(50)
        async for msg in sub.messages:
            insert_messages.append(msg.data.decode())

        await sub.drain()
        await nc.drain()

    def run_sub():
        asyncio.run(sub_to_nats())

    thread = threading.Thread(target=run_sub)
    thread.start()
    time.sleep(1)

    instance.query_with_retry("INSERT INTO test.nats SETTINGS stream_like_engine_insert_queue='right_insert1' VALUES {}".format(values))
    thread.join()

    result = "\n".join(insert_messages)
    nats_helpers.check_result(result, True)


def test_nats_many_inserts(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats_many (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'many_inserts',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.nats_consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'many_inserts',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view_many (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats_consume")
    nats_helpers.wait_for_table_is_ready(instance, "test.nats_many")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer_many TO test.view_many AS
            SELECT * FROM test.nats_consume;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats_consume")

    messages_num = 10000
    values = []
    for i in range(messages_num):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    threads = []
    threads_num = 10
    for _ in range(threads_num):
        threads.append(threading.Thread(target = lambda: instance.query_with_retry("INSERT INTO test.nats_many VALUES {}".format(values))))
    for thread in threads:
        time.sleep(random.uniform(0, 1))
        thread.start()

    for thread in threads:
        thread.join()

    result = instance.query_with_retry(
        "SELECT count() FROM test.view_many",
        retry_count = 300,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) >= messages_num * threads_num)
    assert (
        int(result) == messages_num * threads_num
    ), "ClickHouse lost some messages or got duplicated ones. Total count: {}".format(
        result
    )


def test_nats_overloaded_insert(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats_consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'over',
                     nats_num_consumers = 5,
                     nats_max_block_size = 10000,
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.nats_overload (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'over',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view_overload (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key
            SETTINGS old_parts_lifetime=5, cleanup_delay_period=2, cleanup_delay_period_random_add=3,
            cleanup_thread_preferred_points_per_iteration=0;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats_consume")
    nats_helpers.wait_for_table_is_ready(instance, "test.nats_overload")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer_overload TO test.view_overload AS
            SELECT * FROM test.nats_consume;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats_consume")

    messages_num = 100000

    def insert():
        values = []
        for i in range(messages_num):
            values.append("({i}, {i})".format(i=i))
        values = ",".join(values)

        instance.query_with_retry(
            "INSERT INTO test.nats_overload VALUES {}".format(values),
            settings={"receive_timeout": 600},
        )

    threads = []
    threads_num = 5
    for _ in range(threads_num):
        threads.append(threading.Thread(target=insert))
    for thread in threads:
        time.sleep(random.uniform(0, 1))
        thread.start()

    result = instance.query_with_retry(
        "SELECT count() FROM test.view_overload",
        retry_count = 300,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) >= messages_num * threads_num)

    for thread in threads:
        thread.join()

    assert (
        int(result) == messages_num * threads_num
    ), "ClickHouse lost some messages or got duplicated ones. Total count: {}".format(
        result
    )


def test_nats_virtual_column(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats_virtuals (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'virtuals',
                     nats_format = 'JSONEachRow';
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats_virtuals")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.view Engine=Log AS
        SELECT value, key, _subject FROM test.nats_virtuals;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats_virtuals")

    message_num = 10
    i = 0
    messages = []
    for _ in range(message_num):
        messages.append(json.dumps({"key": i, "value": i}))
        i += 1

    asyncio.run(publish_messages(nats_cluster, "virtuals", messages))

    result = instance.query_with_retry("SELECT count() FROM test.view", check_callback = lambda num_rows: int(num_rows) == message_num)
    assert int(result) == message_num

    result = instance.query(
        """
        SELECT key, value, _subject
        FROM test.view ORDER BY key
        """
    )

    expected = """\
0	0	virtuals
1	1	virtuals
2	2	virtuals
3	3	virtuals
4	4	virtuals
5	5	virtuals
6	6	virtuals
7	7	virtuals
8	8	virtuals
9	9	virtuals
"""

    assert TSV(result) == TSV(expected)


def test_nats_virtual_column_with_materialized_view(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats_virtuals_mv (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'virtuals_mv',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, value UInt64, subject String, table_name String) ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats_virtuals_mv")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
        SELECT *, _subject as subject, _table as table_name
        FROM test.nats_virtuals_mv;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats_virtuals_mv")

    message_num = 10
    i = 0
    messages = []
    for _ in range(message_num):
        messages.append(json.dumps({"key": i, "value": i}))
        i += 1

    asyncio.run(publish_messages(nats_cluster, "virtuals_mv", messages))

    result = instance.query_with_retry("SELECT count() FROM test.view", check_callback = lambda num_rows: int(num_rows) == message_num)
    assert int(result) == message_num

    result = instance.query("SELECT key, value, subject FROM test.view ORDER BY key")
    expected = """\
0	0	virtuals_mv
1	1	virtuals_mv
2	2	virtuals_mv
3	3	virtuals_mv
4	4	virtuals_mv
5	5	virtuals_mv
6	6	virtuals_mv
7	7	virtuals_mv
8	8	virtuals_mv
9	9	virtuals_mv
"""

    assert TSV(result) == TSV(expected)
    assert instance.query("SELECT table_name, count() FROM test.view GROUP BY table_name") == "nats_virtuals_mv\t10\n"


@pytest.mark.parametrize(
    "subject_type, subjects",
    [
        ("String", ["payload_0", "payload_1", "payload_2"]),
        ("UInt64", [100, 101, 102]),
    ],
)
def test_nats_physical_column_overrides_virtual_column(nats_cluster, subject_type, subjects):
    nats_subject = f"override_{subject_type}"
    instance.query(
        f"""
        CREATE TABLE test.nats (key UInt64, _subject {subject_type})
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = '{nats_user}',
                     nats_password = '{nats_pass}',
                     nats_subjects = '{nats_subject}',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, subject {subject_type}) ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
        SELECT key, _subject AS subject
        FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = [json.dumps({"key": i, "_subject": subject}) for i, subject in enumerate(subjects)]
    asyncio.run(publish_messages(nats_cluster, nats_subject, messages))

    result = instance.query_with_retry(
        "SELECT count() FROM test.view",
        retry_count=60,
        check_callback=lambda num_rows: int(num_rows) == len(subjects),
    )
    assert int(result) == len(subjects), instance.grep_in_log("Block structure mismatch\\|AMBIGUOUS_COLUMN_NAME")

    expected = "".join(f"{i}\t{subject}\n" for i, subject in enumerate(subjects))
    assert TSV(instance.query("SELECT key, subject FROM test.view ORDER BY key")) == TSV(expected)


def test_nats_many_consumers_to_each_queue(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.destination(key UInt64, value UInt64)
        ENGINE = MergeTree()
        ORDER BY key;
        """
    )

    num_tables = 4
    for table_id in range(num_tables):
        logging.debug(("Setting up table {}".format(table_id)))
        instance.query(
            """
            CREATE TABLE test.many_consumers_{0} (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = 'clickhouse',
                         nats_password = 'ClickHouse_NATS_P@ssw0rd',
                         nats_subjects = 'many_consumers',
                         nats_num_consumers = 2,
                         nats_queue_group = 'many_consumers',
                         nats_format = 'JSONEachRow',
                         nats_row_delimiter = '\\n';
            """.format(
                table_id
            )
        )
        nats_helpers.wait_for_table_is_ready(instance, "test.many_consumers_{}".format(table_id))

    for table_id in range(num_tables):
        logging.debug(("Setting up table mv {}".format(table_id)))
        instance.query(
            """
            CREATE MATERIALIZED VIEW test.many_consumers_{0}_mv TO test.destination AS
            SELECT key, value FROM test.many_consumers_{0};
        """.format(
                table_id
            )
        )
        nats_helpers.wait_for_mv_attached_to_table(instance, "test.many_consumers_{0}".format(table_id))

    i = [0]
    messages_num = 1000

    def produce():
        messages = []
        for _ in range(messages_num):
            messages.append(json.dumps({"key": i[0], "value": i[0]}))
            i[0] += 1
        asyncio.run(publish_messages(nats_cluster, "many_consumers", messages))

    threads = []
    threads_num = 20

    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        time.sleep(random.uniform(0, 1))
        thread.start()

    result = instance.query_with_retry("SELECT count() FROM test.destination", check_callback = lambda num_rows: int(num_rows) == messages_num * threads_num)

    for thread in threads:
        thread.join()

    assert (
        int(result) == messages_num * threads_num
    ), "ClickHouse lost some messages: {}".format(result)


def test_nats_restore_failed_connection_without_losses_on_write(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'producer_reconnect',
                     nats_format = 'JSONEachRow',
                     nats_num_consumers = 2,
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.producer_reconnect (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'producer_reconnect',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
    """
    )

    nats_helpers.wait_for_table_is_ready(instance, "test.consume")
    nats_helpers.wait_for_table_is_ready(instance, "test.producer_reconnect")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.consume")

    messages_num = 100000
    values = []
    for i in range(messages_num):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    instance.query_with_retry("INSERT INTO test.producer_reconnect VALUES {}".format(values))
    instance.query_with_retry("SELECT count() FROM test.view", sleep_time = 0.1, check_callback = lambda num_rows: int(num_rows) != 0)

    nats_helpers.kill_nats(nats_cluster)
    time.sleep(4)
    nats_helpers.revive_nats(nats_cluster)

    # Core NATS is at-most-once: the broker keeps no message it has not already handed to a
    # subscriber, so whatever was still in flight when it was stopped is gone for good and the
    # count of the first batch cannot be asserted. The no-loss guarantee belongs to JetStream and
    # is asserted by the test of the same name in `test_nats_jet_stream.py`. What this test is
    # named after is the connection, so what is asserted here is that publishing works again.
    #
    # A core subscription comes back only when the client reconnects and re-sends `SUB` -
    # `NATSCoreConsumer` does not override `needsResubscribe`, so nothing on the ClickHouse side
    # resubscribes it and nothing is logged when it happens - and a message published before that
    # lands on a subject with no subscriber and is dropped. Waiting longer after publishing cannot
    # recover it, so the same batch is published until it arrives: its keys are fixed, so
    # `DISTINCT` collapses the duplicates.
    probe_num = 1000
    probe_values = ",".join(
        "({i}, {i})".format(i=i) for i in range(messages_num, messages_num + probe_num)
    )
    probe_count = "SELECT count(DISTINCT key) FROM test.view WHERE key >= {}".format(messages_num)

    received = 0
    deadline = time.monotonic() + 120
    while received != probe_num and time.monotonic() < deadline:
        instance.query_with_retry(
            "INSERT INTO test.producer_reconnect VALUES {}".format(probe_values)
        )
        received = int(
            instance.query_with_retry(
                probe_count,
                retry_count=10,
                sleep_time=0.5,
                check_callback=lambda num_rows: int(num_rows) == probe_num,
            )
        )

    assert received == probe_num, (
        "ClickHouse did not restore the connection: {} of the {} messages republished after the "
        "broker came back arrived within 120s".format(received, probe_num)
    )


def test_nats_no_connection_at_startup_1(nats_cluster):
    assert "Cannot connect to NATS" in instance.query_and_get_error(
        """
            CREATE TABLE test.cs (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'invalid_nats_url:4444',
                        nats_subjects = 'cs',
                        nats_format = 'JSONEachRow',
                        nats_num_consumers = '5',
                        nats_row_delimiter = '\\n';
            """
    )
    assert "Table `cs` doesn't exist" in instance.query_and_get_error("SHOW TABLE test.cs;")


def test_nats_no_connection_at_startup_2(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.cs (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'cs',
                     nats_format = 'JSONEachRow',
                     nats_num_consumers = '5',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.cs;
        """
    )

    instance.query(
        """
        DETACH TABLE test.cs;
        DROP VIEW test.consumer;
        """
    )
    with nats_cluster.pause_container("nats1"):
        nats_helpers.wait_nats_paused(nats_cluster)
        instance.query("ATTACH TABLE test.cs")

    nats_helpers.wait_for_table_is_ready(instance, "test.cs")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.cs;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.cs")

    messages_num = 1000
    messages = []
    for i in range(messages_num):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "cs", messages))

    result = instance.query_with_retry(
        "SELECT count() FROM test.view",
        retry_count=20,
        sleep_time=1,
        check_callback=lambda num_rows: int(num_rows) == messages_num,
    )
    assert int(result) == messages_num, "ClickHouse lost some messages: {}".format(result)


def test_nats_format_factory_settings(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.format_settings (
            id String, date DateTime
        ) ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'format_settings',
                     nats_format = 'JSONEachRow',
                     date_time_input_format = 'best_effort';
        CREATE TABLE test.view (
            id String, date DateTime
        ) ENGINE = MergeTree ORDER BY id;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.format_settings")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.format_settings;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.format_settings")


    message = json.dumps(
        {"id": "format_settings_test", "date": "2021-01-19T14:42:33.1829214Z"}
    )
    expected = instance.query(
        """SELECT parseDateTimeBestEffort(CAST('2021-01-19T14:42:33.1829214Z', 'String'))"""
    )

    asyncio.run(publish_messages(nats_cluster, "format_settings", [message]))
    result = instance.query_with_retry("SELECT date FROM test.view", check_callback = lambda query_result: query_result == expected)

    assert result == expected


def test_nats_bad_args(nats_cluster):
    assert(
        "You must specify `nats_subjects` setting"
        in
        instance.query_and_get_error(
            """
            CREATE TABLE test.drop (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                        nats_username = 'clickhouse',
                        nats_password = 'ClickHouse_NATS_P@ssw0rd',
                        nats_secure = true,
                        nats_format = 'JSONEachRow';
            """))


def test_nats_drop_mv(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'mv',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = []
    for i in range(20):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "mv", messages))

    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.view", 20)

    instance.query("DROP VIEW test.consumer")
    # A streaming cycle of the dropped view may still hold the consumer; the messages below must not reach the view.
    nats_helpers.wait_for_table_is_ready(instance, "test.nats", max_wait_ms = 5000)

    messages = []
    for i in range(100, 200):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "mv", messages))

    time.sleep (1)

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = []
    for i in range(20, 40):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "mv", messages))

    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.view", 40)

    instance.query("DROP VIEW test.consumer")
    nats_helpers.wait_for_table_is_ready(instance, "test.nats", max_wait_ms = 5000)

    messages = []
    for i in range(200, 400):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "mv", messages))

    time.sleep (1)

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = []
    for i in range(40, 50):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "mv", messages))
    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")

    instance.query("DROP VIEW test.consumer")
    nats_helpers.wait_for_table_is_ready(instance, "test.nats", max_wait_ms = 5000)

    messages = []
    for i in range(400, 500):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "mv", messages))
    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_predefined_configuration(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS(nats1);
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    asyncio.run(
        publish_messages(
            nats_cluster, "named", [json.dumps({"key": 1, "value": 2})]
        )
    )
    result = instance.query_with_retry(
        "SELECT * FROM test.view ORDER BY key",
        ignore_error=True,
        check_callback=lambda query_result: query_result == "1\t2\n",
    )

    assert result == "1\t2\n"


def test_nats_global_credentials_only_for_config_destination(nats_cluster):
    # The broker requires authentication, and the tables set no credentials: only the `<nats>` section has them.
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS(nats_global_credentials);
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    messages = [json.dumps({"key": i, "value": i}) for i in range(3)]
    asyncio.run(publish_messages(nats_cluster, "global_credentials", messages))
    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.view", 3)

    # A table that names its own server is not authenticated by the `<nats>` section.
    error = instance.query_and_get_error(
        """
        CREATE TABLE test.nats_sql_destination (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_subjects = 'global_credentials_sql',
                     nats_format = 'JSONEachRow',
                     nats_startup_connect_tries = 1;
        """
    )
    assert "CANNOT_CONNECT_NATS" in error
    assert "Authorization Violation" in error


def test_format_with_prefix_and_suffix(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'custom',
                     nats_format = 'CustomSeparated';
    """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    insert_messages = []

    async def sub_to_nats():
        nc = await nats_connect_ssl(nats_cluster)
        sub = await nc.subscribe("custom")
        await sub.unsubscribe(2)
        async for msg in sub.messages:
            insert_messages.append(msg.data.decode())

        await sub.drain()
        await nc.drain()

    def run_sub():
        asyncio.run(sub_to_nats())

    thread = threading.Thread(target=run_sub)
    thread.start()
    time.sleep(1)

    instance.query(
        "INSERT INTO test.nats select number*10 as key, number*100 as value from numbers(2) settings format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>\n'"
    )

    thread.join()

    assert (
        "".join(insert_messages)
        == "<prefix>\n0\t0\n<suffix>\n<prefix>\n10\t100\n<suffix>\n"
    )


def test_max_rows_per_message(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'custom1',
                     nats_format = 'CustomSeparated',
                     nats_max_rows_per_message = 3,
                     format_custom_result_before_delimiter = '<prefix>\n',
                     format_custom_result_after_delimiter = '<suffix>\n';
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.view Engine=Log AS
        SELECT key, value FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    num_rows = 5

    insert_messages = []

    async def sub_to_nats():
        nc = await nats_connect_ssl(nats_cluster)
        sub = await nc.subscribe("custom1")
        await sub.unsubscribe(2)
        async for msg in sub.messages:
            insert_messages.append(msg.data.decode())

        await sub.drain()
        await nc.drain()

    def run_sub():
        asyncio.run(sub_to_nats())

    thread = threading.Thread(target=run_sub)
    thread.start()
    time.sleep(1)

    instance.query(
        f"INSERT INTO test.nats select number*10 as key, number*100 as value from numbers({num_rows}) settings format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>\n'"
    )

    thread.join()

    assert (
        "".join(insert_messages)
        == "<prefix>\n0\t0\n10\t100\n20\t200\n<suffix>\n<prefix>\n30\t300\n40\t400\n<suffix>\n"
    )

    rows = instance.query_with_retry(
        "SELECT count() FROM test.view",
        retry_count = 100,
        check_callback = lambda query_result: int(query_result) == num_rows)
    assert int(rows) == num_rows

    result = instance.query("SELECT * FROM test.view ORDER BY key")
    assert result == "0\t0\n10\t100\n20\t200\n30\t300\n40\t400\n"


def test_max_rows_per_message_zero(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'zero_rows',
                     nats_format = 'JSONEachRow',
                     nats_max_rows_per_message = 0;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    assert "BAD_ARGUMENTS" in instance.query_and_get_error("INSERT INTO test.nats VALUES (1, 2)", timeout=60)


def test_nats_insert_avro_table_rows_in_file(nats_cluster):
    # `output_format_avro_rows_in_file` in the table's `SETTINGS` overrides
    # `nats_max_rows_per_message` on `INSERT`, like the same query setting.
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'avro_rows_in_file',
                     nats_format = 'Avro',
                     nats_max_rows_per_message = 4,
                     output_format_avro_rows_in_file = 2;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    async def insert_and_receive():
        nc = await nats_connect_ssl(nats_cluster)
        sub = await nc.subscribe("avro_rows_in_file")
        await nc.flush()
        await asyncio.to_thread(
            instance.query_with_retry,
            "INSERT INTO test.nats SELECT number * 10, number * 100 FROM numbers(4)",
        )
        messages = [(await sub.next_msg(60)).data for _ in range(2)]
        await nc.drain()
        return messages

    records = [
        list(avro.datafile.DataFileReader(io.BytesIO(message), avro.io.DatumReader()))
        for message in asyncio.run(insert_and_receive())
    ]
    assert records == [
        [{"key": 0, "value": 0}, {"key": 10, "value": 100}],
        [{"key": 20, "value": 200}, {"key": 30, "value": 300}],
    ]


def test_row_based_formats(nats_cluster):
    num_rows = 10

    for format_name in [
        "TSV",
        "TSVWithNamesAndTypes",
        "TSKV",
        "CSV",
        "CSVWithNamesAndTypes",
        "CustomSeparatedWithNamesAndTypes",
        "Values",
        "JSON",
        "JSONEachRow",
        "JSONCompactEachRow",
        "JSONCompactEachRowWithNamesAndTypes",
        "JSONObjectEachRow",
        "Avro",
        "RowBinary",
        "RowBinaryWithNamesAndTypes",
        "MsgPack",
    ]:
        logging.debug(format_name)

        instance.query(
            f"""
            DROP TABLE IF EXISTS test.view;
            DROP TABLE IF EXISTS test.nats;

            CREATE TABLE test.nats (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = '{nats_user}',
                         nats_password = '{nats_pass}',
                         nats_subjects = '{format_name}',
                         nats_format = '{format_name}';
            """
        )
        nats_helpers.wait_for_table_is_ready(instance, "test.nats")

        instance.query(
            """
            CREATE MATERIALIZED VIEW test.view Engine=Log AS
            SELECT key, value FROM test.nats;
            """
        )
        nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

        insert_messages = 0
        subscribed = threading.Event()

        async def sub_to_nats():
            nc = await nats_connect_ssl(nats_cluster)
            sub = await nc.subscribe(format_name)
            await sub.unsubscribe(2)
            await nc.flush()
            subscribed.set()
            async for msg in sub.messages:
                nonlocal insert_messages
                insert_messages += 1

            await sub.drain()
            await nc.drain()

        def run_sub():
            asyncio.run(sub_to_nats())

        thread = threading.Thread(target=run_sub)
        thread.start()
        assert subscribed.wait(timeout=60)

        instance.query(
            f"INSERT INTO test.nats select number*10 as key, number*100 as value from numbers({num_rows})"
        )

        thread.join()

        assert insert_messages == 2

        rows = instance.query_with_retry(
            "SELECT count() FROM test.view",
            retry_count = 100,
            check_callback = lambda query_result: int(query_result) == num_rows)
        assert int(rows) == num_rows

        expected = ""
        for i in range(num_rows):
            expected += str(i * 10) + "\t" + str(i * 100) + "\n"

        result = instance.query("SELECT * FROM test.view ORDER BY key")
        assert result == expected


def test_block_based_formats_1(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'PrettySpace',
                     nats_format = 'PrettySpace';
    """
    )

    insert_messages = []

    async def sub_to_nats():
        nc = await nats_connect_ssl(nats_cluster)
        sub = await nc.subscribe("PrettySpace")
        await sub.unsubscribe(3)
        async for msg in sub.messages:
            insert_messages.append(msg.data.decode())

        await sub.drain()
        await nc.drain()

    def run_sub():
        asyncio.run(sub_to_nats())

    thread = threading.Thread(target=run_sub)
    thread.start()
    time.sleep(1)

    instance.query_with_retry(
        "INSERT INTO test.nats SELECT number * 10 as key, number * 100 as value FROM numbers(5) settings max_block_size=2, optimize_trivial_insert_select=0;",
        retry_count = 100)
    thread.join()

    data = []
    for message in insert_messages:
        splitted = message.split("\n")

        assert len(splitted) >= 3
        assert splitted[0] == "    key   value"
        assert splitted[1] == ""
        assert splitted[-1] == ""

        for line in splitted[2:-1]:
            elements = line.split()
            assert len(elements) >= 3
            data += [[elements[1], elements[2]]]

    assert data == [
        ["0", "0"],
        ["10", "100"],
        ["20", "200"],
        ["30", "300"],
        ["40", "400"],
    ]


def test_block_based_formats_2(nats_cluster):
    num_rows = 100

    for format_name in [
        "JSONColumns",
        "Native",
        "Arrow",
        "Parquet",
        "ORC",
        "JSONCompactColumns",
    ]:
        logging.debug(format_name)

        instance.query(
            f"""
            DROP TABLE IF EXISTS test.view;
            DROP TABLE IF EXISTS test.nats;

            CREATE TABLE test.nats (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = '{nats_user}',
                         nats_password = '{nats_pass}',
                         nats_subjects = '{format_name}',
                         nats_format = '{format_name}';
            """
        )
        nats_helpers.wait_for_table_is_ready(instance, "test.nats")

        instance.query(
            """
            CREATE MATERIALIZED VIEW test.view Engine=Log AS
            SELECT key, value FROM test.nats;
            """
        )
        nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

        insert_messages = 0

        async def sub_to_nats():
            nc = await nats_connect_ssl(nats_cluster)
            sub = await nc.subscribe(format_name)
            await sub.unsubscribe(9)
            async for msg in sub.messages:
                nonlocal insert_messages
                insert_messages += 1

            await sub.drain()
            await nc.drain()

        def run_sub():
            asyncio.run(sub_to_nats())

        thread = threading.Thread(target=run_sub)
        thread.start()
        time.sleep(1)

        instance.query(
            f"INSERT INTO test.nats SELECT number * 10 as key, number * 100 as value FROM numbers({num_rows}) settings max_block_size=12, optimize_trivial_insert_select=0;"
        )

        thread.join()

        assert insert_messages == 9

        rows = instance.query_with_retry(
            "SELECT count() FROM test.view",
            retry_count = 100,
            check_callback = lambda query_result: int(query_result) == num_rows)
        assert int(rows) == num_rows

        result = instance.query("SELECT * FROM test.view ORDER by key")
        expected = ""
        for i in range(num_rows):
            expected += str(i * 10) + "\t" + str(i * 100) + "\n"
        assert result == expected


if __name__ == "__main__":
    cluster.start()
    input("Cluster created, press any key to destroy...")
    cluster.shutdown()


def test_hiding_credentials(nats_cluster):
    table_name = 'test_hiding_credentials'
    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{table_name};
        CREATE TABLE test.{table_name} (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_subjects = '{table_name}',
                     nats_format = 'TSV',
                     nats_username = '{nats_user}',
                     nats_password = '{nats_pass}',
                     nats_credential_file = '',
                     nats_row_delimiter = '\\n';
        """
    )

    instance.query("SYSTEM FLUSH LOGS")
    message = instance.query(f"SELECT message FROM system.text_log WHERE message ILIKE '%CREATE TABLE test.{table_name}%'")
    assert "nats_password = \\'[HIDDEN]\\'" in  message
    assert "nats_credential_file = \\'[HIDDEN]\\'" in  message


def test_nats_stream_error_mode_multirow_message(nats_cluster):
    """One valid message with several rows used to break the chunk in `stream` error mode."""
    instance.query(
        """
        CREATE TABLE test.nats (a UInt64, b String)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'stream_multirow',
                     nats_format = 'JSONEachRow',
                     nats_handle_error_mode = 'stream';
        CREATE TABLE test.dst (a UInt64, b String, raw Nullable(String), err Nullable(String))
            ENGINE = MergeTree ORDER BY a;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.mv TO test.dst AS
            SELECT a, b, _raw_message AS raw, _error AS err FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    # Two good rows in a single message, then one broken message.
    good = '{"a":1,"b":"x"}\n{"a":2,"b":"y"}\n'
    bad = "this is not json"
    asyncio.run(publish_messages(nats_cluster, "stream_multirow", [good, bad]))

    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.dst", 3)

    # Check the actual values, not just the count. Good rows keep their data and have
    # NULL in both virtual columns. The broken row gets default data, the raw message
    # and a non-NULL error.
    result = instance.query(
        "SELECT a, b, raw, err IS NULL FROM test.dst ORDER BY a, b"
    )
    assert result == (
        "0\t\tthis is not json\t0\n"
        "1\tx\t\\N\t1\n"
        "2\ty\t\\N\t1\n"
    )

    # The exact error text depends on the parser, so only check that it is not empty.
    assert instance.query("SELECT length(err) > 0 FROM test.dst WHERE a = 0") == "1\n"


def test_nats_stream_error_mode_enum_type_default(nats_cluster):
    """The row of a broken message gets the type default: the smallest element of an Enum without 0."""
    instance.query(
        """
        CREATE TABLE test.nats (a UInt64, e Enum8('a' = 1, 'b' = 2))
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'stream_enum',
                     nats_format = 'JSONEachRow',
                     nats_handle_error_mode = 'stream';
        CREATE TABLE test.dst (a UInt64, e Enum8('a' = 1, 'b' = 2), failed UInt8)
            ENGINE = MergeTree ORDER BY a;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.mv TO test.dst AS
            SELECT a, e, isNotNull(_error) AS failed FROM test.nats;
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.nats")

    asyncio.run(publish_messages(nats_cluster, "stream_enum", ['{"a":1,"e":"b"}', "not json"]))

    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.dst", 2)
    assert instance.query("SELECT a, e, failed FROM test.dst ORDER BY a") == "0\ta\t1\n1\tb\t0\n"


def test_nats_wait_for_flush_interval_reads_all_consumers(nats_cluster):
    table_name = "test_serial_consumers"
    subject = "serial_consumers"
    messages_count = 300

    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{table_name};
        DROP TABLE IF EXISTS test.dst;
        DROP VIEW IF EXISTS test.mv;
        CREATE TABLE test.{table_name} (key UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_subjects = '{subject}',
                     nats_format = 'JSONEachRow',
                     nats_num_consumers = 4,
                     nats_flush_interval_ms = 1000,
                     nats_wait_for_flush_interval = 1,
                     nats_secure = 1,
                     nats_username = '{nats_user}',
                     nats_password = '{nats_pass}';
        CREATE TABLE test.dst (key UInt64) ENGINE = MergeTree ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, f"test.{table_name}")

    instance.query(
        f"""
        CREATE MATERIALIZED VIEW test.mv TO test.dst AS SELECT key FROM test.{table_name};
        """
    )
    nats_helpers.wait_for_mv_attached_to_table(instance, f"test.{table_name}")

    async def publish():
        nc = await nats_helpers.nats_connect_ssl(nats_cluster)
        for i in range(messages_count):
            await nc.publish(subject, json.dumps({"key": i}).encode())
            await nc.flush()
            await asyncio.sleep(0.01)
        await nc.close()

    asyncio.run(publish())

    result = instance.query_with_retry(
        "SELECT count(), uniqExact(key), min(key), max(key) FROM test.dst",
        check_callback=lambda res: res.strip() == f"{messages_count}\t{messages_count}\t0\t{messages_count - 1}",
        retry_count=60,
        sleep_time=1,
    )
    assert result.strip() == f"{messages_count}\t{messages_count}\t0\t{messages_count - 1}"
