import asyncio
import json
import logging
import random
import threading
import time
import uuid
import nats
from nats.js import api

import pytest
from google.protobuf.internal.encoder import _VarintBytes

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import nats_user, nats_pass
from helpers.test_tools import TSV

from . import common as nats_helpers
from . import nats_pb2
from .jet_stream_common import (
    add_durable_consumer,
    add_stream,
    delete_stream,
    get_consumer_info,
    get_stream_info,
    publish_messages,
)

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=[
        "configs/nats.xml",
        "configs/macros.xml",
        "configs/named_collection.xml",
        "configs/disable_insertion.xml",
    ],
    user_configs=["configs/users.xml"],
    with_nats=True,
    clickhouse_path_dir="clickhouse_path",
    stay_alive=True,
)

# Helpers

async def receive_messages(cluster_inst, stream_name, consumer_name, subject, decode_data=True, expected_count=None):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    js = nc.jetstream()

    result = []

    sub = await js.pull_subscribe(stream=stream_name, durable=consumer_name, subject=subject)

    try:
        while True:
            # An `INSERT` returns after the stream has stored all its messages, so an extra one is delivered at once.
            timeout = 0.5 if expected_count is not None and len(result) >= expected_count else 5
            msgs = await sub.fetch(1, timeout=timeout)
            for msg in msgs:
                result.append(msg.data.decode() if decode_data else msg.data)
                await msg.ack()
    except nats.errors.TimeoutError:
        pass

    await sub.unsubscribe()

    await nc.drain()
    await nc.close()

    return result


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

    asyncio.run(add_stream(cluster, "test_stream", ["test_subject", "right_insert1" ,"right_insert2"]))

    yield  # run test

    asyncio.run(delete_stream(cluster, "test_stream"))

    instance.query("DROP DATABASE test")


# Tests

def test_nats_select_empty(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        """
    )

    nats_helpers.wait_for_table_is_ready(instance, "test.nats")
    assert int(instance.query("SELECT count() FROM test.nats")) == 0


def test_nats_select(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_disable_insertion_and_mutation_disables_streaming(nats_cluster):
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    try:
        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<disable_insertion_and_mutation>0</disable_insertion_and_mutation>",
            "<disable_insertion_and_mutation>1</disable_insertion_and_mutation>",
        )
        # `disable_insertion_and_mutation` is a startup-only server setting.
        instance.restart_clickhouse()

        assert (
            "true"
            == instance.query(
                "SELECT getServerSetting('disable_insertion_and_mutation')"
            ).strip()
        )

        instance.query(
            """
            CREATE TABLE test.nats (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = 'clickhouse',
                         nats_password = 'ClickHouse_NATS_P@ssw0rd',
                         nats_stream = 'test_stream',
                         nats_consumer_name = 'test_consumer',
                         nats_subjects = 'test_subject',
                         nats_format = 'JSONEachRow';
            CREATE TABLE test.view (key UInt64, value UInt64)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.consumer TO test.view AS
                SELECT * FROM test.nats;
            """
        )

        error_patterns = [
            "Insert queries are prohibited",
            "Message queue insertion is disabled",
            "Failed to process data",
        ]
        error_counts = {
            pattern: int(instance.count_in_log(pattern)) for pattern in error_patterns
        }

        messages = [json.dumps({"key": i, "value": i}) for i in range(10)]
        asyncio.run(
            publish_messages(
                nats_cluster, "test_stream", "test_subject", messages
            )
        )
        instance.query(
            "INSERT INTO test.nats FORMAT JSONEachRow"
            ' {"key": 999, "value": 999}'
        )

        time.sleep(10)
        assert 0 == int(instance.query("SELECT count() FROM test.view"))
        assert 0 == asyncio.run(
            get_consumer_info(nats_cluster, "test_stream", "test_consumer")
        ).num_ack_pending
        for pattern, count in error_counts.items():
            assert count == int(instance.count_in_log(pattern))

        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<disable_insertion_and_mutation>1</disable_insertion_and_mutation>",
            "<disable_insertion_and_mutation>0</disable_insertion_and_mutation>",
        )
        instance.restart_clickhouse()

        assert 11 == int(
            instance.query_with_retry(
                "SELECT count() FROM test.view",
                check_callback=lambda result: int(result) == 11,
                retry_count=100,
            )
        )
    finally:
        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<disable_insertion_and_mutation>1</disable_insertion_and_mutation>",
            "<disable_insertion_and_mutation>0</disable_insertion_and_mutation>",
        )
        instance.restart_clickhouse()


def test_nats_json_without_delimiter(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )

    messages = ""
    for i in range(25):
        messages += json.dumps({"key": i, "value": i}) + "\n"

    all_messages = [messages]
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", all_messages))

    messages = ""
    for i in range(25, 50):
        messages += json.dumps({"key": i, "value": i}) + "\n"
    all_messages = [messages]
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", all_messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_csv_with_delimiter(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'CSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )

    messages = []
    for i in range(50):
        messages.append("{i}, {i}".format(i=i))

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_tsv_with_delimiter(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )

    messages = []
    for i in range(50):
        messages.append("{i}\t{i}".format(i=i))

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_macros(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = '{nats_url}',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = '{nats_stream}',
                     nats_consumer_name = '{nats_consumer_name}',
                     nats_subjects = '{nats_subjects}',
                     nats_format = '{nats_format}';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )

    message = ""
    for i in range(50):
        message += json.dumps({"key": i, "value": i}) + "\n"
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [message]))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_materialized_view(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view1 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE TABLE test.view2 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer1 TO test.view1 AS
            SELECT * FROM test.nats;
        CREATE MATERIALIZED VIEW test.consumer2 TO test.view2 AS
            SELECT * FROM test.nats;
        """
    )

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view1 ORDER BY key")
    nats_helpers.check_query_result(instance, "SELECT * FROM test.view2 ORDER BY key")


def test_nats_materialized_view_with_subquery(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM (SELECT * FROM test.nats);
        """
    )

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_protobuf(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value String)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'Protobuf',
                     nats_schema = 'nats.proto:ProtoKeyValue';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )

    def produce_messages(range):
        data = b""
        for i in range:
            msg = nats_pb2.ProtoKeyValue()
            msg.key = i
            msg.value = str(i)
            serialized_msg = msg.SerializeToString()
            data = data + _VarintBytes(len(serialized_msg)) + serialized_msg
        asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", bytes=data))

    produce_messages(range(0, 20))
    produce_messages(range(20, 21))
    produce_messages(range(21, 50))

    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_big_message(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    # Create batches of messages of size ~100Kb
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
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, value String)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.view", batch_messages * nats_messages)


def test_nats_mv_combo(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    NUM_MV = 5
    NUM_CONSUMERS = 4

    instance.query(
        f"""
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = '{nats_user}',
                     nats_password = '{nats_pass}',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_num_consumers = {NUM_CONSUMERS},
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        """
    )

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

    i = [0]
    messages_num = 10000

    def produce():
        messages = []
        for _ in range(messages_num):
            messages.append(json.dumps({"key": i[0], "value": i[0]}))
            i[0] += 1
        asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    threads = []
    threads_num = 20

    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        time.sleep(random.uniform(0, 1))
        thread.start()

    for thread in threads:
        thread.join()

    time_limit_sec = 300
    deadline = time.monotonic() + time_limit_sec

    expected_result = messages_num * threads_num * NUM_MV

    while time.monotonic() < deadline:
        result = 0
        for mv_id in range(NUM_MV):
            result += int(
                instance.query("SELECT count() FROM test.combo_{0}".format(mv_id))
            )
        if int(result) == expected_result:
            break
        time.sleep(1)

    if int(result) == expected_result:
        return

    stream_info = asyncio.run(get_stream_info(nats_cluster, "test_stream"))
    assert (stream_info.state.messages == messages_num * threads_num
    ), "NATS server lost some messages: {}".format(stream_info.state.messages)

    assert (
        int(result) == expected_result
    ), "ClickHouse server lost some messages: {}".format(result)


def test_nats_insert(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_subjects = 'test_subject',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        """
    )

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    instance.query_with_retry("INSERT INTO test.nats VALUES {}".format(values))

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "test_subject", expected_count=50))

    result = "\n".join(insert_messages)
    nats_helpers.check_result(result, True)


def test_nats_insert_into_missing_stream(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'missing_stream',
                     nats_subjects = 'missing_subject',
                     nats_format = 'JSONEachRow';
        """
    )

    # 5000 messages do not fit into the queue of the producer.
    for rows in [1, 5000]:
        error = instance.query_and_get_error(
            f"INSERT INTO test.nats SELECT number, number FROM numbers({rows})", timeout=60
        )
        assert "there is no JetStream stream for this subject" in error, error

    # The producer fails too, but the INSERT reports the error of its SELECT.
    error = instance.query_and_get_error(
        "INSERT INTO test.nats SELECT number, throwIf(number = 1) FROM numbers(2) "
        "SETTINGS max_block_size = 1, min_insert_block_size_rows = 1",
        timeout=60,
    )
    assert "Value passed to 'throwIf' function is non-zero" in error, error


def test_nats_insert_message_over_max_payload(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value String)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow';
        """
    )

    # The first message is larger than the server's max_payload (1 MiB by default),
    # and 5000 messages do not fit into the queue of the producer.
    error = instance.query_and_get_error(
        "INSERT INTO test.nats SELECT number, repeat('aa', if(number = 0, 1000000, 0)) FROM numbers(5000)",
        timeout=60,
    )
    assert "Cannot publish to NATS subject test_subject: Maximum Payload Exceeded" in error, error

    # The stream rejects a message over its max_msg_size.
    asyncio.run(add_stream(cluster, "small_stream", ["small_subject"], max_msg_size=100))
    try:
        instance.query(
            """
            CREATE TABLE test.nats_small (key UInt64, value String)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = 'clickhouse',
                         nats_password = 'ClickHouse_NATS_P@ssw0rd',
                         nats_stream = 'small_stream',
                         nats_subjects = 'small_subject',
                         nats_format = 'JSONEachRow';
            """
        )
        error = instance.query_and_get_error(
            "INSERT INTO test.nats_small SELECT number, repeat('a', if(number = 0, 1000, 0)) FROM numbers(5000)",
            timeout=60,
        )
        assert "Cannot publish to NATS subject small_subject" in error, error
        assert "message size exceeds maximum allowed" in error, error
    finally:
        asyncio.run(delete_stream(cluster, "small_stream"))


def test_fetching_messages_without_mv(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_subjects = 'test_subject',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        """
    )

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    instance.query_with_retry("INSERT INTO test.nats VALUES {}".format(values))

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "test_subject", expected_count=50))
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
                     nats_stream = 'test_stream',
                     nats_subjects = 'insert1,insert2.>,insert3.*.foo',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        """
    )

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    # This NATS engine reads from multiple subjects
    assert(
        "This NATS engine reads from multiple subjects. You must specify `stream_like_engine_insert_queue` to choose the subject to write to"
        in
        instance.query_and_get_error("INSERT INTO test.nats VALUES {}".format(values)))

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

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_subjects = 'right_insert1,right_insert2',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        """
    )

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    instance.query_with_retry("INSERT INTO test.nats SETTINGS stream_like_engine_insert_queue='right_insert1' VALUES {}".format(values))

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "right_insert1", expected_count=50))
    result = "\n".join(insert_messages)
    nats_helpers.check_result(result, True)


def test_nats_many_inserts(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats_many (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_subjects = 'test_subject',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.nats_consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view_many (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer_many TO test.view_many AS
            SELECT * FROM test.nats_consume;
        """
    )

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
        check_callback = lambda query_result: int(query_result) >= messages_num * threads_num)

    assert (
        int(result) == messages_num * threads_num
    ), "ClickHouse lost some messages or got duplicated ones. Total count: {}".format(
        result
    )


def test_nats_overloaded_insert(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats_consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_num_consumers = 5,
                     nats_max_block_size = 10000,
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.nats_overload (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_subjects = 'test_subject',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.view_overload (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key
            SETTINGS old_parts_lifetime=5, cleanup_delay_period=2, cleanup_delay_period_random_add=3,
            cleanup_thread_preferred_points_per_iteration=0;
        CREATE MATERIALIZED VIEW test.consumer_overload TO test.view_overload AS
            SELECT * FROM test.nats_consume;
        """
    )

    messages_num = 100000

    def insert():
        values = []
        for i in range(messages_num):
            values.append("({i}, {i})".format(i=i))
        values = ",".join(values)

        # Synchronous: a timed-out async insert wait would make the retry publish the rows a second time.
        instance.query_with_retry(
            "INSERT INTO test.nats_overload VALUES {}".format(values),
            settings={"receive_timeout": 600, "async_insert": 0},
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

    if int(result) != messages_num * threads_num:
        repeated_msgs = TSV(
            instance.query(
                f"SELECT key, count() AS count FROM test.view_overload GROUP BY key HAVING count != {threads_num} ORDER BY count DESC"
            )
        )

        assert (
            False
        ), f"ClickHouse lost some messages or got duplicated ones. Total count: {result}, problematic messages: {repeated_msgs}"


def test_nats_virtual_column(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats_virtuals (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow';
        CREATE MATERIALIZED VIEW test.view Engine=Log AS
            SELECT value, key, _subject FROM test.nats_virtuals;
        """
    )

    message_num = 10
    i = 0
    messages = []
    for _ in range(message_num):
        messages.append(json.dumps({"key": i, "value": i}))
        i += 1

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))
    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.view", message_num)

    result = instance.query(
        """
        SELECT key, value, _subject
        FROM test.view ORDER BY key
        """
    )

    expected = """\
0	0	test_subject
1	1	test_subject
2	2	test_subject
3	3	test_subject
4	4	test_subject
5	5	test_subject
6	6	test_subject
7	7	test_subject
8	8	test_subject
9	9	test_subject
"""

    assert TSV(result) == TSV(expected)


def test_nats_virtual_column_with_materialized_view(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats_virtuals_mv (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, value UInt64, subject String) ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT *, _subject as subject
            FROM test.nats_virtuals_mv;
        """
    )

    message_num = 10
    i = 0
    messages = []
    for _ in range(message_num):
        messages.append(json.dumps({"key": i, "value": i}))
        i += 1

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))
    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.view", message_num)

    result = instance.query("SELECT key, value, subject FROM test.view ORDER BY key")
    expected = """\
0	0	test_subject
1	1	test_subject
2	2	test_subject
3	3	test_subject
4	4	test_subject
5	5	test_subject
6	6	test_subject
7	7	test_subject
8	8	test_subject
9	9	test_subject
"""

    assert TSV(result) == TSV(expected)


def test_nats_jet_stream_physical_column_overrides_virtual_column(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, _subject UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_commit_on_select = 1;
        CREATE TABLE test.view (key UInt64, subject UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [json.dumps({"key": 1, "_subject": 101})]))
    assert TSV(instance.query("SELECT key, _subject FROM test.nats SETTINGS rabbitmq_max_wait_ms = 60000")) == TSV("1\t101")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.refresh REFRESH EVERY 1 YEAR APPEND TO test.view EMPTY AS
            SELECT key, _subject AS subject FROM test.nats SETTINGS rabbitmq_max_wait_ms = 60000;
        """
    )
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [json.dumps({"key": 2, "_subject": 102})]))
    instance.query("SYSTEM REFRESH VIEW test.refresh; SYSTEM WAIT VIEW test.refresh;")
    assert TSV(instance.query("SELECT key, subject FROM test.view")) == TSV("2\t102")

    # The streaming read and the incremental refresh also take the physical column instead of the virtual one.
    assert instance.query(
        "SELECT key, _subject FROM test.nats STREAM BOUNDED ORDER BY key", settings={"enable_streaming_queries": 1}
    ) == "1\t101\n2\t102\n"
    instance.query("CREATE TABLE test.incremental_view (key UInt64, subject UInt64) ENGINE = MergeTree ORDER BY key")
    instance.query(
        """CREATE MATERIALIZED VIEW test.incremental_refresh REFRESH EVERY 10 YEAR APPEND INCREMENTAL
            TO test.incremental_view EMPTY AS SELECT key, _subject AS subject FROM test.nats"""
    )
    instance.query("SYSTEM REFRESH VIEW test.incremental_refresh; SYSTEM WAIT VIEW test.incremental_refresh;")
    assert instance.query("SELECT key, subject FROM test.incremental_view ORDER BY key") == "1\t101\n2\t102\n"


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
        asyncio.run(add_durable_consumer(cluster, "test_stream", f"test_consumer_{table_id}"))

        logging.debug(f"Setting up table {table_id}")
        instance.query(
            f"""
            CREATE TABLE test.many_consumers_{table_id} (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = '{nats_user}',
                         nats_password = '{nats_pass}',
                         nats_stream = 'test_stream',
                         nats_consumer_name = 'test_consumer_{table_id}',
                         nats_subjects = 'test_subject',
                         nats_num_consumers = 2,
                         nats_queue_group = 'many_consumers',
                         nats_format = 'JSONEachRow',
                         nats_row_delimiter = '\\n';
            CREATE MATERIALIZED VIEW test.many_consumers_{table_id}_mv TO test.destination AS
                SELECT key, value FROM test.many_consumers_{table_id};
            """
        )

    i = [0]
    messages_num = 1000

    def produce():
        messages = []
        for _ in range(messages_num):
            messages.append(json.dumps({"key": i[0], "value": i[0]}))
            i[0] += 1
        asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    threads = []
    threads_num = 20

    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        time.sleep(random.uniform(0, 1))
        thread.start()
    for thread in threads:
        thread.join()

    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.destination", messages_num * threads_num * num_tables)


def test_nats_no_connection_at_startup_1(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    assert(
        "Cannot connect to NATS"
        in
        instance.query_and_get_error(
            """
            CREATE TABLE test.cs (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'invalid_nats_url:4444',
                        nats_stream = 'test_stream',
                        nats_consumer_name = 'test_consumer',
                        nats_subjects = 'test_subject',
                        nats_format = 'JSONEachRow',
                        nats_num_consumers = '5',
                        nats_row_delimiter = '\\n';
            """
    ))
    assert "Table `cs` doesn't exist" in instance.query_and_get_error("SHOW TABLE test.cs;")


def test_nats_no_connection_at_startup_2(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.cs (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_num_consumers = '5',
                     nats_startup_connect_tries = 1,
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

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.cs;
        """
    )

    messages_num = 1000
    messages = []
    for i in range(messages_num):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    result = instance.query_with_retry(
        "SELECT count() FROM test.view",
        retry_count = 20,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == messages_num)
    assert int(result) == messages_num, "ClickHouse lost some messages: {}".format(result)


def test_nats_format_factory_settings(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.format_settings (
            id String, date DateTime
        ) ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     date_time_input_format = 'best_effort';
        CREATE TABLE test.view (id String, date DateTime) ENGINE = MergeTree ORDER BY id;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.format_settings;
        """
    )

    message = json.dumps(
        {"id": "format_settings_test", "date": "2021-01-19T14:42:33.1829214Z"}
    )
    expected = instance.query(
        """SELECT parseDateTimeBestEffort(CAST('2021-01-19T14:42:33.1829214Z', 'String'))"""
    )
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [message]))

    result = instance.query_with_retry("SELECT date FROM test.view", check_callback = lambda result: result == expected)

    assert result == expected

def test_nats_bad_args(nats_cluster):
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.producer_table (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow';
        """
    )
    assert(
        "To read from NATS jet stream, you must specify `nats_consumer_name` setting"
        in
        instance.query_and_get_error("SELECT * FROM test.producer_table"))

    assert(
        "To use NATS jet stream, you must specify `nats_stream` setting"
        in
        instance.query_and_get_error(
            """
            CREATE TABLE test.drop (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                        nats_username = 'clickhouse',
                        nats_password = 'ClickHouse_NATS_P@ssw0rd',
                        nats_consumer_name = 'test_consumer',
                        nats_subjects = 'test_subject',
                        nats_format = 'JSONEachRow';
            """))


def test_nats_drop_mv(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow';
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )

    messages = []
    for i in range(20):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.view", 20)

    instance.query("DROP VIEW test.consumer")
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    messages = []
    for i in range(20, 40):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.wait_query_result(instance, "SELECT count() FROM test.view", 40)

    instance.query("DROP VIEW test.consumer")

    messages = []
    for i in range(40, 50):
        messages.append(json.dumps({"key": i, "value": i}))
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )
    nats_helpers.check_query_result(instance, "SELECT * FROM test.view ORDER BY key")


def test_nats_predefined_configuration(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS(nats_pull_consumer);
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.nats;
        """
    )

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [json.dumps({"key": 1, "value": 2})]))

    result = instance.query_with_retry(
        "SELECT * FROM test.view ORDER BY key",
        ignore_error = True,
        check_callback = lambda query_result: query_result == "1\t2\n")

    assert result == "1\t2\n"


def test_format_with_prefix_and_suffix(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'CustomSeparated';
        """
    )

    instance.query(
        "INSERT INTO test.nats select number*10 as key, number*100 as value from numbers(2) settings format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>\n'"
    )

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "test_subject", expected_count=2))
    assert (
        "".join(insert_messages)
        == "<prefix>\n0\t0\n<suffix>\n<prefix>\n10\t100\n<suffix>\n"
    )


def test_max_rows_per_message(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "table_consumer"))
    asyncio.run(add_durable_consumer(cluster, "test_stream", "external_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'table_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'CustomSeparated',
                     nats_max_rows_per_message = 3,
                     format_custom_result_before_delimiter = '<prefix>\n',
                     format_custom_result_after_delimiter = '<suffix>\n';
        CREATE MATERIALIZED VIEW test.view Engine=Log AS
            SELECT key, value FROM test.nats;
        """
    )

    num_rows = 5
    instance.query(
        f"INSERT INTO test.nats select number*10 as key, number*100 as value from numbers({num_rows}) settings format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>\n'"
    )

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "external_consumer", "test_subject", expected_count=2))
    assert (
        "".join(insert_messages)
        == "<prefix>\n0\t0\n10\t100\n20\t200\n<suffix>\n<prefix>\n30\t300\n40\t400\n<suffix>\n"
    )

    result = instance.query_with_retry("SELECT count() FROM test.view", retry_count = 100, check_callback = lambda result: int(result) == num_rows)
    assert int(result) == num_rows

    result = instance.query("SELECT * FROM test.view ORDER BY key")
    assert result == "0\t0\n10\t100\n20\t200\n30\t300\n40\t400\n"


def test_row_based_formats(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "table_consumer"))
    asyncio.run(add_durable_consumer(cluster, "test_stream", "external_consumer"))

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
                         nats_stream = 'test_stream',
                         nats_consumer_name = 'table_consumer',
                         nats_subjects = 'test_subject',
                         nats_format = '{format_name}';
            CREATE MATERIALIZED VIEW test.view Engine=Log AS
                SELECT key, value FROM test.nats;
            """
        )

        instance.query(
            f"INSERT INTO test.nats select number*10 as key, number*100 as value from numbers({num_rows})"
        )

        insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "external_consumer", 'test_subject', decode_data=False, expected_count=num_rows))
        assert len(insert_messages) == num_rows

        rows = instance.query_with_retry("SELECT count() FROM test.view", retry_count = 100, check_callback = lambda result: int(result) == num_rows)
        assert int(rows) == num_rows

        expected = ""
        for i in range(num_rows):
            expected += str(i * 10) + "\t" + str(i * 100) + "\n"

        result = instance.query("SELECT * FROM test.view ORDER BY key")
        assert result == expected


def test_block_based_formats_1(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'PrettySpace';
        """
    )

    instance.query_with_retry(
        "INSERT INTO test.nats SELECT number * 10 as key, number * 100 as value FROM numbers(5) settings max_block_size=2, optimize_trivial_insert_select=0;",
        retry_count=100)

    data = []
    for message in asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "test_subject", expected_count=3)):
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

    asyncio.run(add_durable_consumer(cluster, "test_stream", "table_consumer"))
    asyncio.run(add_durable_consumer(cluster, "test_stream", "external_consumer"))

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
                         nats_stream = 'test_stream',
                         nats_consumer_name = 'table_consumer',
                         nats_subjects = 'test_subject',
                         nats_format = '{format_name}';
            CREATE MATERIALIZED VIEW test.view Engine=Log AS
                SELECT key, value FROM test.nats;
            """
        )

        instance.query(
            f"INSERT INTO test.nats SELECT number * 10 as key, number * 100 as value FROM numbers({num_rows}) settings max_block_size=12, optimize_trivial_insert_select=0;"
        )

        insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "external_consumer", "test_subject", decode_data=False, expected_count=9))
        assert len(insert_messages) == 9

        rows = instance.query_with_retry("SELECT count() FROM test.view", retry_count = 100, check_callback = lambda result: int(result) == num_rows)
        assert int(rows) == num_rows

        result = instance.query("SELECT * FROM test.view ORDER by key")
        expected = ""
        for i in range(num_rows):
            expected += str(i * 10) + "\t" + str(i * 100) + "\n"
        assert result == expected


def test_hiding_credentials(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    table_name = 'test_hiding_credentials'
    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{table_name};
        CREATE TABLE test.{table_name} (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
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


def test_nats_stream_cursor(nats_cluster):
    """`STREAM` reads the JetStream stream with its own ephemeral consumer, starting after the sequence
    of the cursor {stream: sequence}, without acknowledging the messages of the durable consumer."""
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow';
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    messages = [json.dumps({"key": i, "value": i}) for i in range(3)]
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", messages))

    def query(q):
        return instance.query(q, settings={"enable_streaming_queries": 1})

    # The messages have the stream sequences 1, 2 and 3.
    everything = "0\n1\n2\n"
    assert query("SELECT key FROM test.nats STREAM BOUNDED ORDER BY ALL") == everything
    # Nothing was acknowledged, so the same messages are read again.
    assert query("SELECT key FROM test.nats STREAM BOUNDED ORDER BY ALL") == everything

    assert query("SELECT key FROM test.nats STREAM BOUNDED CURSOR {'test_stream': 1} ORDER BY ALL") == "1\n2\n"
    # `TAIL` skips the messages published before the start of the query.
    assert query("SELECT count() FROM test.nats STREAM BOUNDED TAIL") == "0\n"

    # An unbounded stream waits for new messages.
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [json.dumps({"key": 3, "value": 3})]))
    assert query("SELECT key FROM test.nats STREAM CURSOR {'test_stream': 3} LIMIT 1") == "3\n"

    # The pipeline of an unbounded stream knows that it never ends, so `DISTINCT` does not spill to an external
    # `DISTINCT` that would wait for the end of the input.
    assert instance.query(
        "SELECT DISTINCT key FROM test.nats STREAM LIMIT 1",
        settings={"enable_streaming_queries": 1, "max_bytes_before_external_distinct": 1, "max_execution_time": 60},
    ) == "0\n"
    # An unbounded stream builds a streaming plan, which rejects an aggregation without a window.
    assert "ILLEGAL_STREAM" in instance.query_and_get_error(
        "SELECT count() FROM test.nats STREAM", settings={"enable_streaming_queries": 1}
    )

    # An incremental refresh appends only the messages published after the previous refresh.
    instance.query("CREATE TABLE test.nats_target (key UInt64) ENGINE = MergeTree ORDER BY key")
    instance.query(
        """CREATE MATERIALIZED VIEW test.nats_mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL
            TO test.nats_target EMPTY AS SELECT key FROM test.nats"""
    )

    def refresh():
        instance.query("SYSTEM REFRESH VIEW test.nats_mv")
        instance.query("SYSTEM WAIT VIEW test.nats_mv")
        return instance.query("SELECT count(), sum(key) FROM test.nats_target")

    assert refresh() == "4\t6\n"
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [json.dumps({"key": 4, "value": 4})]))
    assert refresh() == "5\t10\n"
    assert refresh() == "5\t10\n"
    instance.query("DROP TABLE test.nats_mv")

    # A table that reads one message per block, so that a query can stop the read before the end of the stream.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer_small"))
    instance.query(
        """
        CREATE TABLE test.nats_small (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer_small',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_max_block_size = 1;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats_small")

    def refresh_view(view, target):
        instance.query(f"SYSTEM REFRESH VIEW {view}")
        instance.query(f"SYSTEM WAIT VIEW {view}")
        return instance.query(f"SELECT count(), sum(key) FROM {target}")

    # A query that stops reading early has the result over all the messages of the bounded read, so the next
    # refresh does not read them again.
    instance.query("CREATE TABLE test.nats_distinct_target (key UInt64) ENGINE = MergeTree ORDER BY key")
    instance.query(
        """CREATE MATERIALIZED VIEW test.nats_distinct_mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL
            TO test.nats_distinct_target EMPTY AS SELECT DISTINCT toUInt64(0) AS key FROM test.nats_small"""
    )
    assert refresh_view("test.nats_distinct_mv", "test.nats_distinct_target") == "1\t0\n"
    assert refresh_view("test.nats_distinct_mv", "test.nats_distinct_target") == "1\t0\n"
    instance.query("DROP TABLE test.nats_distinct_mv")

    # A query with the overflow mode `break` would return a partial result while the read reports the end of the
    # bounded stream as the cursor, so it is rejected for an incremental refresh.
    instance.query("CREATE TABLE test.nats_break_target (key UInt64) ENGINE = MergeTree ORDER BY key")
    assert "NOT_IMPLEMENTED" in instance.query_and_get_error(
        """CREATE MATERIALIZED VIEW test.nats_break_mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL
            TO test.nats_break_target EMPTY AS SELECT key FROM test.nats_small
            SETTINGS max_rows_to_read = 2, read_overflow_mode = 'break'"""
    )

    # A read with an empty block would never fetch a message.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer_zero"))
    instance.query(
        """
        CREATE TABLE test.nats_zero (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer_zero',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_max_block_size = 0;
        """
    )
    assert "BAD_ARGUMENTS" in instance.query_and_get_error(
        "SELECT key FROM test.nats_zero STREAM BOUNDED", settings={"enable_streaming_queries": 1}
    )

    # The core NATS has no persistence, so there is nothing to stream from.
    instance.query(
        """
        CREATE TABLE test.nats_core (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_subjects = 'core_subject',
                     nats_format = 'JSONEachRow';
        """
    )
    assert "ILLEGAL_STREAM" in instance.query_and_get_error(
        "SELECT key FROM test.nats_core STREAM", settings={"enable_streaming_queries": 1}
    )

    # The sequences of a stream never decrease, so a cursor after the last sequence belongs to a previous stream
    # with the same name: reading after it would skip the messages of the new stream.
    assert "INVALID_CURSOR_LOOKUP" in instance.query_and_get_error(
        "SELECT key FROM test.nats STREAM BOUNDED CURSOR {'test_stream': 1000}", settings={"enable_streaming_queries": 1}
    )

    # A malformed message with `nats_handle_error_mode = 'stream'` has the defaults of the types of the columns,
    # e.g. the first element of an `Enum`, not zero.
    asyncio.run(add_stream(cluster, "enum_stream", ["enum_subject"]))
    try:
        asyncio.run(add_durable_consumer(cluster, "enum_stream", "enum_consumer"))
        instance.query(
            """
            CREATE TABLE test.nats_enum (e Enum8('a' = 1, 'b' = 2))
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = 'clickhouse',
                         nats_password = 'ClickHouse_NATS_P@ssw0rd',
                         nats_stream = 'enum_stream',
                         nats_consumer_name = 'enum_consumer',
                         nats_subjects = 'enum_subject',
                         nats_format = 'JSONEachRow',
                         nats_handle_error_mode = 'stream';
            """
        )
        nats_helpers.wait_for_table_is_ready(instance, "test.nats_enum")
        asyncio.run(publish_messages(nats_cluster, "enum_stream", "enum_subject", ["not json"]))
        assert query("SELECT e, isNotNull(_error) FROM test.nats_enum STREAM BOUNDED") == "a\t1\n"
        instance.query("DROP TABLE test.nats_enum SYNC")
    finally:
        asyncio.run(delete_stream(cluster, "enum_stream"))

    # The messages of a work queue are removed once they are acknowledged, so only the consumer of the table reads them.
    asyncio.run(add_stream(cluster, "work_stream", ["work_subject"], retention=api.RetentionPolicy.WORK_QUEUE))
    try:
        asyncio.run(add_durable_consumer(cluster, "work_stream", "work_consumer"))
        instance.query(
            """
            CREATE TABLE test.nats_work (key UInt64, value UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = 'clickhouse',
                         nats_password = 'ClickHouse_NATS_P@ssw0rd',
                         nats_stream = 'work_stream',
                         nats_consumer_name = 'work_consumer',
                         nats_subjects = 'work_subject',
                         nats_format = 'JSONEachRow';
            """
        )
        nats_helpers.wait_for_table_is_ready(instance, "test.nats_work")
        assert "NOT_IMPLEMENTED" in instance.query_and_get_error(
            "SELECT key FROM test.nats_work STREAM BOUNDED", settings={"enable_streaming_queries": 1}
        )
        instance.query("DROP TABLE test.nats_work SYNC")
    finally:
        asyncio.run(delete_stream(cluster, "work_stream"))


def test_nats_stream_overlapping_subjects(nats_cluster):
    """The server rejects a consumer with overlapping filters, while the subjects of a table may overlap:
    `STREAM` then reads the whole JetStream stream and skips the messages of the other subjects."""
    asyncio.run(add_stream(cluster, "overlap_stream", ["events.>"]))
    try:
        asyncio.run(add_durable_consumer(cluster, "overlap_stream", "overlap_consumer"))
        instance.query(
            """
            CREATE TABLE test.nats_overlap (key UInt64)
                ENGINE = NATS
                SETTINGS nats_url = 'nats1:4444',
                         nats_username = 'clickhouse',
                         nats_password = 'ClickHouse_NATS_P@ssw0rd',
                         nats_stream = 'overlap_stream',
                         nats_consumer_name = 'overlap_consumer',
                         nats_subjects = 'events.*.c,events.b.*',
                         nats_format = 'TSV';
            """
        )
        nats_helpers.wait_for_table_is_ready(instance, "test.nats_overlap")

        # The stream sequences 1 to 4; `events.b.c` matches both subjects of the table, `events.x.y` none of them.
        for key, subject in [(1, "events.x.c"), (2, "events.b.y"), (3, "events.b.c"), (4, "events.x.y")]:
            asyncio.run(publish_messages(nats_cluster, "overlap_stream", subject, [str(key)]))

        def query(q):
            return instance.query(q, settings={"enable_streaming_queries": 1})

        assert query("SELECT key, _subject FROM test.nats_overlap STREAM BOUNDED ORDER BY ALL") == \
            "1\tevents.x.c\n2\tevents.b.y\n3\tevents.b.c\n"
        assert query("SELECT key FROM test.nats_overlap STREAM BOUNDED CURSOR {'overlap_stream': 1} ORDER BY ALL") == "2\n3\n"
        assert query("SELECT key FROM test.nats_overlap STREAM BOUNDED CURSOR {'overlap_stream': 3} ORDER BY ALL") == ""
    finally:
        instance.query("DROP TABLE IF EXISTS test.nats_overlap SYNC")
        asyncio.run(delete_stream(cluster, "overlap_stream"))


def test_nats_stream_concurrent_publishing(nats_cluster):
    """A bounded `STREAM` finishes at the end of the stream at its start while publishing continues, and an
    unbounded one returns the messages as they arrive, even if they are fewer than the block size."""
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_username = 'clickhouse',
                     nats_password = 'ClickHouse_NATS_P@ssw0rd',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow';
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.nats")

    preloaded = 1000
    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject",
                                 [json.dumps({"key": i, "value": i}) for i in range(preloaded)]))

    stop = threading.Event()

    def publish_continuously():
        key = preloaded
        while not stop.is_set():
            asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject",
                                         [json.dumps({"key": key + i, "value": 0}) for i in range(10)]))
            key += 10
            stop.wait(0.05)

    publisher = threading.Thread(target=publish_continuously)
    publisher.start()
    try:
        settings = {"enable_streaming_queries": 1}
        result = instance.query("SELECT count(), min(key) FROM test.nats STREAM BOUNDED", settings=settings, timeout=120)
        count, min_key = map(int, result.split())
        assert min_key == 0 and count >= preloaded

        # Far fewer messages than `nats_max_block_size` arrive during a poll interval.
        assert instance.query(
            f"SELECT key >= {preloaded} FROM test.nats STREAM CURSOR {{'test_stream': {preloaded}}} LIMIT 1",
            settings=settings, timeout=60) == "1\n"
    finally:
        stop.set()
        publisher.join()

    # An unbounded read at the end of the stream keeps waiting through empty polls, and returns a message
    # published only after it has been idle for many poll intervals.
    last_seq = asyncio.run(get_stream_info(cluster, "test_stream")).state.last_seq
    query_id = f"nats_idle_stream_{uuid.uuid4().hex}"
    select = instance.get_query_request(
        f"SELECT key FROM test.nats STREAM CURSOR {{'test_stream': {last_seq}}} LIMIT 1",
        settings={"enable_streaming_queries": 1, "stream_poll_timeout_ms": 100},
        query_id=query_id,
        timeout=120,
    )
    # Wait until the query has been running for ten poll intervals without anything to read.
    deadline = time.monotonic() + 60
    while instance.query(
        f"SELECT count() FROM system.processes WHERE query_id = '{query_id}' AND elapsed > 1"
    ) != "1\n":
        assert time.monotonic() < deadline
        assert select.process.poll() is None, "The unbounded read finished without a new message"
        time.sleep(0.1)
    assert select.process.poll() is None, "The unbounded read finished without a new message"

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [json.dumps({"key": 1000000, "value": 0})]))
    assert select.get_answer() == "1000000\n"

    # The consumers created by the streaming reads are deleted, only the durable consumer of the table remains.
    deadline = time.monotonic() + 30
    while asyncio.run(get_stream_info(cluster, "test_stream")).state.consumer_count != 1:
        assert time.monotonic() < deadline
        time.sleep(0.5)


if __name__ == "__main__":
    cluster.start()
    input("Cluster created, press any key to destroy...")
    cluster.shutdown()
