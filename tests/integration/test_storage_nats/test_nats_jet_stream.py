import asyncio
import json
import logging
import random
import threading
import time
import uuid
import nats

import pytest
from google.protobuf.internal.encoder import _VarintBytes

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import nats_user, nats_pass
from helpers.test_tools import TSV

from . import common as nats_helpers
from . import nats_pb2

from nats.js import api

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

async def publish_messages(cluster_inst, stream, subject, messages=(), bytes=None):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    for message in messages:
        await nc.jetstream().publish(subject, message.encode(), stream=stream)
    if bytes is not None:
        await nc.jetstream().publish(subject, bytes, stream=stream)
    await nc.flush()
    logging.debug("Finished publishing to " + subject)

    await nc.close()

async def receive_messages(cluster_inst, stream_name, consumer_name, subject, decode_data=True):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    js = nc.jetstream()

    result = []

    sub = await js.pull_subscribe(stream=stream_name, durable=consumer_name, subject=subject)

    try:
        while True:
            msgs = await sub.fetch(1)
            for msg in msgs:
                result.append(msg.data.decode() if decode_data else msg.data)
                await msg.ack()
    except nats.errors.TimeoutError:
        pass

    await sub.unsubscribe()

    await nc.drain()
    await nc.close()

    return result


async def add_stream(cluster_inst, stream_name, stream_subjects, **config):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    stream_info = await js.add_stream(name=stream_name, subjects=stream_subjects, **config)
    logging.debug("added NATS jet stream: " + str(stream_info))

    await nc.close()

async def get_stream_info(cluster_inst, stream_name) -> api.StreamInfo:
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    stream_info = await js.stream_info(stream_name)
    logging.debug("recived NATS jet stream info: " + str(stream_info))

    await nc.close()
    return stream_info

async def delete_stream(cluster_inst, stream_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    # Persist messages on 'foo's subject.
    await js.delete_stream(name=stream_name)

    await nc.close()


async def add_durable_consumer(cluster_inst, stream_name, consumer_name, ack_wait_sec = None):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    consumer_config = api.ConsumerConfig(name=consumer_name, durable_name=consumer_name)
    if ack_wait_sec is not None:
        consumer_config.ack_wait = ack_wait_sec

    # Persist messages on 'foo's subject.
    consumer_info = await js.add_consumer(stream=stream_name, config=consumer_config)
    logging.debug("added durable NATS jet stream consumer: " + str(consumer_info))

    await nc.close()


async def get_consumer_info(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    consumer_info = await nc.jetstream().consumer_info(stream_name, consumer_name)
    await nc.close()
    return consumer_info

async def delete_durable_consumer(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    # Persist messages on 'foo's subject.
    await js.delete_consumer(stream_name, consumer_name)

    await nc.close()


async def get_num_ack_pending(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    js = nc.jetstream()

    consumer_info = await js.consumer_info(stream_name, consumer_name)

    await nc.close()
    return consumer_info.num_ack_pending


async def get_delivered_consumer_seq(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    js = nc.jetstream()

    consumer_info = await js.consumer_info(stream_name, consumer_name)

    await nc.close()
    return consumer_info.delivered.consumer_seq


async def get_num_waiting(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    js = nc.jetstream()

    consumer_info = await js.consumer_info(stream_name, consumer_name)

    await nc.close()
    return consumer_info.num_waiting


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

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "test_subject"))

    result = "\n".join(insert_messages)
    nats_helpers.check_result(result, True)


def test_nats_insert_into_missing_stream(nats_cluster):
    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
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

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "test_subject"))
    result = "\n".join(insert_messages)
    nats_helpers.check_result(result, True)

def test_nats_many_subjects_insert_wrong(nats_cluster):

    instance.query(
        """
        CREATE TABLE test.nats (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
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

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "right_insert1"))
    result = "\n".join(insert_messages)
    nats_helpers.check_result(result, True)


def test_nats_many_inserts(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.nats_many (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_subjects = 'test_subject',
                     nats_format = 'TSV',
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.nats_consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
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


def test_nats_restore_failed_connection_without_losses_on_write(nats_cluster):

    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_num_consumers = 2,
                     nats_row_delimiter = '\\n';
        CREATE TABLE test.producer_reconnect (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )

    messages_num = 100000
    values = []
    for i in range(messages_num):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    instance.query_with_retry("INSERT INTO test.producer_reconnect VALUES {}".format(values))

    result = instance.query_with_retry("SELECT count() FROM test.view", sleep_time = 0.1, check_callback = lambda num_rows: int(num_rows) != 0)
    assert(int(result) != 0)

    nats_helpers.kill_nats(nats_cluster)
    time.sleep(4)
    nats_helpers.revive_nats(nats_cluster)

    result = instance.query_with_retry(
        "SELECT count(DISTINCT key) FROM test.view",
        retry_count = 300,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == messages_num)
    assert int(result) == messages_num, "ClickHouse lost some messages: {}".format(result)


RESUBSCRIBE_LOG_LINE = "A subscription stopped consuming from the NATS server, resubscribing"


def _setup_restart_table(subject, consumer_name):
    asyncio.run(add_durable_consumer(cluster, "test_stream", consumer_name))

    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = '{consumer_name}',
                     nats_subjects = '{subject}',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """.format(subject=subject, consumer_name=consumer_name)
    )
    nats_helpers.wait_for_streaming_started(instance, "test.consume")


def _publish_and_expect(subject, keys, total_expected):
    """Publish `keys` and wait until the view holds `total_expected` distinct keys."""
    messages = [json.dumps({"key": key, "value": key}) for key in keys]
    asyncio.run(publish_messages(cluster, "test_stream", subject, messages))

    result = instance.query_with_retry(
        "SELECT count(DISTINCT key) FROM test.view",
        retry_count = 60,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == total_expected)
    assert int(result) == total_expected, "consumption did not resume, view holds {} of {} keys".format(
        result, total_expected)


def _wait_for_parked_pull_request(consumer_name = "test_consumer", time_limit_sec = 60):
    # Waits until the consumer has a pull request parked server side. `num_waiting` counts exactly
    # those, so this reads the precondition off the broker rather than inferring it, and observes the
    # parked request without publishing anything.
    deadline = time.monotonic() + time_limit_sec
    num_waiting = 0
    while time.monotonic() < deadline:
        num_waiting = asyncio.run(get_num_waiting(cluster, "test_stream", consumer_name))
        if num_waiting >= 1:
            return
        time.sleep(0.2)

    raise AssertionError(
        "no pull request is parked for consumer {}: num_waiting is {}".format(consumer_name, num_waiting))


def _restart_nats(nats_cluster, kill = nats_helpers.kill_nats):
    # Restarts the broker with a pull request parked, which is the state that used to leave the table
    # subscribed and permanently silent.
    #
    # Recovery keys on two things, and a restart can land on either: a graceful shutdown answers the
    # outstanding pull request, which closes the subscription client side, while a restart landing in
    # the milliseconds between a re-subscribe and its request being parked leaves the client holding a
    # subscription it has no status for. The reconnect itself is what reports the second one, so no
    # restart needs to be excluded here, and which one a restart lands on need not be known.
    _wait_for_parked_pull_request()

    kill(nats_cluster)
    time.sleep(4)
    nats_helpers.revive_nats(nats_cluster)


def test_nats_jet_stream_resumes_consuming_after_broker_restart(nats_cluster):
    # An asynchronous JetStream pull request is renewed only when a message is delivered, and a
    # reconnect resends the `SUB` line but not the outstanding request, so a broker restart with
    # nothing in flight used to leave the table subscribed and permanently silent. Draining the
    # backlog first is what puts the pull chain in that idle state deterministically.
    _setup_restart_table("test_subject", "test_consumer")

    total_expected = 10
    _publish_and_expect("test_subject", range(0, 10), total_expected)

    _restart_nats(nats_cluster)

    total_expected += 10
    _publish_and_expect("test_subject", range(100, 110), total_expected)


def test_nats_jet_stream_resumes_consuming_after_broker_hard_kill(nats_cluster):
    # A hard kill answers nothing, so no subscription is ever reported as closed: the client keeps
    # handles that still look healthy while the request they wait on died with the broker. Only the
    # reconnect reports this, and it is the same state a restart reaches when it lands between a
    # re-subscribe and its request being parked - the window that made a graceful restart flaky.
    _setup_restart_table("test_subject", "test_consumer")

    total_expected = 10
    _publish_and_expect("test_subject", range(0, 10), total_expected)

    _restart_nats(nats_cluster, kill = nats_helpers.hard_kill_nats)

    total_expected += 10
    _publish_and_expect("test_subject", range(100, 110), total_expected)


IN_SOURCE_RESUBSCRIBE_LOG_LINE = (
    "A subscription stopped consuming from the NATS server, resubscribing within a running query"
)


def test_nats_jet_stream_direct_select_resumes_after_broker_hard_kill(nats_cluster):
    # Unlike the materialized-view path, a direct SELECT owns its consumer until the query ends.
    # Keep that query waiting on a parked pull request, then hard-kill the broker: a reconnect
    # restores the NATS `SUB`, but not the JetStream pull request. The source must therefore
    # re-subscribe itself before the message published after the reconnect can arrive.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        """
    )

    # The query has to still be waiting when the message is published, and the whole broker restart
    # happens inside that wait, so the limit is generous rather than tight: it is a deadline for the
    # restart, not a measurement. The source returns as soon as it has the single row it is asked
    # for, so nothing here is spent waiting when the recovery works.
    select = instance.get_query_request(
        "SELECT key FROM test.consume SETTINGS stream_like_engine_allow_direct_select = 1, rabbitmq_max_wait_ms = 120000",
        timeout=180,
    )
    _wait_for_parked_pull_request()
    _restart_nats(nats_cluster, kill = nats_helpers.hard_kill_nats)

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [json.dumps({"key": 42, "value": 42})]))
    assert TSV(select.get_answer()) == TSV("42")


def test_nats_jet_stream_direct_select_resumes_after_broker_graceful_restart(nats_cluster):
    # The recovery inside a running query keys on two things, and a graceful restart is the one
    # that reaches the other: the broker answers the parked pull request on its way down, and the
    # client closes the subscription in response, so the query is holding a subscription that is
    # invalid long before the connection comes back. The hard kill above never produces that
    # state; it leaves handles that look healthy until the reconnect count says otherwise. So
    # this is a separate contract on the direct-`SELECT` path, where the query performs the
    # `unsubscribe` and `subscribe` itself rather than through the retry loop of the background
    # task: a subscription that turns out to be closed while the broker is still unreachable must
    # not fail the query, it must be replaced once the broker is back.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer"))

    instance.query(
        """
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        """
    )

    # Anchored before the query starts, so a recovery counts however early in the query it runs.
    anchor = nats_helpers.log_line_count(instance)

    select = instance.get_query_request(
        "SELECT key FROM test.consume SETTINGS stream_like_engine_allow_direct_select = 1, rabbitmq_max_wait_ms = 120000",
        timeout=180,
    )
    _wait_for_parked_pull_request()
    _restart_nats(nats_cluster, kill = nats_helpers.kill_nats)

    asyncio.run(publish_messages(nats_cluster, "test_stream", "test_subject", [json.dumps({"key": 42, "value": 42})]))
    assert TSV(select.get_answer()) == TSV("42")

    # The row alone would also be explained by a recovery the background task performed on a
    # consumer the query had already handed back, so require the query to have done it itself.
    assert nats_helpers.count_in_log_after(instance, IN_SOURCE_RESUBSCRIBE_LOG_LINE, anchor) > 0, (
        "the query did not recover its subscription itself")


def test_nats_jet_stream_streaming_drains_local_backlog_after_in_source_recovery(nats_cluster):
    # When a reconnect lands while a streaming source is inside its flush interval, the source
    # itself recovers the subscription. The consumer must then stay subscribed when that source is
    # destroyed: rows beyond the first output block are already delivered to the local queue, and
    # unsubscribing would make the next cycle drop them locally, stalling the view until the server
    # redelivers them after the ACK deadline.
    #
    # The ACK deadline is set far beyond the waits below, so server redelivery cannot make up for a
    # locally dropped backlog: the final assertion holds only if the recovered consumer stayed
    # subscribed and the following streaming cycles drained the local queue.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    # Anchored before the table exists, so the first streaming cycle counts however quickly it
    # starts. A cycle here spans a whole 60 second flush interval, longer than the wait itself, so
    # a first cycle the wait fails to recognize has no successor to fall back on.
    created = nats_helpers.log_line_count(instance)
    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n',
                     nats_max_block_size = 5,
                     nats_flush_interval_ms = 60000,
                     nats_wait_for_flush_interval = 1;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )
    nats_helpers.wait_for_streaming_started(instance, "test.consume", anchor = created)

    # A streaming cycle spans the whole 60 second flush interval, so a reconnect all but always
    # lands mid-cycle, where the source performs the recovery itself. Only that in-source recovery
    # exercises the code path under test, so wait for its log line; in the rare case the reconnect
    # hits the gap between cycles and the background task recovers the subscription instead, the
    # broker is healthy again and the restart can simply be retried.
    anchor = nats_helpers.log_line_count(instance)
    for _ in range(3):
        _restart_nats(nats_cluster, kill = nats_helpers.hard_kill_nats)

        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if nats_helpers.count_in_log_after(instance, IN_SOURCE_RESUBSCRIBE_LOG_LINE, anchor) > 0:
                break
            time.sleep(0.2)
        else:
            continue
        break
    else:
        raise AssertionError("no streaming source performed an in-source recovery")

    # More rows than one output block: the first block ends the recovering source's cycle, and the
    # rest waits in the local queue for the cycles after it.
    _publish_and_expect("test_subject", range(0, 25), 25)


INJECTED_RESUBSCRIBE_FAILURE_LOG_LINE = "Injected failure of resubscribing within a running query"


def test_nats_jet_stream_streaming_recovers_after_a_failed_in_source_resubscribe(nats_cluster):
    # When the in-source recovery of a streaming cycle fails to subscribe again, the consumer goes
    # back to the pool unsubscribed and no longer reports that it needs a resubscribe. The storage
    # has to subscribe it again the way it subscribes consumers for the first time, keeping it
    # subscribed across cycles. Otherwise every following cycle finds it unsubscribed, subscribes it
    # itself and unsubscribes it at the end, so the local queue does not survive between cycles.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    created = nats_helpers.log_line_count(instance)
    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n',
                     nats_max_block_size = 5,
                     nats_flush_interval_ms = 60000,
                     nats_wait_for_flush_interval = 1;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )
    nats_helpers.wait_for_streaming_started(instance, "test.consume", anchor = created)

    # The long flush interval makes the reconnect land mid-cycle, where the source recovers the
    # subscription itself (see the test above); the failpoint fails that recovery once.
    instance.query("SYSTEM ENABLE FAILPOINT nats_fail_resubscribe_within_query")
    try:
        anchor = nats_helpers.log_line_count(instance)
        for _ in range(3):
            _restart_nats(nats_cluster, kill = nats_helpers.hard_kill_nats)

            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if nats_helpers.count_in_log_after(instance, INJECTED_RESUBSCRIBE_FAILURE_LOG_LINE, anchor) > 0:
                    break
                time.sleep(0.2)
            else:
                continue
            break
        else:
            raise AssertionError("no streaming source attempted an in-source recovery")
    finally:
        instance.query("SYSTEM DISABLE FAILPOINT nats_fail_resubscribe_within_query")

    failed = nats_helpers.log_line_count(instance)

    # More rows than one output block, so several cycles consume them.
    _publish_and_expect("test_subject", range(0, 25), 25)

    assert nats_helpers.count_in_log_after(instance, UNSUBSCRIBED_LOG_LINE, failed) == 0, (
        "the consumer was unsubscribed between streaming cycles after the failed resubscribe")


def _wait_for_ack_pending(expected, consumer_name = "test_consumer", time_limit_sec = 60):
    # Waits until the broker counts exactly `expected` messages as delivered and awaiting an
    # acknowledgement, which is how a message the streaming cycle is holding reads from outside.
    deadline = time.monotonic() + time_limit_sec
    num_ack_pending = 0
    while time.monotonic() < deadline:
        num_ack_pending = asyncio.run(get_num_ack_pending(cluster, "test_stream", consumer_name))
        if num_ack_pending == expected:
            return
        time.sleep(0.2)

    raise AssertionError(
        "consumer {} holds {} unacknowledged messages, expected {}".format(
            consumer_name, num_ack_pending, expected))


# The recovery keys on two things, and the two restarts below reach one each: a hard kill answers
# nothing, so only the reconnect count reports it, while a graceful shutdown answers the parked pull
# request and the client closes the subscription in response. What the recovery does with the
# messages the consumer holds - and with the ones `nats_skip_broken_messages` passed over - has to
# be the same on both, and the closed-subscription case is the one where it acknowledges or hands
# back messages through a subscription the client has already marked closed.
BROKER_RESTARTS = [
    pytest.param(nats_helpers.hard_kill_nats, id = "hard_kill"),
    pytest.param(nats_helpers.kill_nats, id = "graceful_restart"),
]


@pytest.mark.parametrize("kill", BROKER_RESTARTS)
def test_nats_jet_stream_skipped_broken_message_is_not_redelivered_after_reconnect(nats_cluster, kill):
    # A cycle that has emitted no rows is not a cycle that has consumed nothing:
    # `nats_skip_broken_messages` makes a message that yields no rows an ordinary outcome, and
    # `consume` takes the message before it is parsed. Reconnect recovery hands back to the broker
    # everything the consumer has consumed but not acknowledged, so recovering on a zero-row cycle
    # would undo the skip - the malformed message is delivered again and parsed again, and a
    # reconnect in front of the first good row can keep the table reprocessing the same bad input.
    #
    # The broker's own delivery counter is the oracle, and it is read while the malformed message is
    # the only one published, so the count is a statement about that message alone: one delivery
    # means the skip survived the reconnect, two mean it was handed back. Losing the recovery's
    # publish can only keep the count at one, so this is asked on both arms; only the
    # acknowledgement itself is asked where the guard below says. The ACK deadline is far beyond
    # every wait here, so a redelivery cannot come from anywhere else. The flush interval keeps the
    # cycle open across a broker restart, which `docker kill` alone can stretch past half a minute,
    # and `nats_max_block_size = 1` ends the cycle at the first row instead.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    # Anchored before the table exists, so the first streaming cycle counts however quickly it
    # starts - the cycles here are longer than the wait itself.
    created = nats_helpers.log_line_count(instance)
    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n',
                     nats_skip_broken_messages = 1000,
                     nats_max_block_size = 1,
                     nats_flush_interval_ms = 300000,
                     nats_wait_for_flush_interval = 1;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )
    nats_helpers.wait_for_streaming_started(instance, "test.consume", anchor = created)

    # Values the format cannot parse into the column types. The cycle skips the message and keeps
    # waiting for the rest of the flush interval, which is the state under test: an unacknowledged
    # message held by a source that has emitted nothing.
    asyncio.run(publish_messages(
        cluster, "test_stream", "test_subject", [json.dumps({"key": "not a number", "value": "neither"})]))
    _wait_for_ack_pending(1)

    # Anchored immediately before the restart, so the recovery the wait below looks for is the one
    # this restart provokes rather than an earlier one.
    recovery_anchor = nats_helpers.log_line_count(instance)

    _restart_nats(nats_cluster, kill = kill)

    # The restart lands inside the same cycle, while the skipped message is still held: the wait
    # above read that state off the broker, and the flush interval is far longer than the restart
    # takes.
    #
    # Only a recovery the source performs inside its own cycle holds a skipped message across the
    # reconnect. The background task reaches a consumer between cycles instead, where the cycle it
    # follows has already acknowledged what it held, so accepting that line would let the assertions
    # below pass on a run that never reached the state under test. Retrying is not available for the
    # same reason: a second restart would land after that acknowledgement.
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if nats_helpers.count_in_log_after(instance, IN_SOURCE_RESUBSCRIBE_LOG_LINE, recovery_anchor) > 0:
            break
        time.sleep(0.2)
    else:
        raise AssertionError("no streaming source performed an in-source recovery")

    # The replacement subscription has its own request parked, so the recovery has finished rather
    # than still being in flight when the counter is read.
    _wait_for_parked_pull_request()

    # Only the hard kill can be asked for the acknowledgement itself. It answers nothing on its way
    # out, so the recovery runs after the client has reconnected and its acknowledgement reaches a
    # live broker. A graceful shutdown answers the parked pull request as it exits, so the recovery
    # publishes into a connection whose JetStream side is already down, and neither `natsMsg_Ack` nor
    # `natsMsg_Nak` waits for the server, so the publish can be lost and the floor stay at zero.
    if kill is nats_helpers.hard_kill_nats:
        # The recovery acknowledged the skipped message and the broker has it, so the skip is
        # committed rather than merely not redelivered yet.
        _wait_for_ack_floor(1)

    # A hand-back is a NAK, which the broker redelivers at once, so one delivery for the single
    # message published so far means the skip survived the reconnect. This holds on both arms: the
    # cycle consumed the message before the restart, so one delivery is the floor, and losing the
    # recovery's publish can only keep the count there.
    consumer_seq = asyncio.run(get_delivered_consumer_seq(cluster, "test_stream", "test_consumer"))
    assert consumer_seq == 1, (
        "the skipped message was handed back to the broker and delivered again: "
        "{} deliveries for one message".format(consumer_seq))

    # A stale subscription consumes nothing, so the view holding this row also means the recovery
    # did happen - deferred to a cycle that holds nothing rather than skipped altogether. The row
    # ends the cycle that consumes it.
    messages = [json.dumps({"key": 42, "value": 42})]
    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", messages))
    result = instance.query_with_retry(
        "SELECT count() FROM test.view",
        retry_count = 120,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == 1)
    assert int(result) == 1, "consumption did not resume, view holds {} rows".format(result)


@pytest.mark.parametrize("kill", BROKER_RESTARTS)
def test_nats_jet_stream_direct_select_resumes_after_skipped_broken_message(nats_cluster, kill):
    # A direct `SELECT` owns its consumer for the whole query, so the query itself has to notice a
    # reconnect and replace the stale pull subscription. A message it passed over because of
    # `nats_skip_broken_messages` must not stand in the way of that: nothing is waiting for it to
    # become a row, so the recovery hands it back to the broker instead of holding the resubscribe
    # up, and the rows published after the reconnect reach this query rather than leaving it to sit
    # on a stale subscription until `rabbitmq_max_wait_ms` runs out. With `nats_commit_on_select`
    # the redelivery is skipped again and acknowledged where the query commits what it read, so
    # after a hard kill the skip costs one extra delivery and nothing is left outstanding. A
    # graceful shutdown can lose the hand-back on its way out, and then the broker never redelivers:
    # the count stays at two and the skipped message stays outstanding until the ACK deadline.
    #
    # The ACK deadline is far beyond every wait below, so a redelivery can only come from the
    # recovery handing the message back, which makes the broker's own counters the oracle.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    instance.query(
        """
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n',
                     nats_skip_broken_messages = 1000,
                     nats_commit_on_select = 1;
        """
    )

    # Values the format cannot parse into the column types. The query consumes this message, emits
    # nothing for it and keeps waiting, which is the state under test: an unacknowledged message
    # held by a query that has produced no rows.
    asyncio.run(publish_messages(
        cluster, "test_stream", "test_subject", [json.dumps({"key": "not a number", "value": "neither"})]))

    # The whole broker restart happens inside this wait, so the limit is a deadline for the restart
    # rather than a measurement; a query that recovers its subscription returns as soon as it has
    # the row published below.
    select = instance.get_query_request(
        "SELECT key FROM test.consume SETTINGS stream_like_engine_allow_direct_select = 1, rabbitmq_max_wait_ms = 120000",
        timeout = 180,
    )
    _wait_for_ack_pending(1)

    _restart_nats(nats_cluster, kill = kill)

    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", [json.dumps({"key": 42, "value": 42})]))
    assert TSV(select.get_answer()) == TSV("42")

    # The query returned a row, so it committed what it read, and the message it passed over is not
    # part of that: the recovery had to hand it back to the broker rather than commit it on behalf of
    # a query that had returned nothing yet, which is what a cancelled query must not leave behind.
    # A graceful shutdown answers the parked pull request as it exits, so there the recovery publishes
    # into a connection whose JetStream side is already going down and the hand-back can be dropped;
    # a hard kill answers nothing, so its recovery reaches a live broker.
    _wait_for_the_skipped_message_not_to_be_committed(
        hand_back_may_be_lost = kill is not nats_helpers.hard_kill_nats)

    # The query did commit, so the row it returned is consumed by the time it returns, and so is the
    # skipped message where its redelivery reached the query before that row did. It does not have
    # to: a direct `SELECT` returns as soon as it has a row, and a graceful shutdown can lose the
    # redelivery on the wire (the broker counts it as delivered, the client never sees it), leaving
    # it outstanding until the ACK deadline with nothing left to pull it. What must hold is that the
    # only thing the broker may still count as outstanding is that skipped message, never the row.
    _wait_for_nothing_but_the_first_message_outstanding()


def _wait_for_the_skipped_message_not_to_be_committed(
        hand_back_may_be_lost, consumer_name = "test_consumer", time_limit_sec = 60):
    # A hand-back is a NAK, which the broker redelivers at once, so a third delivery for two messages
    # is the skipped message going back and being skipped again. Where that NAK can be dropped there
    # is no third delivery, and then what the broker holds is what says the message was not
    # committed: a NAK it never saw leaves the message delivered and unacknowledged, so it is the one
    # message outstanding with the acknowledgement floor still below it, while a commit moves that
    # floor past it and so reaches neither state.
    deadline = time.monotonic() + time_limit_sec
    info = None
    while time.monotonic() < deadline:
        info = asyncio.run(get_consumer_info(cluster, "test_stream", consumer_name))
        if info.delivered.consumer_seq >= 3:
            return
        if hand_back_may_be_lost and info.num_ack_pending == 1 and info.ack_floor.stream_seq == 0:
            logging.debug("the hand-back did not reach the broker: {} deliveries, {} outstanding".format(
                info.delivered.consumer_seq, info.num_ack_pending))
            return
        time.sleep(0.2)

    raise AssertionError(
        "the recovery acknowledged the skipped message before the query committed anything: "
        "{} deliveries for two messages, {} outstanding, acknowledgement floor {}".format(
            info.delivered.consumer_seq, info.num_ack_pending, info.ack_floor.stream_seq))


def _wait_for_nothing_but_the_first_message_outstanding(consumer_name = "test_consumer", time_limit_sec = 60):
    # With two messages in the stream, an acknowledgement floor of zero together with a single
    # outstanding message means the first one is outstanding and the second acknowledged.
    deadline = time.monotonic() + time_limit_sec
    info = None
    while time.monotonic() < deadline:
        info = asyncio.run(get_consumer_info(cluster, "test_stream", consumer_name))
        if info.num_ack_pending == 0:
            return
        if info.num_ack_pending == 1 and info.ack_floor.stream_seq == 0:
            return
        time.sleep(0.2)

    raise AssertionError(
        "consumer {} holds {} unacknowledged messages with acknowledgement floor {}".format(
            consumer_name, info.num_ack_pending, info.ack_floor.stream_seq))


def test_nats_jet_stream_direct_select_does_not_commit_a_skipped_message_when_cancelled(nats_cluster):
    # `nats_commit_on_select` commits only what the read returns, and reconnect recovery runs long
    # before that commit point. A query that skipped a malformed message, replaced its subscription
    # after a reconnect and was then cancelled without returning a single row must leave that
    # message to the next reader, exactly like the messages it had read but not returned.
    #
    # The ACK deadline is far beyond every wait below, so a redelivery can only come from the
    # recovery handing the message back, and nothing but this query can acknowledge one.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    instance.query(
        """
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n',
                     nats_skip_broken_messages = 1000,
                     nats_commit_on_select = 1;
        """
    )

    asyncio.run(publish_messages(
        cluster, "test_stream", "test_subject", [json.dumps({"key": "not a number", "value": "neither"})]))

    # Nothing is published for this query to return, so it waits out the limit unless it is
    # cancelled first, which is what happens below.
    select = instance.get_query_request(
        "SELECT key FROM test.consume SETTINGS stream_like_engine_allow_direct_select = 1, rabbitmq_max_wait_ms = 120000",
        timeout = 180,
    )
    _wait_for_ack_pending(1)

    _restart_nats(nats_cluster, kill = nats_helpers.hard_kill_nats)

    # A pull request parked after the restart can only come from this query: it holds the consumer
    # for as long as it runs, so the recovery has happened by the time the broker counts one, and
    # whatever the recovery did with the skipped message it has done by then.
    _wait_for_parked_pull_request()

    instance.query("SYSTEM CANCEL test.consume")
    assert TSV(select.get_answer()) == TSV("")

    # The cancelled read returned nothing, so it committed nothing: the malformed message went back
    # to the broker at the resubscribe, was delivered a second time and is waiting to be read again.
    # Acknowledging it in the recovery would leave one delivery and nothing pending, putting a
    # message out of reach of every later query without a single row having been returned for it.
    deadline = time.monotonic() + 60
    consumer_seq = 0
    while time.monotonic() < deadline:
        consumer_seq = asyncio.run(get_delivered_consumer_seq(cluster, "test_stream", "test_consumer"))
        if consumer_seq >= 2:
            break
        time.sleep(0.2)

    assert consumer_seq >= 2, (
        "the cancelled query consumed the message it skipped: "
        "{} deliveries for one message".format(consumer_seq))

    _wait_for_ack_pending(1)


def test_nats_jet_stream_direct_select_does_not_consume_skipped_broken_message(nats_cluster):
    # The same reconnect recovery with `nats_commit_on_select` left at its default `0`, where a
    # direct read must consume nothing at all: the query never commits, so the message it passed
    # over because of `nats_skip_broken_messages` has to go back to the broker with everything else
    # the recovery hands back, and the next query gets to see it again. Acknowledging it there would
    # consume a message on behalf of an uncommitted read and put it out of reach for good.
    #
    # The ACK deadline is far beyond every wait below, so a redelivery can only come from the
    # recovery handing the message back, which makes the broker's delivery counter the oracle.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    instance.query(
        """
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n',
                     nats_skip_broken_messages = 1000;
        """
    )

    asyncio.run(publish_messages(
        cluster, "test_stream", "test_subject", [json.dumps({"key": "not a number", "value": "neither"})]))

    select = instance.get_query_request(
        "SELECT key FROM test.consume SETTINGS stream_like_engine_allow_direct_select = 1, rabbitmq_max_wait_ms = 120000",
        timeout = 180,
    )
    _wait_for_ack_pending(1)

    _restart_nats(nats_cluster, kill = nats_helpers.hard_kill_nats)

    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", [json.dumps({"key": 42, "value": 42})]))
    assert TSV(select.get_answer()) == TSV("42")

    # Three deliveries for two messages: the skipped one was handed back and delivered again. Two
    # would mean the uncommitted query acknowledged it.
    deadline = time.monotonic() + 60
    consumer_seq = 0
    while time.monotonic() < deadline:
        consumer_seq = asyncio.run(get_delivered_consumer_seq(cluster, "test_stream", "test_consumer"))
        if consumer_seq >= 3:
            break
        time.sleep(0.2)

    assert consumer_seq >= 3, (
        "an uncommitted direct SELECT acknowledged the message it skipped: "
        "{} deliveries for two messages".format(consumer_seq))


def test_nats_jet_stream_keeps_buffered_backlog_across_broker_restart(nats_cluster):
    # Reconnect recovery re-subscribes the consumer, and the local queue of messages the broker had
    # already delivered used to go with the stale subscription. Those rows are in this server's
    # hands: dropping them leaves the view short until JetStream redelivers them, a whole ACK
    # deadline later. The deadline here is far beyond every wait below, so redelivery cannot cover
    # for a dropped backlog - the final count holds only if the buffered messages survived the
    # recovery.
    total_expected = 3000
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    # Published before the table exists, so the whole backlog is waiting when it subscribes: the
    # client pulls it into the local queue far faster than the streaming cycles insert it, which is
    # what leaves a large buffered backlog for the restart below to land on.
    messages = [json.dumps({"key": key, "value": key}) for key in range(total_expected)]
    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", messages))

    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n',
                     nats_max_block_size = 5;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )

    # Blocks of five rows make every streaming cycle insert a handful at a time, so the view
    # crossing this mark means consuming is well under way while most of the backlog is still
    # buffered locally.
    consumed = instance.query_with_retry(
        "SELECT count() FROM test.view",
        retry_count = 600,
        sleep_time = 0.1,
        check_callback = lambda num_rows: int(num_rows) >= 50)
    assert int(consumed) >= 50, "streaming did not start, the view holds {} rows".format(consumed)
    assert int(consumed) < total_expected, "the whole backlog was consumed before the restart"

    nats_helpers.hard_kill_nats(nats_cluster)
    time.sleep(4)
    nats_helpers.revive_nats(nats_cluster)

    result = instance.query_with_retry(
        "SELECT count(DISTINCT key) FROM test.view",
        retry_count = 120,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == total_expected)
    assert int(result) == total_expected, "the buffered backlog was dropped, view holds {} of {} keys".format(
        result, total_expected)


UNSUBSCRIBED_LOG_LINE = "Consumer unsubscribed"


def test_nats_jet_stream_returns_buffered_backlog_to_the_broker_when_unsubscribing(nats_cluster):
    # A table that keeps consuming can have its subscription replaced under it - by reconnect
    # recovery, by a `SYSTEM STOP`, or by the last materialized view going away - and has to part
    # with the messages the broker had already delivered into the local queue, because a `natsMsg`
    # cannot outlive the subscription it arrived on. Those are not lost rows from the broker's
    # point of view: it counts them as delivered and awaiting an acknowledgement, so destroying
    # them locally makes them unreachable until the ACK deadline. Handing them back with
    # `natsMsg_Nak` while the subscription is still alive is what keeps them reachable, and it is
    # what closes the window where a message arrives in the moment between a recovery deciding the
    # queue is empty and that queue being finished.
    #
    # Dropping the last view reaches that state deterministically: nothing pops the local queue
    # from the moment the view is gone, so it is certainly holding a large backlog when the
    # consumer is unsubscribed. The ACK deadline is far beyond every wait below, so server-side
    # redelivery cannot make up for a backlog that was destroyed instead of returned.
    total_expected = 3000
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    # Published before the table exists, so the whole backlog is waiting when it subscribes: the
    # client pulls it into the local queue far faster than the streaming cycles insert it.
    messages = [json.dumps({"key": key, "value": key}) for key in range(total_expected)]
    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", messages))

    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n',
                     nats_max_block_size = 5;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )

    # Blocks of five rows make every streaming cycle insert a handful at a time, so the view
    # crossing this mark means consuming is well under way while most of the backlog is still
    # buffered locally.
    consumed = instance.query_with_retry(
        "SELECT count() FROM test.view",
        retry_count = 600,
        sleep_time = 0.1,
        check_callback = lambda num_rows: int(num_rows) >= 50)
    assert int(consumed) >= 50, "streaming did not start, the view holds {} rows".format(consumed)
    assert int(consumed) < total_expected, "the whole backlog was consumed before the view was dropped"

    anchor = nats_helpers.log_line_count(instance)
    assert anchor > 0, "log offset anchor is not a line number: {}".format(anchor)

    instance.query("DROP VIEW test.consumer")

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if nats_helpers.count_in_log_after(instance, UNSUBSCRIBED_LOG_LINE, anchor) > 0:
            break
        time.sleep(0.2)
    else:
        raise AssertionError("the consumer stayed subscribed after the last view was dropped")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )

    result = instance.query_with_retry(
        "SELECT count(DISTINCT key) FROM test.view",
        retry_count = 120,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == total_expected)
    assert int(result) == total_expected, (
        "the buffered backlog was destroyed instead of returned to the broker, view holds {} of {} keys".format(
            result, total_expected))


def test_nats_jet_stream_does_not_acknowledge_messages_discarded_by_a_view_dropped_mid_cycle(nats_cluster):
    # A streaming cycle checks that views are attached and then has its insert pipeline built, which
    # looks them up again. A `DROP VIEW` landing between the two leaves the pipeline with nowhere to
    # insert into: it discards what the sources consume, and the cycle used to acknowledge those
    # messages all the same, so the broker counted as consumed a block of rows that reached no
    # table. The gap is a millisecond wide, so a failpoint holds a cycle open exactly there.
    #
    # The ACK deadline is far beyond every wait below, so the rows can only reach the view attached
    # afterwards if the cycle handed them back rather than acknowledging them.
    total_expected = 10
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )
    nats_helpers.wait_for_streaming_started(instance, "test.consume")

    # Streaming is under way, so the next cycle stops right before it builds the insert pipeline,
    # having already found the view attached.
    instance.query("SYSTEM ENABLE FAILPOINT nats_pause_before_building_insert_pipeline")
    instance.query("SYSTEM WAIT FAILPOINT nats_pause_before_building_insert_pipeline PAUSE")

    # Delivered into the consumer's local queue while the cycle is held, so the cycle has something
    # to consume once it goes on. The broker counts them as delivered and awaiting acknowledgement.
    messages = [json.dumps({"key": key, "value": key}) for key in range(total_expected)]
    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", messages))
    _wait_for_ack_pending(total_expected)

    anchor = nats_helpers.log_line_count(instance)
    assert anchor > 0, "log offset anchor is not a line number: {}".format(anchor)

    instance.query("DROP VIEW test.consumer")
    instance.query("SYSTEM DISABLE FAILPOINT nats_pause_before_building_insert_pipeline")

    # The released cycle finds no view to stream to, and the task unsubscribes its consumers once it
    # notices the last view is gone, handing back whatever they hold. Waiting for that makes the
    # count below a statement about what the released cycle did with the messages, not about a
    # view recreated before it ran.
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if nats_helpers.count_in_log_after(instance, UNSUBSCRIBED_LOG_LINE, anchor) > 0:
            break
        time.sleep(0.2)
    else:
        raise AssertionError("the consumer stayed subscribed after the last view was dropped")

    instance.query(
        """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )

    result = instance.query_with_retry(
        "SELECT count(DISTINCT key) FROM test.view",
        retry_count = 60,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == total_expected)
    assert int(result) == total_expected, (
        "the cycle that had no view to stream to acknowledged the messages it discarded, "
        "view holds {} of {} keys".format(result, total_expected))


NOTHING_TO_STREAM_TO_LOG_LINE = "nothing to stream to"


def test_nats_jet_stream_does_not_acknowledge_messages_discarded_by_a_view_detached_mid_cycle(nats_cluster):
    # The detach twin of the test above. Unlike `DROP VIEW`, a plain `DETACH TABLE` keeps the view
    # registered as a dependency of the `NATS` table, so a cycle that decides whether it has anywhere
    # to stream to by the dependency metadata alone would go on to consume into the discarding
    # pipeline and acknowledge. The view stays a dependency, so the consumer stays subscribed and
    # keeps the held messages locally: they can only reach the re-attached view if the held cycle
    # left them alone.
    total_expected = 10
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )
    nats_helpers.wait_for_streaming_started(instance, "test.consume")

    instance.query("SYSTEM ENABLE FAILPOINT nats_pause_before_building_insert_pipeline")
    instance.query("SYSTEM WAIT FAILPOINT nats_pause_before_building_insert_pipeline PAUSE")

    messages = [json.dumps({"key": key, "value": key}) for key in range(total_expected)]
    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", messages))
    _wait_for_ack_pending(total_expected)

    anchor = nats_helpers.log_line_count(instance)
    assert anchor > 0, "log offset anchor is not a line number: {}".format(anchor)

    instance.query("DETACH TABLE test.consumer")
    instance.query("SYSTEM DISABLE FAILPOINT nats_pause_before_building_insert_pipeline")

    # The released cycle must notice that the view is gone. Waiting for that makes the count below
    # a statement about what the released cycle did with the messages, not about a view attached
    # again before it ran.
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if nats_helpers.count_in_log_after(instance, NOTHING_TO_STREAM_TO_LOG_LINE, anchor) > 0:
            break
        time.sleep(0.2)
    else:
        raise AssertionError("the released cycle did not report that the view was gone")

    instance.query("ATTACH TABLE test.consumer")

    result = instance.query_with_retry(
        "SELECT count(DISTINCT key) FROM test.view",
        retry_count = 60,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == total_expected)
    assert int(result) == total_expected, (
        "the cycle that had no view to stream to acknowledged the messages it discarded, "
        "view holds {} of {} keys".format(result, total_expected))


def _wait_for_ack_floor(expected, consumer_name = "test_consumer", time_limit_sec = 60):
    # Waits until the broker has every message up to stream sequence `expected` acknowledged, which
    # is how a stream consumed and committed in full reads from outside.
    deadline = time.monotonic() + time_limit_sec
    ack_floor = 0
    while time.monotonic() < deadline:
        info = asyncio.run(get_consumer_info(cluster, "test_stream", consumer_name))
        ack_floor = info.ack_floor.stream_seq
        if ack_floor == expected:
            return
        time.sleep(0.2)

    raise AssertionError(
        "consumer {} has acknowledged messages up to stream sequence {}, expected {}".format(
            consumer_name, ack_floor, expected))


def test_nats_jet_stream_streams_to_a_materialized_view_with_a_null_target(nats_cluster):
    # A materialized view whose target is `Null` is a legitimate way to consume a stream for its
    # side effects (or to drop it on the floor on purpose): the insert pipeline it produces ends in
    # the same discarding sink as the pipeline of a table whose last view was dropped mid-cycle. The
    # cycle must tell the two apart by the dependency metadata and keep streaming - and, with
    # JetStream, acknowledging - rather than treating the view as absent and never consuming.
    total_expected = 10
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    instance.query(
        """
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE MATERIALIZED VIEW test.consumer ENGINE = Null AS
            SELECT * FROM test.consume;
        """
    )
    nats_helpers.wait_for_streaming_started(instance, "test.consume")

    messages = [json.dumps({"key": key, "value": key}) for key in range(total_expected)]
    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", messages))

    # Consumed and committed: the broker has every message acknowledged. A table that mistook the
    # `Null` target for a dropped view would never build a source, and the floor would stay at zero.
    _wait_for_ack_floor(total_expected)


def test_nats_jet_stream_streams_to_a_fan_out_with_a_null_target(nats_cluster):
    # The same with a view that has somewhere to insert into next to the `Null` one: every row
    # reaches the real target, and the discarding sink of the other branch does not stop the cycle.
    total_expected = 10
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        CREATE MATERIALIZED VIEW test.discarding_consumer ENGINE = Null AS
            SELECT * FROM test.consume;
        """
    )
    nats_helpers.wait_for_streaming_started(instance, "test.consume")

    messages = [json.dumps({"key": key, "value": key}) for key in range(total_expected)]
    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", messages))

    result = instance.query_with_retry(
        "SELECT count(DISTINCT key) FROM test.view",
        retry_count = 60,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == total_expected)
    assert int(result) == total_expected, "view holds {} of {} keys".format(result, total_expected)

    _wait_for_ack_floor(total_expected)


def _leave_a_subscribed_consumer_without_views(detached):
    # Leaves the table with no view attached and a consumer that a direct `SELECT` handed back still
    # subscribed, holding `detached` messages in its local queue. Returns the query that attaches
    # the view again.
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    # A short flush interval keeps the streaming cycles short, so the `SELECT` below gets the
    # consumer as soon as the cycle that is holding it ends.
    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n',
                     nats_flush_interval_ms = 1000;
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.consume")

    create_view = """
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    instance.query(create_view)
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.consume")
    _publish_and_expect("test_subject", range(20), 20)

    # The streaming task notices the dropped view on its next run, up to half a second after the
    # `DROP VIEW`, and unsubscribes whatever consumer is in the pool at that moment. The `SELECT`
    # has to take the consumer out of the pool before that run: both statements go over a single
    # client connection, so the query is planned a few milliseconds after the drop completes, not
    # after a second round trip into the container, which is slower than the task on a sanitizer
    # build. The query then holds the consumer well past that run, and the task, which is not
    # rescheduled once it finds no view, never reaches it again. Whether the query really found
    # the consumer subscribed shows in the log: a consumer the query had to subscribe itself is
    # unsubscribed again when the query ends, and one it found subscribed is not.
    for _ in range(5):
        anchor = nats_helpers.log_line_count(instance)
        instance.query(
            """
            DROP VIEW test.consumer;
            SELECT * FROM test.consume SETTINGS rabbitmq_max_wait_ms = 5000;
            """
        )
        time.sleep(1)
        if nats_helpers.count_in_log_after(instance, UNSUBSCRIBED_LOG_LINE, anchor) == 0:
            break
        instance.query(create_view)
        nats_helpers.wait_for_mv_attached_to_table(instance, "test.consume")
    else:
        raise AssertionError("no direct SELECT got hold of a consumer that was still subscribed")

    # The subscription the query left behind keeps a pull request parked, so what is published now
    # is delivered into the local queue of a table that is not streaming. The broker counting all
    # of it as awaiting an acknowledgement is what proves it got there.
    _wait_for_parked_pull_request()
    messages = [json.dumps({"key": key, "value": key}) for key in range(100, 100 + detached)]
    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", messages))
    _wait_for_ack_pending(detached)

    return create_view


def test_nats_jet_stream_hands_back_the_backlog_of_a_consumer_a_direct_select_left_subscribed(nats_cluster):
    # Once the last materialized view is gone the streaming task unsubscribes the consumers, but it
    # only reaches the ones in the pool at that moment. A direct `SELECT` issued right after the
    # `DROP VIEW` takes the consumer out of the pool still subscribed and hands it back that way,
    # and nothing unsubscribes it afterwards: everything published while no view is attached lands
    # in its local queue. Attaching a view again must part with that backlog the way dropping a
    # view does - by handing it back to the broker while the subscription it arrived on is still
    # alive - rather than by clearing the queue under a live subscription, which the client can
    # keep appending to and which the broker counts as delivered until the ACK deadline. The
    # deadline here is far beyond every wait below, so the final count holds only if the backlog
    # was returned.
    detached = 100
    create_view = _leave_a_subscribed_consumer_without_views(detached)

    # Another direct `SELECT` takes the same subscribed consumer and returns a row from that backlog
    # without committing it. The query leaves the consumer subscribed, so the row it read has to go
    # back to the broker when it ends rather than wait for the ACK deadline.
    read = instance.query("SELECT count() FROM test.consume SETTINGS rabbitmq_max_wait_ms = 5000")
    assert int(read) >= 1, "the direct SELECT read nothing of a backlog of {} messages".format(detached)

    instance.query(create_view)
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.consume")

    # Both what was buffered while detached and what arrives afterwards have to reach the view: a
    # backlog cleared locally instead of returned stays unreachable for the whole ACK deadline.
    _publish_and_expect("test_subject", range(20, 40), 20 + detached + 20)


def test_nats_jet_stream_stop_unsubscribes_a_consumer_a_direct_select_left_subscribed(nats_cluster):
    # A stopped table must hold no subscription, even with no view attached: `SYSTEM STOP` has to
    # unsubscribe the consumer a direct `SELECT` handed back still subscribed, returning its backlog
    # to the broker. Without that nothing unsubscribes it while no view is attached. A returned
    # message still counts as awaiting an acknowledgement until a pull request takes it again, so
    # the broker cannot show the return before a view is attached; the ACK deadline is far beyond
    # every wait below, so the final count holds only if the backlog was returned.
    detached = 100
    create_view = _leave_a_subscribed_consumer_without_views(detached)

    anchor = nats_helpers.log_line_count(instance)
    instance.query("SYSTEM STOP test.consume")
    deadline = time.monotonic() + 60
    while nats_helpers.count_in_log_after(instance, UNSUBSCRIBED_LOG_LINE, anchor) == 0:
        assert time.monotonic() < deadline, "SYSTEM STOP did not unsubscribe the consumer of a table with no view"
        time.sleep(0.2)

    instance.query("SYSTEM START test.consume")
    instance.query(create_view)
    nats_helpers.wait_for_mv_attached_to_table(instance, "test.consume")
    _publish_and_expect("test_subject", range(20, 40), 20 + detached + 20)


def test_nats_jet_stream_direct_select_hands_back_the_backlog_it_did_not_read(nats_cluster):
    # A direct `SELECT` that finds its consumer unsubscribed subscribes it itself and unsubscribes
    # it again when the query ends. `read` gives each of those sources `max_block_size = 1` while
    # the pull subscription keeps unbounded pending limits, so the query returns its first row while
    # the client has already delivered the rest of the backlog into the local queue. Those messages
    # owe their rows to nothing - the query is over and has committed only what it returned - and
    # the subscription they arrived on is about to be destroyed, so they have to go back to the
    # broker while it is still alive. Destroying them instead leaves the broker counting them as
    # delivered until the ACK deadline, which is far beyond every wait below, so both the
    # acknowledgement count and the view attached afterwards hold only if the backlog was returned.
    total_expected = 500
    asyncio.run(add_durable_consumer(cluster, "test_stream", "test_consumer", ack_wait_sec = 600))

    instance.query(
        """
        CREATE TABLE test.consume (key UInt64, value UInt64)
            ENGINE = NATS
            SETTINGS nats_url = 'nats1:4444',
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'JSONEachRow',
                     nats_row_delimiter = '\\n';
        """
    )
    nats_helpers.wait_for_table_is_ready(instance, "test.consume")

    # Published with no view attached, so the whole backlog is waiting when the query below
    # subscribes and the client pulls far more of it than the single row the query returns.
    messages = [json.dumps({"key": key, "value": key}) for key in range(total_expected)]
    asyncio.run(publish_messages(cluster, "test_stream", "test_subject", messages))

    read = instance.query("SELECT count() FROM test.consume SETTINGS rabbitmq_max_wait_ms = 5000")
    assert int(read) >= 1, "the direct SELECT read nothing of a backlog of {} messages".format(total_expected)

    logging.debug("consumer state after the direct SELECT: {}".format(
        asyncio.run(get_consumer_info(cluster, "test_stream", "test_consumer"))))

    instance.query(
        """
        CREATE TABLE test.view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.consumer TO test.view AS
            SELECT * FROM test.consume;
        """
    )

    result = instance.query_with_retry(
        "SELECT count(DISTINCT key) FROM test.view",
        retry_count = 120,
        sleep_time = 1,
        check_callback = lambda num_rows: int(num_rows) == total_expected)
    assert int(result) == total_expected, (
        "the backlog the direct SELECT did not read was destroyed instead of returned to the broker, "
        "view holds {} of {} keys".format(result, total_expected))


def test_nats_jet_stream_resumes_consuming_after_two_broker_restarts(nats_cluster):
    # A one-shot recovery would pass the single-restart test above, so require it to work twice.
    _setup_restart_table("test_subject", "test_consumer")

    total_expected = 10
    _publish_and_expect("test_subject", range(0, 10), total_expected)

    for round_index in range(2):
        first_key = 100 + round_index * 100
        _restart_nats(nats_cluster)

        total_expected += 10
        _publish_and_expect("test_subject", range(first_key, first_key + 10), total_expected)


def test_nats_jet_stream_does_not_resubscribe_while_healthy(nats_cluster):
    # The recovery keys on a subscription the client has closed, so a healthy consumer must never
    # trigger it: an ordinary reconnect does not close a subscription, and firing per streaming
    # cycle would tear down and rebuild the subscription every few hundred milliseconds.
    _setup_restart_table("test_subject", "test_consumer")

    # The count is anchored to an absolute log offset, so zero means zero: no such line was written
    # after this point, however much else the instance logged meanwhile.
    anchor = nats_helpers.log_line_count(instance)
    assert anchor > 0, "log offset anchor is not a line number: {}".format(anchor)

    for round_index in range(3):
        first_key = round_index * 10
        _publish_and_expect("test_subject", range(first_key, first_key + 10), first_key + 10)

    time.sleep(5)

    assert nats_helpers.log_line_count(instance) >= anchor, "the log rotated, the offset is stale"
    resubscribes = nats_helpers.count_in_log_after(instance, RESUBSCRIBE_LOG_LINE, anchor)
    assert resubscribes == 0, "resubscribed {} times without a broker restart".format(resubscribes)


def test_nats_jet_stream_settles_after_one_broker_restart(nats_cluster):
    # After recovering, the table must stop resubscribing. A detector that keeps reporting a dead
    # subscription would fire on every streaming cycle instead, so bound the count over a quiet
    # period rather than only checking that consumption resumed.
    _setup_restart_table("test_subject", "test_consumer")

    total_expected = 10
    _publish_and_expect("test_subject", range(0, 10), total_expected)

    recovery_anchor = nats_helpers.log_line_count(instance)
    _restart_nats(nats_cluster)

    total_expected += 10
    _publish_and_expect("test_subject", range(100, 110), total_expected)

    # Positive control for the zero-count assertions below and in the healthy-consumer test: the
    # restart above must have recovered through this exact line, so if the production message ever
    # changes those assertions start failing here instead of silently passing on a literal nothing
    # emits any more.
    assert nats_helpers.count_in_log_after(instance, RESUBSCRIBE_LOG_LINE, recovery_anchor) > 0, (
        "consuming resumed without recovering through {!r}, so a zero count proves nothing".format(
            RESUBSCRIBE_LOG_LINE))

    # A closure queued while the broker was still coming up can arrive shortly after consuming
    # resumed, so let that pass before measuring. What is asserted is that recovery then STAYS
    # quiet: a detector that keeps reporting a dead subscription fires on every streaming cycle and
    # so keeps adding lines here.
    time.sleep(5)

    # The count is anchored to an absolute log offset, so zero means zero: no such line was written
    # after this point, however much else the instance logged meanwhile.
    anchor = nats_helpers.log_line_count(instance)
    assert anchor > 0, "log offset anchor is not a line number: {}".format(anchor)

    time.sleep(10)

    # The streaming task reschedules about twice a second, so a detector stuck reporting a dead
    # subscription would add tens of lines over this window.
    assert nats_helpers.log_line_count(instance) >= anchor, "the log rotated, the offset is stale"
    resubscribes = nats_helpers.count_in_log_after(instance, RESUBSCRIBE_LOG_LINE, anchor)
    assert resubscribes == 0, "kept resubscribing after recovery: {} more lines".format(resubscribes)


def test_nats_jet_stream_resumes_consuming_multiple_subjects_after_broker_restart(nats_cluster):
    # One pull subscription per subject, and both have to resume: recovery keys on any of them
    # being closed and then re-subscribes the consumer as a whole.
    _setup_restart_table("test_subject,right_insert1", "test_consumer")

    total_expected = 10
    _publish_and_expect("test_subject", range(0, 10), total_expected)

    _restart_nats(nats_cluster)

    # Both subjects are asserted separately, so recovering only the one that reported closed would
    # leave the other silent and fail here.
    total_expected += 10
    _publish_and_expect("test_subject", range(100, 110), total_expected)

    total_expected += 10
    _publish_and_expect("right_insert1", range(200, 210), total_expected)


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
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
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
                     nats_stream = 'test_stream',
                     nats_consumer_name = 'test_consumer',
                     nats_subjects = 'test_subject',
                     nats_format = 'CustomSeparated';
        """
    )

    instance.query(
        "INSERT INTO test.nats select number*10 as key, number*100 as value from numbers(2) settings format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>\n'"
    )

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "test_subject"))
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

    insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "external_consumer", "test_subject"))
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

        insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "external_consumer", 'test_subject', decode_data=False))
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
    for message in asyncio.run(receive_messages(nats_cluster, "test_stream", "test_consumer", "test_subject")):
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

        insert_messages = asyncio.run(receive_messages(nats_cluster, "test_stream", "external_consumer", "test_subject", decode_data=False))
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
