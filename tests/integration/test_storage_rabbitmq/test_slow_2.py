"""RabbitMQ engine tests: exchanges, producers and formats."""

import json
import logging
import threading
import time

import pika
import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from . import poll_direct_select_result
from . import DEFAULT_TIMEOUT_SEC, _test_db_name, _test_unique, poll_expected_result, rabbitmq_check_result

pytestmark = pytest.mark.timeout(1200)

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=[
        "configs/rabbitmq.xml",
        "configs/macros.xml",
        "configs/named_collection.xml",
        "configs/dead_letter_queue.xml",
        "configs/disable_insertion.xml",
    ],
    user_configs=["configs/users.xml"],
    with_rabbitmq=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def rabbitmq_cluster():
    try:
        cluster.start()
        logging.debug("rabbitmq_id is {}".format(instance.cluster.rabbitmq_docker_id))
        yield cluster

    finally:
        cluster.shutdown()


@pytest.fixture()
def db(request):
    """Per-test unique database."""
    name = _test_db_name(request)
    instance.query(f"CREATE DATABASE {name}")
    yield name
    instance.query(f"DROP DATABASE {name} SYNC")


@pytest.fixture()
def unique(request):
    """Per-test unique prefix for exchange/queue names."""
    return _test_unique(request)


def check_expected_result_polling(expected, query, instance=instance, timeout=DEFAULT_TIMEOUT_SEC):
    return poll_expected_result(instance, expected, query, timeout)


def check_direct_select_result_polling(query, reference=None, timeout=DEFAULT_TIMEOUT_SEC):
    if reference is None:
        reference = "\n".join([f"{i}\t{i}" for i in range(50)])

    result = poll_direct_select_result(
        instance,
        query,
        lambda current_result: rabbitmq_check_result(current_result, reference=reference),
        timeout,
    )
    rabbitmq_check_result(result, True, reference=reference)


@pytest.mark.parametrize(
    "secure",
    [
        pytest.param(0),
        pytest.param(1),
    ],
)
def test_rabbitmq_select(rabbitmq_cluster, secure, db, unique):
    if secure and instance.is_built_with_thread_sanitizer():
        pytest.skip(
            "Data races: see https://github.com/ClickHouse/ClickHouse/issues/56866"
        )

    port = cluster.rabbitmq_port
    if secure:
        port = cluster.rabbitmq_secure_port

    # MATERIALIZED and ALIAS columns are not supported in RabbitMQ engine, but we can test that it does not fail
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64, value2 ALIAS value + 1, value3 MATERIALIZED value + 1)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{rabbitmq_cluster.rabbitmq_host}:{port}',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_select',
                     rabbitmq_commit_on_select = 1,
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_row_delimiter = '\\n',
                     rabbitmq_secure = {secure};
        """
    )

    assert (
        "RabbitMQ table engine doesn\\'t support ALIAS, DEFAULT or MATERIALIZED columns"
        in instance.query("SELECT * FROM system.warnings")
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))

    for message in messages:
        channel.basic_publish(exchange=f"{unique}_select", routing_key="", body=message)

    connection.close()
    # The order of messages in select * from {db}.rabbitmq is not guaranteed, so sleep to collect everything in one select
    time.sleep(1)

    check_direct_select_result_polling(f"SELECT * FROM {db}.rabbitmq ORDER BY key")


def test_rabbitmq_csv_with_delimiter(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_csv',
                     rabbitmq_commit_on_select = 1,
                     rabbitmq_format = 'CSV',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_row_delimiter = '\\n';
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    messages = []
    for i in range(50):
        messages.append(f"{i}, {i}")

    for message in messages:
        channel.basic_publish(exchange=f"{unique}_csv", routing_key="", body=message)

    connection.close()
    time.sleep(1)

    check_direct_select_result_polling(f"SELECT * FROM {db}.rabbitmq ORDER BY key")


def test_rabbitmq_big_message(rabbitmq_cluster, db, unique):
    # Create batchs of messages of size ~100Kb
    rabbitmq_messages = 1000
    batch_messages = 1000
    messages = [
        json.dumps({"key": i, "value": "x" * 100}) * batch_messages
        for i in range(rabbitmq_messages)
    ]

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value String)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_big',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_format = 'JSONEachRow';
        CREATE TABLE {db}.view (key UInt64, value String)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.rabbitmq;
    """
    )

    for message in messages:
        channel.basic_publish(exchange=f"{unique}_big", routing_key="", body=message)

    # 1M rows (5x any other polling test here) over many small parts: the default
    # 60s budget is too tight under sanitizer builds + contended CI runners.
    check_expected_result_polling(
        batch_messages * rabbitmq_messages, f"SELECT count() FROM {db}.view", timeout=180
    )
    connection.close()


def test_rabbitmq_sharding_between_queues_publish(rabbitmq_cluster, db, unique):
    logging.getLogger("pika").propagate = False

    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_test_sharding',
                     rabbitmq_num_queues = 5,
                     rabbitmq_num_consumers = 10,
                     rabbitmq_max_block_size = 100,
                     rabbitmq_flush_interval_ms=500,
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.view (key UInt64, value UInt64, channel_id String)
            ENGINE = MergeTree
            ORDER BY key
            SETTINGS old_parts_lifetime=5, cleanup_delay_period=2, cleanup_delay_period_random_add=3,
            cleanup_thread_preferred_points_per_iteration=0;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT *, _channel_id AS channel_id FROM {db}.rabbitmq;
    """
    )

    i = [0]
    messages_num = 10000

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )

    def produce():
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()

        messages = []
        for _ in range(messages_num):
            messages.append(json.dumps({"key": i[0], "value": i[0]}))
            i[0] += 1
        current = 0
        for message in messages:
            current += 1
            mes_id = str(current)
            channel.basic_publish(
                exchange=f"{unique}_test_sharding",
                routing_key="",
                properties=pika.BasicProperties(message_id=mes_id),
                body=message,
            )
        connection.close()

    threads = []
    threads_num = 10

    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        thread.start()

    expected = messages_num * threads_num
    check_expected_result_polling(expected, f"SELECT count() FROM {db}.view")
    result2 = instance.query(f"SELECT count(DISTINCT channel_id) FROM {db}.view")

    for thread in threads:
        thread.join()

    assert int(result2) == 10


def test_rabbitmq_mv_combo(rabbitmq_cluster, db, unique):
    NUM_MV = 5
    logging.getLogger("pika").propagate = False

    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_combo',
                     rabbitmq_queue_base = '{unique}_combo',
                     rabbitmq_max_block_size = 10000,
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_num_consumers = 2,
                     rabbitmq_num_queues = 5,
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_row_delimiter = '\\n';
    """
    )

    for mv_id in range(NUM_MV):
        instance.query(
            f"""
            DROP TABLE IF EXISTS {db}.combo_{mv_id};
            DROP TABLE IF EXISTS {db}.combo_{mv_id}_mv;
            CREATE TABLE {db}.combo_{mv_id} (key UInt64, value UInt64)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW {db}.combo_{mv_id}_mv TO {db}.combo_{mv_id} AS
                SELECT * FROM {db}.rabbitmq;
        """
        )

    time.sleep(2)

    i = [0]
    messages_num = 10000

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )

    def produce():
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()

        messages = []
        for _ in range(messages_num):
            messages.append(json.dumps({"key": i[0], "value": i[0]}))
            i[0] += 1
        for msg_id in range(messages_num):
            channel.basic_publish(
                exchange=f"{unique}_combo",
                routing_key="",
                properties=pika.BasicProperties(message_id=str(msg_id)),
                body=messages[msg_id],
            )
        connection.close()

    threads = []
    threads_num = 20

    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        thread.start()

    # with threadsanitizer the speed of execution is about 8-13k rows per second.
    # so consumption of 1 mln rows will require about 125 seconds
    deadline = time.monotonic() + 180
    expected = messages_num * threads_num * NUM_MV
    while time.monotonic() < deadline:
        # Every instance.query() spawns a clickhouse-client, so poll all NUM_MV targets at once.
        # The anchor keeps the combo_N_mv views out: reading a view counts its combo_N target again.
        result = int(instance.query(f"SELECT count() FROM merge({db!r}, '^combo_[0-9]+$')"))
        if int(result) == expected:
            break
        logging.debug(f"Result: {result} / {expected}")
        time.sleep(1)
    else:
        pytest.fail(
            "Time limit of 180 seconds reached. The result did not match the expected value."
        )

    for thread in threads:
        thread.join()

    for mv_id in range(NUM_MV):
        instance.query(
            f"""
            DROP TABLE {db}.combo_{mv_id}_mv;
            DROP TABLE {db}.combo_{mv_id};
        """
        )

    assert (
        int(result) == messages_num * threads_num * NUM_MV
    ), "ClickHouse lost some messages: {}".format(result)


def test_rabbitmq_many_inserts(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.rabbitmq_many;
        DROP TABLE IF EXISTS {db}.rabbitmq_consume;
        DROP TABLE IF EXISTS {db}.view_many;
        DROP TABLE IF EXISTS {db}.consumer_many;
        CREATE TABLE {db}.rabbitmq_many (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_many_inserts',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'insert2',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_max_idle_producer_connections = 4,
                     rabbitmq_format = 'TSV',
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.rabbitmq_consume (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_many_inserts',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'insert2',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_format = 'TSV',
                     rabbitmq_row_delimiter = '\\n';
    """
    )

    messages_num = 10000
    values = []
    for i in range(messages_num):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    def insert():
        deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
        while time.monotonic() < deadline:
            try:
                instance.query(
                    f"INSERT INTO {db}.rabbitmq_many VALUES {values}"
                )
                break
            except QueryRuntimeException as e:
                if "Local: Timed out." in str(e):
                    continue
                else:
                    raise
        else:
            pytest.fail(
                f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The query could not be executed successfully."
            )

    threads = []
    threads_num = 10
    for _ in range(threads_num):
        threads.append(threading.Thread(target=insert))
    for thread in threads:
        thread.start()

    instance.query(
        f"""
        CREATE TABLE {db}.view_many (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer_many TO {db}.view_many AS
            SELECT * FROM {db}.rabbitmq_consume;
    """
    )

    # db is per-test unique, so scoping to it avoids matching a stale
    # "Started streaming" line from an earlier RabbitMQ test in the tail buffer.
    instance.wait_for_log_line(
        rf"StorageRabbitMQ \({db}\.rabbitmq_consume\).*Started streaming to 1 attached views"
    )

    for thread in threads:
        thread.join()

    check_expected_result_polling(messages_num * threads_num, f"SELECT count() FROM {db}.view_many")

    instance.query(
        f"""
        DROP TABLE {db}.rabbitmq_consume;
        DROP TABLE {db}.rabbitmq_many;
        DROP TABLE {db}.consumer_many;
        DROP TABLE {db}.view_many;
    """
    )


def test_rabbitmq_overloaded_insert(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.view_overload;
        DROP TABLE IF EXISTS {db}.consumer_overload;
        DROP TABLE IF EXISTS {db}.rabbitmq_consume;
        CREATE TABLE {db}.rabbitmq_consume (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_over',
                     rabbitmq_queue_base = '{unique}_over',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_num_consumers = 2,
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size = 100,
                     rabbitmq_routing_key_list = 'over',
                     rabbitmq_format = 'TSV',
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.rabbitmq_overload (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_over',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'over',
                     rabbitmq_format = 'TSV',
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.view_overload (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer_overload TO {db}.view_overload AS
            SELECT * FROM {db}.rabbitmq_consume;
    """
    )

    instance.wait_for_log_line("Started streaming to 1 attached views")

    messages_num = 100000

    def insert():
        values = []
        for i in range(messages_num):
            values.append("({i}, {i})".format(i=i))
        values = ",".join(values)

        deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
        while time.monotonic() < deadline:
            try:
                instance.query(
                    f"INSERT INTO {db}.rabbitmq_overload VALUES {values}"
                )
                break
            except QueryRuntimeException as e:
                if "Local: Timed out." in str(e):
                    continue
                else:
                    raise
        else:
            pytest.fail(
                f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The query could not be executed successfully."
            )

    threads = []
    threads_num = 2
    for _ in range(threads_num):
        threads.append(threading.Thread(target=insert))
    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    check_expected_result_polling(messages_num * threads_num, f"SELECT count() FROM {db}.view_overload")

    instance.query(
        f"""
        DROP TABLE {db}.consumer_overload SYNC;
        DROP TABLE {db}.view_overload SYNC;
        DROP TABLE {db}.rabbitmq_consume SYNC;
        DROP TABLE {db}.rabbitmq_overload SYNC;
    """
    )


def test_rabbitmq_fanout_exchange(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.destination;
        CREATE TABLE {db}.destination(key UInt64, value UInt64)
        ENGINE = MergeTree()
        ORDER BY key;
    """
    )

    num_tables = 5
    for consumer_id in range(num_tables):
        logging.debug(("Setting up table {}".format(consumer_id)))
        instance.query(
            f"""
            DROP TABLE IF EXISTS {db}.fanout_exchange_{consumer_id};
            DROP TABLE IF EXISTS {db}.fanout_exchange_{consumer_id}_mv;
            CREATE TABLE {db}.fanout_exchange_{consumer_id} (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_num_consumers = 2,
                         rabbitmq_num_queues = 2,
                         rabbitmq_flush_interval_ms=1000,
                         rabbitmq_max_block_size=100,
                         rabbitmq_routing_key_list = 'key_{consumer_id}',
                         rabbitmq_exchange_name = '{unique}_fanout_exchange_testing',
                         rabbitmq_exchange_type = 'fanout',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_row_delimiter = '\\n';
            CREATE MATERIALIZED VIEW {db}.fanout_exchange_{consumer_id}_mv TO {db}.destination AS
            SELECT key, value FROM {db}.fanout_exchange_{consumer_id};
        """
        )

    i = [0]
    messages_num = 1000

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    messages = []
    for _ in range(messages_num):
        messages.append(json.dumps({"key": i[0], "value": i[0]}))
        i[0] += 1

    for msg_id in range(messages_num):
        channel.basic_publish(
            exchange=f"{unique}_fanout_exchange_testing",
            routing_key="",
            properties=pika.BasicProperties(message_id=str(msg_id)),
            body=messages[msg_id],
        )

    connection.close()

    check_expected_result_polling(messages_num * num_tables, f"SELECT count() FROM {db}.destination")

    for consumer_id in range(num_tables):
        instance.query(
            f"""
            DROP TABLE {db}.fanout_exchange_{consumer_id}_mv;
            DROP TABLE {db}.fanout_exchange_{consumer_id};
        """
        )

    instance.query(
        f"""
        DROP TABLE {db}.destination;
    """
    )


def test_rabbitmq_topic_exchange(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.destination;
        CREATE TABLE {db}.destination(key UInt64, value UInt64)
        ENGINE = MergeTree()
        ORDER BY key;
    """
    )

    num_tables = 5
    for consumer_id in range(num_tables):
        logging.debug(("Setting up table {}".format(consumer_id)))
        instance.query(
            f"""
            DROP TABLE IF EXISTS {db}.topic_exchange_{consumer_id};
            DROP TABLE IF EXISTS {db}.topic_exchange_{consumer_id}_mv;
            CREATE TABLE {db}.topic_exchange_{consumer_id} (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_num_consumers = 2,
                         rabbitmq_num_queues = 2,
                         rabbitmq_flush_interval_ms=1000,
                         rabbitmq_max_block_size=100,
                         rabbitmq_exchange_name = '{unique}_topic_exchange_testing',
                         rabbitmq_exchange_type = 'topic',
                         rabbitmq_routing_key_list = '*.{consumer_id}',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_row_delimiter = '\\n';
            CREATE MATERIALIZED VIEW {db}.topic_exchange_{consumer_id}_mv TO {db}.destination AS
            SELECT key, value FROM {db}.topic_exchange_{consumer_id};
        """
        )

    for consumer_id in range(num_tables):
        logging.debug(("Setting up table {}".format(num_tables + consumer_id)))
        instance.query(
            f"""
            DROP TABLE IF EXISTS {db}.topic_exchange_{num_tables + consumer_id};
            DROP TABLE IF EXISTS {db}.topic_exchange_{num_tables + consumer_id}_mv;
            CREATE TABLE {db}.topic_exchange_{num_tables + consumer_id} (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_num_consumers = 2,
                         rabbitmq_num_queues = 2,
                         rabbitmq_flush_interval_ms=1000,
                         rabbitmq_max_block_size=100,
                         rabbitmq_exchange_name = '{unique}_topic_exchange_testing',
                         rabbitmq_exchange_type = 'topic',
                         rabbitmq_routing_key_list = '*.logs',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_row_delimiter = '\\n';
            CREATE MATERIALIZED VIEW {db}.topic_exchange_{num_tables + consumer_id}_mv TO {db}.destination AS
            SELECT key, value FROM {db}.topic_exchange_{num_tables + consumer_id};
        """
        )

    i = [0]
    messages_num = 1000

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    messages = []
    for _ in range(messages_num):
        messages.append(json.dumps({"key": i[0], "value": i[0]}))
        i[0] += 1

    key_num = 0
    for num in range(num_tables):
        key = "topic." + str(key_num)
        key_num += 1
        for message in messages:
            channel.basic_publish(
                exchange=f"{unique}_topic_exchange_testing", routing_key=key, body=message
            )

    key = "random.logs"
    for msg_id in range(messages_num):
        channel.basic_publish(
            exchange=f"{unique}_topic_exchange_testing",
            routing_key=key,
            properties=pika.BasicProperties(message_id=str(msg_id)),
            body=messages[msg_id],
        )

    connection.close()

    check_expected_result_polling(messages_num * num_tables + messages_num * num_tables, f"SELECT count() FROM {db}.destination")

    for consumer_id in range(num_tables * 2):
        instance.query(
            f"""
            DROP TABLE {db}.topic_exchange_{consumer_id}_mv;
            DROP TABLE {db}.topic_exchange_{consumer_id};
        """
        )

    instance.query(
        f"""
        DROP TABLE {db}.destination;
    """
    )


def test_rabbitmq_hash_exchange(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.destination;
        CREATE TABLE {db}.destination(key UInt64, value UInt64, channel_id String)
        ENGINE = MergeTree()
        ORDER BY key;
    """
    )

    num_tables = 4
    for consumer_id in range(num_tables):
        table_name = "rabbitmq_consumer{}".format(consumer_id)
        logging.debug(("Setting up {}".format(table_name)))
        instance.query(
            f"""
            DROP TABLE IF EXISTS {db}.{table_name};
            DROP TABLE IF EXISTS {db}.{table_name}_mv;
            CREATE TABLE {db}.{table_name} (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_num_consumers = 4,
                         rabbitmq_num_queues = 2,
                         rabbitmq_exchange_type = 'consistent_hash',
                         rabbitmq_exchange_name = '{unique}_hash_exchange_testing',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_flush_interval_ms=1000,
                         rabbitmq_row_delimiter = '\\n';
            CREATE MATERIALIZED VIEW {db}.{table_name}_mv TO {db}.destination AS
                SELECT key, value, _channel_id AS channel_id FROM {db}.{table_name};
        """
        )

    i = [0]
    messages_num = 500

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )

    def produce():
        # init connection here because otherwise python rabbitmq client might fail
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        messages = []
        for _ in range(messages_num):
            messages.append(json.dumps({"key": i[0], "value": i[0]}))
            i[0] += 1
        for msg_id in range(messages_num):
            channel.basic_publish(
                exchange=f"{unique}_hash_exchange_testing",
                routing_key=str(msg_id),
                properties=pika.BasicProperties(message_id=str(msg_id)),
                body=messages[msg_id],
            )
        connection.close()

    threads = []
    threads_num = 10

    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        thread.start()

    check_expected_result_polling(messages_num * threads_num, f"SELECT count() FROM {db}.destination")
    result2 = instance.query(f"SELECT count(DISTINCT channel_id) FROM {db}.destination")

    for consumer_id in range(num_tables):
        table_name = "rabbitmq_consumer{}".format(consumer_id)
        instance.query(
            f"""
            DROP TABLE {db}.{table_name}_mv;
            DROP TABLE {db}.{table_name};
        """
        )

    instance.query(
        f"""
        DROP TABLE {db}.destination;
    """
    )

    for thread in threads:
        thread.join()

    assert int(result2) == 4 * num_tables


def test_rabbitmq_multiple_bindings(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.destination;
        CREATE TABLE {db}.destination(key UInt64, value UInt64)
        ENGINE = MergeTree()
        ORDER BY key;
    """
    )

    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.bindings;
        DROP TABLE IF EXISTS {db}.bindings_mv;
        CREATE TABLE {db}.bindings (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_multiple_bindings_testing',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'key1,key2,key3,key4,key5',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_row_delimiter = '\\n';
        CREATE MATERIALIZED VIEW {db}.bindings_mv TO {db}.destination AS
            SELECT * FROM {db}.bindings;
    """
    )

    i = [0]
    messages_num = 500

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )

    def produce():
        # init connection here because otherwise python rabbitmq client might fail
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()

        messages = []
        for _ in range(messages_num):
            messages.append(json.dumps({"key": i[0], "value": i[0]}))
            i[0] += 1

        keys = ["key1", "key2", "key3", "key4", "key5"]

        for key in keys:
            for message in messages:
                channel.basic_publish(
                    exchange=f"{unique}_multiple_bindings_testing", routing_key=key, body=message
                )

        connection.close()

    threads = []
    threads_num = 10

    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        thread.start()

    check_expected_result_polling(messages_num * threads_num * 5, f"SELECT count() FROM {db}.destination")

    for thread in threads:
        thread.join()

    instance.query(
        f"""
        DROP TABLE {db}.bindings;
        DROP TABLE {db}.bindings_mv;
        DROP TABLE {db}.destination;
    """
    )


def test_rabbitmq_queue_consume(rabbitmq_cluster, db, unique):
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    queue_name = f"{unique}_rabbit_queue"
    channel.queue_declare(queue=queue_name, durable=True)

    i = [0]
    messages_num = 1000

    def produce():
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        for _ in range(messages_num):
            message = json.dumps({"key": i[0], "value": i[0]})
            channel.basic_publish(exchange="", routing_key=queue_name, body=message)
            i[0] += 1

    threads = []
    threads_num = 10
    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        thread.start()

    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq_queue (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_base = '{unique}_rabbit_queue',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_queue_consume = 1;
        CREATE TABLE {db}.view (key UInt64, value UInt64)
        ENGINE = MergeTree ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.rabbitmq_queue;
        """
    )

    check_expected_result_polling(messages_num * threads_num, f"SELECT count() FROM {db}.view")

    for thread in threads:
        thread.join()

    instance.query(f"DROP TABLE {db}.rabbitmq_queue")


def test_row_based_formats(rabbitmq_cluster, db, unique):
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
            DROP TABLE IF EXISTS {db}.view;
            DROP TABLE IF EXISTS {db}.rabbit;

            CREATE TABLE {db}.rabbit (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_format = '{format_name}',
                         rabbitmq_exchange_name = '{format_name}',
                         rabbitmq_exchange_type = 'direct',
                         rabbitmq_max_block_size = 100,
                         rabbitmq_flush_interval_ms = 1000,
                         rabbitmq_routing_key_list = '{format_name}',
                         rabbitmq_max_rows_per_message = 5;

            CREATE MATERIALIZED VIEW {db}.view Engine=Log AS
                SELECT key, value FROM {db}.rabbit;
        """
        )

        credentials = pika.PlainCredentials("root", "clickhouse")
        parameters = pika.ConnectionParameters(
            rabbitmq_cluster.rabbitmq_ip,
            rabbitmq_cluster.rabbitmq_port,
            "/",
            credentials,
        )
        consumer_connection = pika.BlockingConnection(parameters)

        consumer = consumer_connection.channel()
        result = consumer.queue_declare(queue="")
        queue_name = result.method.queue
        consumer.queue_bind(
            exchange=format_name, queue=queue_name, routing_key=format_name
        )

        instance.query(
            f"INSERT INTO {db}.rabbit SELECT number * 10 as key, number * 100 as value FROM numbers({num_rows});"
        )

        insert_messages = 0

        def onReceived(channel, method, properties, body):
            nonlocal insert_messages
            insert_messages += 1
            if insert_messages == 2:
                channel.stop_consuming()

        consumer.basic_consume(queue_name, onReceived)
        consumer.start_consuming()
        consumer_connection.close()

        assert insert_messages == 2

        check_expected_result_polling(num_rows, f"SELECT count() FROM {db}.view")

        expected = ""
        for i in range(num_rows):
            expected += str(i * 10) + "\t" + str(i * 100) + "\n"

        result = instance.query(f"SELECT * FROM {db}.view ORDER BY key")
        assert result == expected


def test_block_based_formats_2(rabbitmq_cluster, db, unique):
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
            DROP TABLE IF EXISTS {db}.view;
            DROP TABLE IF EXISTS {db}.rabbit;

            CREATE TABLE {db}.rabbit (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_format = '{format_name}',
                         rabbitmq_exchange_name = '{format_name}',
                         rabbitmq_exchange_type = 'direct',
                         rabbitmq_max_block_size = 100,
                         rabbitmq_flush_interval_ms = 1000,
                         rabbitmq_routing_key_list = '{format_name}';

            CREATE MATERIALIZED VIEW {db}.view Engine=Log AS
                SELECT key, value FROM {db}.rabbit;
        """
        )

        credentials = pika.PlainCredentials("root", "clickhouse")
        parameters = pika.ConnectionParameters(
            rabbitmq_cluster.rabbitmq_ip,
            rabbitmq_cluster.rabbitmq_port,
            "/",
            credentials,
        )
        consumer_connection = pika.BlockingConnection(parameters)

        consumer = consumer_connection.channel()
        result = consumer.queue_declare(queue="")
        queue_name = result.method.queue
        consumer.queue_bind(
            exchange=format_name, queue=queue_name, routing_key=format_name
        )

        instance.query(
            f"INSERT INTO {db}.rabbit SELECT number * 10 as key, number * 100 as value FROM numbers({num_rows}) settings max_block_size=12, optimize_trivial_insert_select=0;"
        )

        insert_messages = 0

        def onReceived(channel, method, properties, body):
            nonlocal insert_messages
            insert_messages += 1
            if insert_messages == 9:
                channel.stop_consuming()

        consumer.basic_consume(queue_name, onReceived)
        consumer.start_consuming()
        consumer_connection.close()

        assert insert_messages == 9

        check_expected_result_polling(num_rows, f"SELECT count() FROM {db}.view")

        result = instance.query(f"SELECT * FROM {db}.view ORDER by key")
        expected = ""
        for i in range(num_rows):
            expected += str(i * 10) + "\t" + str(i * 100) + "\n"
        assert result == expected
