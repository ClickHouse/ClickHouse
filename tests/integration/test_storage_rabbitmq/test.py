import json
import logging
import os
import re
import random
import subprocess
import threading
import time
import urllib.parse
import uuid
from random import randrange

import pika
import pytest
import requests

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV
from . import poll_direct_select_result
from . import rabbitmq_pb2

pytestmark = pytest.mark.timeout(1200)

DEFAULT_TIMEOUT_SEC = 60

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

instance2 = cluster.add_instance(
    "instance2",
    user_configs=["configs/users.xml"],
    with_rabbitmq=True,
)

# parallel_view_processing=0: the insert into views gets a single pipeline thread.
serial_views_instance = cluster.add_instance(
    "serial_views_instance",
    main_configs=["configs/rabbitmq.xml"],
    user_configs=["configs/users_serial_views.xml"],
    with_rabbitmq=True,
)

# Helpers


def _test_db_name(request):
    """Generate a unique database name from the test function name."""
    name = request.node.name
    return "db_" + re.sub(r'[\[\]\-]', '_', name)


def _test_unique(request):
    """Generate a unique prefix for exchange/queue names."""
    name = request.node.originalname or request.node.name
    return re.sub(r'[\[\]\-]', '_', name)


def rabbitmq_check_result(result, check=False, reference=None):
    if reference is None:
        reference = "\n".join([f"{i}\t{i}" for i in range(50)])
    if check:
        assert TSV(result) == TSV(reference)
    else:
        return TSV(result) == TSV(reference)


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


# Fixtures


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
    # Fail only if consumption from RabbitMQ stalls, i.e. there is no progress for `timeout`
    # seconds. As long as the result keeps increasing, consumption is still in progress, so we
    # keep waiting regardless of how long the whole consumption takes. This matters for heavy
    # tests (e.g. consuming many large messages on a slow remote-disk configuration): a fixed
    # deadline would abandon a test that is still steadily consuming.
    deadline = time.monotonic() + timeout
    prev_result = 0
    result = None
    while time.monotonic() < deadline:
        result = int(instance.query(query))
        if result == expected:
            break
        # Progress was made since the previous iteration: reset the no-progress deadline.
        if result > prev_result:
            deadline = time.monotonic() + timeout
        prev_result = result
        logging.debug(f"Result: {result} / {expected}. Now {time.monotonic()}, deadline {deadline}")
        time.sleep(1)
    else:
        pytest.fail(
            f"Time limit of {timeout} seconds reached without any RabbitMQ consumption. The result did not match the expected value."
        )
    return result


# Tests


def test_rabbitmq_broker_log_is_collected(rabbitmq_cluster):
    logs_dir = rabbitmq_cluster.rabbitmq_logs_dir
    path = os.path.join(logs_dir, "rabbit.log")

    deadline = time.monotonic() + 30
    size = 0
    while time.monotonic() < deadline:
        if os.path.exists(path):
            size = os.path.getsize(path)
            if size > 0:
                break
        time.sleep(1)

    listing = sorted(os.listdir(logs_dir)) if os.path.isdir(logs_dir) else "<no such directory>"
    assert os.path.exists(path), f"{path} is absent, {logs_dir} contains {listing}"
    assert size > 0, f"{path} is empty, {logs_dir} contains {listing}"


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


def test_rabbitmq_select_empty(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{rabbitmq_cluster.rabbitmq_host}:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_empty',
                     rabbitmq_commit_on_select = 1,
                     rabbitmq_format = 'TSV',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_row_delimiter = '\\n';
        """
    )

    assert int(instance.query(f"SELECT count() FROM {db}.rabbitmq")) == 0


def test_rabbitmq_json_without_delimiter(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{rabbitmq_cluster.rabbitmq_host}:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_commit_on_select = 1,
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_exchange_name = '{unique}_json',
                     rabbitmq_format = 'JSONEachRow'
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    messages = ""
    for i in range(25):
        messages += json.dumps({"key": i, "value": i}) + "\n"

    all_messages = [messages]
    for message in all_messages:
        channel.basic_publish(exchange=f"{unique}_json", routing_key="", body=message)

    messages = ""
    for i in range(25, 50):
        messages += json.dumps({"key": i, "value": i}) + "\n"
    all_messages = [messages]
    for message in all_messages:
        channel.basic_publish(exchange=f"{unique}_json", routing_key="", body=message)

    connection.close()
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


def test_rabbitmq_tsv_with_delimiter(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_tsv',
                     rabbitmq_format = 'TSV',
                     rabbitmq_commit_on_select = 1,
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_queue_base = '{unique}_tsv',
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.rabbitmq;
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
        messages.append(f"{i}\t{i}")

    for message in messages:
        channel.basic_publish(exchange=f"{unique}_tsv", routing_key="", body=message)
    connection.close()

    result = ""
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance.query(f"SELECT * FROM {db}.view ORDER BY key")
        if rabbitmq_check_result(result):
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match the expected value."
        )

    rabbitmq_check_result(result, True)


def test_rabbitmq_macros(rabbitmq_cluster, db, unique):
    # Uses ClickHouse macros for host/port/format (defined in macros.xml).
    # Exchange name uses unique prefix directly since macros can't be dynamic per-test.
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{{rabbitmq_host}}:{{rabbitmq_port}}',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_commit_on_select = 1,
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_exchange_name = '{unique}_macro',
                     rabbitmq_format = '{{rabbitmq_format}}'
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    message = ""
    for i in range(50):
        message += json.dumps({"key": i, "value": i}) + "\n"
    channel.basic_publish(exchange=f"{unique}_macro", routing_key="", body=message)

    connection.close()
    time.sleep(1)

    check_direct_select_result_polling(f"SELECT * FROM {db}.rabbitmq ORDER BY key")


def test_rabbitmq_materialized_view(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64, dt1 DateTime MATERIALIZED now(), value2 ALIAS value + 1)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_mv',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.rabbitmq;

        CREATE TABLE {db}.view2 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer2 TO {db}.view2 AS
            SELECT * FROM {db}.rabbitmq group by (key, value);
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    instance.wait_for_log_line("Started streaming to 2 attached views")

    for i in range(50):
        message = json.dumps({"key": i, "value": i})
        channel.basic_publish(exchange=f"{unique}_mv", routing_key="", body=message)

    time_limit_sec = 60
    deadline = time.monotonic() + time_limit_sec

    while time.monotonic() < deadline:
        result = instance.query(f"SELECT * FROM {db}.view ORDER BY key")
        if rabbitmq_check_result(result):
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {time_limit_sec} seconds reached. The result did not match the expected value."
        )

    rabbitmq_check_result(result, True)

    deadline = time.monotonic() + time_limit_sec

    while time.monotonic() < deadline:
        result = instance.query(f"SELECT * FROM {db}.view2 ORDER BY key")
        logging.debug(f"Result: {result}")
        if rabbitmq_check_result(result):
            break
        time.sleep(1)
    else:
        pytest.fail(
            f"Time limit of {time_limit_sec} seconds reached. The result did not match the expected value."
        )

    rabbitmq_check_result(result, True)
    connection.close()


def test_rabbitmq_materialized_view_with_subquery(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_mvsq',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM (SELECT * FROM {db}.rabbitmq);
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
        messages.append(json.dumps({"key": i, "value": i}))
    for message in messages:
        channel.basic_publish(exchange=f"{unique}_mvsq", routing_key="", body=message)

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC

    while time.monotonic() < deadline:
        result = instance.query(f"SELECT * FROM {db}.view ORDER BY key")
        if rabbitmq_check_result(result):
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match the expected value."
        )

    connection.close()
    rabbitmq_check_result(result, True)


def test_rabbitmq_many_materialized_views(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        SET allow_materialized_view_with_bad_select = true;
        DROP TABLE IF EXISTS {db}.view1;
        DROP TABLE IF EXISTS {db}.view2;
        DROP TABLE IF EXISTS {db}.view3;
        DROP TABLE IF EXISTS {db}.consumer1;
        DROP TABLE IF EXISTS {db}.consumer2;
        DROP TABLE IF EXISTS {db}.consumer3;
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64, value2 ALIAS value + 1, value3 MATERIALIZED value + 1, value4 DEFAULT 1)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_mmv',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.view1 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE TABLE {db}.view2 (key UInt64, value UInt64, value2 UInt64, value3 UInt64, value4 UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE TABLE {db}.view3 (key UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer1 TO {db}.view1 AS
            SELECT * FROM {db}.rabbitmq;
        CREATE MATERIALIZED VIEW {db}.consumer2 TO {db}.view2 AS
            SELECT * FROM {db}.rabbitmq;
        CREATE MATERIALIZED VIEW {db}.consumer3 TO {db}.view3 AS
            SELECT * FROM {db}.rabbitmq;
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    instance.wait_for_log_line("Started streaming to 3 attached views")

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    for message in messages:
        channel.basic_publish(exchange=f"{unique}_mmv", routing_key="", body=message)

    is_check_passed = False
    result1 = ""
    result2 = ""
    result3 = ""
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result1 = instance.query(f"SELECT * FROM {db}.view1 ORDER BY key")
        result2 = instance.query(f"SELECT * FROM {db}.view2 ORDER BY key")
        result3 = instance.query(f"SELECT * FROM {db}.view3 ORDER BY key")
        # Note that for view2 result is `i i 0 0 0`, but not `i i i+1 i+1 1` as expected, ALIAS/MATERIALIZED/DEFAULT columns are not supported in RabbitMQ engine
        # We onlt check that at least it do not fail
        if (
            rabbitmq_check_result(result1)
            and rabbitmq_check_result(
                result2, reference="\n".join([f"{i}\t{i}\t0\t0\t0" for i in range(50)])
            )
            and rabbitmq_check_result(
                result3, reference="\n".join([str(i) for i in range(50)])
            )
        ):
            is_check_passed = True
            break
        time.sleep(0.1)

    assert (
        is_check_passed
    ), f"References are not equal to results, result1: {result1}, result2: {result2}, result3: {result3}"

    instance.query(
        f"""
        DROP TABLE {db}.consumer1;
        DROP TABLE {db}.consumer2;
        DROP TABLE {db}.consumer3;
        DROP TABLE {db}.view1;
        DROP TABLE {db}.view2;
        DROP TABLE {db}.view3;
    """
    )

    connection.close()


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
        time.sleep(random.uniform(0, 1))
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
        time.sleep(random.uniform(0, 1))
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


def test_rabbitmq_insert(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_insert',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'insert1',
                     rabbitmq_format = 'TSV',
                     rabbitmq_row_delimiter = '\\n';
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    consumer_connection = pika.BlockingConnection(parameters)

    consumer = consumer_connection.channel()
    result = consumer.queue_declare(queue="")
    queue_name = result.method.queue
    consumer.queue_bind(exchange=f"{unique}_insert", queue=queue_name, routing_key="insert1")

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        try:
            instance.query(f"INSERT INTO {db}.rabbitmq VALUES {values}")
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

    insert_messages = []

    def onReceived(channel, method, properties, body):
        insert_messages.append(body.decode())
        if len(insert_messages) == 50:
            channel.stop_consuming()

    consumer.basic_consume(queue_name, onReceived)
    consumer.start_consuming()
    consumer_connection.close()

    result = "\n".join(insert_messages)
    rabbitmq_check_result(result, True)


def test_rabbitmq_insert_large_message(rabbitmq_cluster, db, unique):
    # The message does not fit into the socket buffers, so publishing it waits for the plain-TCP socket to be writable.
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (s String)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'large',
                     rabbitmq_format = 'RawBLOB';
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    queue_name = channel.queue_declare(queue="", exclusive=True).method.queue
    channel.queue_bind(exchange=unique, queue=queue_name, routing_key="large")

    # Shorter than the 30 s request timeout that a wait for the wrong readiness runs into.
    instance.query(
        f"INSERT INTO {db}.rabbitmq SELECT repeat('xxxxxxxx', 1000000)",
        settings={"max_execution_time": 20},
    )

    body = None
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while body is None and time.monotonic() < deadline:
        _, _, body = channel.basic_get(queue_name, auto_ack=True)
        if body is None:
            time.sleep(0.1)
    remaining = channel.queue_declare(queue=queue_name, passive=True).method.message_count
    connection.close()

    assert body == b"x" * 8000000
    assert remaining == 0


def test_rabbitmq_insert_reuses_producer_connection(rabbitmq_cluster, db, unique):
    # With rabbitmq_max_idle_producer_connections an insert publishes over the connection and channel of a previous
    # insert instead of connecting to RabbitMQ again. A dedicated vhost isolates the connections of this table.
    def rabbitmqctl(*args, already_done=None):
        # Docker occasionally starts a rabbitmqctl call tens of seconds late, and a started call occasionally never
        # returns, so give up on it after a minute and run it again. A call given up on can still complete, so a
        # repeated call that fails with the error `already_done` found its work done.
        for attempt in range(3):
            try:
                return rabbitmq_cluster.exec_in_container(
                    rabbitmq_cluster.rabbitmq_docker_id,
                    ["env", f"RABBITMQ_ERLANG_COOKIE={rabbitmq_cluster.rabbitmq_cookie}", "rabbitmqctl", *args],
                    timeout=DEFAULT_TIMEOUT_SEC,
                )
            except Exception as e:
                if attempt > 0 and already_done is not None and already_done in str(e):
                    return ""
                if attempt == 2 or not isinstance(e.__cause__, subprocess.TimeoutExpired):
                    raise
                logging.warning(f"rabbitmqctl {' '.join(args)} did not return within {DEFAULT_TIMEOUT_SEC} s, running it again")

    def list_in_vhost(command, *columns):
        # The vhost is the first column and the name, which contains spaces, the last one.
        rows = [line.split(None, len(columns)) for line in rabbitmqctl("-q", command, "vhost", *columns).splitlines()]
        return [tuple(row[1:]) for row in rows if row and row[0] == unique]

    def connections():
        return {name for (name,) in list_in_vhost("list_connections", "name")}

    def confirm_channels():
        # A channel name consists of the connection name and the channel number.
        return {name for confirm, name in list_in_vhost("list_channels", "confirm", "name") if confirm == "true"}

    def queued_messages():
        out = rabbitmqctl("-q", "list_queues", "-p", unique, "name", "messages")
        rows = [line.split() for line in out.splitlines() if line.strip()]
        return sum(int(messages) for name, messages in rows if name == queue_name)

    def wait_for(condition, description):
        deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
        while not condition():
            assert time.monotonic() < deadline, description
            time.sleep(0.1)

    def insert(key):
        instance.query(f"INSERT INTO {db}.rabbitmq VALUES ({key})")

    queue_name = f"{unique}_out"
    rabbitmqctl("add_vhost", unique)
    try:
        rabbitmqctl("set_permissions", "-p", unique, "root", ".*", ".*", ".*")
        instance.query(
            f"""
            CREATE TABLE {db}.rabbitmq (key UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_vhost = '{unique}',
                         rabbitmq_exchange_name = '{unique}',
                         rabbitmq_exchange_type = 'direct',
                         rabbitmq_routing_key_list = 'insert',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_max_idle_producer_connections = 2
            """
        )

        credentials = pika.PlainCredentials("root", "clickhouse")
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, unique, credentials)
        )
        channel = connection.channel()
        channel.queue_declare(queue=queue_name)
        channel.queue_bind(exchange=unique, queue=queue_name, routing_key="insert")
        connection.close()

        # The table keeps its own connection for consumers.
        connections_before = connections()

        insert(0)
        producer_connections = connections() - connections_before
        assert len(producer_connections) == 1, f"expected one idle producer connection, got {producer_connections}"
        producer_channels = confirm_channels()
        assert len(producer_channels) == 1, f"expected one idle producer channel, got {producer_channels}"

        for key in range(1, 6):
            insert(key)
        assert connections() - connections_before == producer_connections
        assert confirm_channels() == producer_channels

        # The broker closes the idle connection, the next insert must not fail on it.
        rabbitmqctl("close_all_connections", "-p", unique, "test")
        insert(6)
        wait_for(lambda: queued_messages() == 7, "not all messages are in the queue")

        instance.query(f"DROP TABLE {db}.rabbitmq SYNC")
        wait_for(lambda: not connections(), "connections are left after the table is dropped")
    finally:
        rabbitmqctl("delete_vhost", unique, already_done=f"Virtual host '{unique}' does not exist")


def test_rabbitmq_insert_headers_exchange(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_insert_headers',
                     rabbitmq_exchange_type = 'headers',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_routing_key_list = 'test=insert,topic=headers',
                     rabbitmq_format = 'TSV',
                     rabbitmq_row_delimiter = '\\n';
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    consumer_connection = pika.BlockingConnection(parameters)

    consumer = consumer_connection.channel()
    result = consumer.queue_declare(queue="")
    queue_name = result.method.queue
    consumer.queue_bind(
        exchange=f"{unique}_insert_headers",
        queue=queue_name,
        routing_key="",
        arguments={"x-match": "all", "test": "insert", "topic": "headers"},
    )

    values = []
    for i in range(50):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        try:
            instance.query(f"INSERT INTO {db}.rabbitmq VALUES {values}")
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

    insert_messages = []

    def onReceived(channel, method, properties, body):
        insert_messages.append(body.decode())
        if len(insert_messages) == 50:
            channel.stop_consuming()

    consumer.basic_consume(queue_name, onReceived)
    consumer.start_consuming()
    consumer_connection.close()

    result = "\n".join(insert_messages)
    rabbitmq_check_result(result, True)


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
        time.sleep(random.uniform(0, 1))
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
        time.sleep(random.uniform(0, 1))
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


def test_rabbitmq_direct_exchange(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.destination;
        CREATE TABLE {db}.destination(key UInt64, value UInt64)
        ENGINE = MergeTree()
        ORDER BY key
        SETTINGS old_parts_lifetime=5, cleanup_delay_period=2, cleanup_delay_period_random_add=3,
        cleanup_thread_preferred_points_per_iteration=0;
    """
    )

    num_tables = 5
    for consumer_id in range(num_tables):
        logging.debug(("Setting up table {}".format(consumer_id)))
        instance.query(
            f"""
            DROP TABLE IF EXISTS {db}.direct_exchange_{consumer_id};
            DROP TABLE IF EXISTS {db}.direct_exchange_{consumer_id}_mv;
            CREATE TABLE {db}.direct_exchange_{consumer_id} (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_num_consumers = 2,
                         rabbitmq_num_queues = 2,
                         rabbitmq_flush_interval_ms=1000,
                        rabbitmq_max_block_size=100,
                         rabbitmq_exchange_name = '{unique}_direct_exchange_testing',
                         rabbitmq_exchange_type = 'direct',
                         rabbitmq_routing_key_list = 'direct_{consumer_id}',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_row_delimiter = '\\n';
            CREATE MATERIALIZED VIEW {db}.direct_exchange_{consumer_id}_mv TO {db}.destination AS
            SELECT key, value FROM {db}.direct_exchange_{consumer_id};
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
        key = "direct_" + str(key_num)
        key_num += 1
        for message in messages:
            mes_id = str(randrange(10))
            channel.basic_publish(
                exchange=f"{unique}_direct_exchange_testing",
                routing_key=key,
                properties=pika.BasicProperties(message_id=mes_id),
                body=message,
            )

    connection.close()

    check_expected_result_polling(messages_num * num_tables, f"SELECT count() FROM {db}.destination")

    for consumer_id in range(num_tables):
        instance.query(
            f"""
            DROP TABLE {db}.direct_exchange_{consumer_id}_mv;
            DROP TABLE {db}.direct_exchange_{consumer_id};
        """
        )

    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.destination;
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
        time.sleep(random.uniform(0, 1))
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
        time.sleep(random.uniform(0, 1))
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


def test_rabbitmq_headers_exchange(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.destination;
        CREATE TABLE {db}.destination(key UInt64, value UInt64)
        ENGINE = MergeTree()
        ORDER BY key;
    """
    )

    num_tables_to_receive = 2
    for consumer_id in range(num_tables_to_receive):
        logging.debug(("Setting up table {}".format(consumer_id)))
        instance.query(
            f"""
            DROP TABLE IF EXISTS {db}.headers_exchange_{consumer_id};
            DROP TABLE IF EXISTS {db}.headers_exchange_{consumer_id}_mv;
            CREATE TABLE {db}.headers_exchange_{consumer_id} (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_num_consumers = 2,
                         rabbitmq_exchange_name = '{unique}_headers_exchange_testing',
                         rabbitmq_exchange_type = 'headers',
                         rabbitmq_flush_interval_ms=1000,
                         rabbitmq_max_block_size=100,
                         rabbitmq_routing_key_list = 'x-match=all,format=logs,type=report,year=2020',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_row_delimiter = '\\n';
            CREATE MATERIALIZED VIEW {db}.headers_exchange_{consumer_id}_mv TO {db}.destination AS
            SELECT key, value FROM {db}.headers_exchange_{consumer_id};
        """
        )

    num_tables_to_ignore = 2
    for consumer_id in range(num_tables_to_ignore):
        logging.debug(
            ("Setting up table {}".format(consumer_id + num_tables_to_receive))
        )
        instance.query(
            f"""
            DROP TABLE IF EXISTS {db}.headers_exchange_{consumer_id + num_tables_to_receive};
            DROP TABLE IF EXISTS {db}.headers_exchange_{consumer_id + num_tables_to_receive}_mv;
            CREATE TABLE {db}.headers_exchange_{consumer_id + num_tables_to_receive} (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_exchange_name = '{unique}_headers_exchange_testing',
                         rabbitmq_exchange_type = 'headers',
                         rabbitmq_routing_key_list = 'x-match=all,format=logs,type=report,year=2019',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_flush_interval_ms=1000,
                         rabbitmq_max_block_size=100,
                         rabbitmq_row_delimiter = '\\n';
            CREATE MATERIALIZED VIEW {db}.headers_exchange_{consumer_id + num_tables_to_receive}_mv TO {db}.destination AS
            SELECT key, value FROM {db}.headers_exchange_{consumer_id + num_tables_to_receive};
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

    fields = {}
    fields["format"] = "logs"
    fields["type"] = "report"
    fields["year"] = "2020"

    for msg_id in range(messages_num):
        channel.basic_publish(
            exchange=f"{unique}_headers_exchange_testing",
            routing_key="",
            properties=pika.BasicProperties(headers=fields, message_id=str(msg_id)),
            body=messages[msg_id],
        )

    connection.close()

    check_expected_result_polling(messages_num * num_tables_to_receive, f"SELECT count() FROM {db}.destination")

    for consumer_id in range(num_tables_to_receive + num_tables_to_ignore):
        instance.query(
            f"""
            DROP TABLE {db}.headers_exchange_{consumer_id}_mv;
            DROP TABLE {db}.headers_exchange_{consumer_id};
        """
        )

    instance.query(
        f"""
        DROP TABLE {db}.destination;
    """
    )


def test_rabbitmq_virtual_columns(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq_virtuals (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_virtuals',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_format = 'JSONEachRow';
        CREATE MATERIALIZED VIEW {db}.view Engine=Log AS
        SELECT value, key, _exchange_name, _channel_id, _delivery_tag, _redelivered FROM {db}.rabbitmq_virtuals;
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    message_num = 10
    i = 0
    messages = []
    for _ in range(message_num):
        messages.append(json.dumps({"key": i, "value": i}))
        i += 1

    for message in messages:
        channel.basic_publish(exchange=f"{unique}_virtuals", routing_key="", body=message)

    check_expected_result_polling(message_num, f"SELECT count() FROM {db}.view")

    connection.close()

    result = instance.query(
        f"""
        SELECT key, value, _exchange_name, SUBSTRING(_channel_id, 1, 3), _delivery_tag, _redelivered
        FROM {db}.view ORDER BY key
    """
    )

    exchange = f"{unique}_virtuals"
    expected = "\n".join(
        [f"{i}\t{i}\t{exchange}\t1_0\t{i+1}\t0" for i in range(10)]
    ) + "\n"

    instance.query(
        f"""
        DROP TABLE {db}.rabbitmq_virtuals;
        DROP TABLE {db}.view;
    """
    )

    assert TSV(result) == TSV(expected)


def test_rabbitmq_virtual_columns_with_materialized_view(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq_virtuals_mv (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_virtuals_mv',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_format = 'JSONEachRow';
        CREATE TABLE {db}.view (key UInt64, value UInt64,
            exchange_name String, channel_id String, delivery_tag UInt64, redelivered UInt8, table_name String) ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
        SELECT *, _exchange_name as exchange_name, _channel_id as channel_id, _delivery_tag as delivery_tag, _redelivered as redelivered, _table as table_name
        FROM {db}.rabbitmq_virtuals_mv;
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    message_num = 10
    i = 0
    messages = []
    for _ in range(message_num):
        messages.append(json.dumps({"key": i, "value": i}))
        i += 1

    for message in messages:
        channel.basic_publish(exchange=f"{unique}_virtuals_mv", routing_key="", body=message)

    check_expected_result_polling(message_num, f"SELECT count() FROM {db}.view")

    connection.close()

    result = instance.query(
        f"SELECT key, value, exchange_name, SUBSTRING(channel_id, 1, 3), delivery_tag, redelivered FROM {db}.view ORDER BY delivery_tag"
    )
    table_name_result = instance.query(f"SELECT table_name, count() FROM {db}.view GROUP BY table_name")
    exchange = f"{unique}_virtuals_mv"
    expected = "\n".join(
        [f"{i}\t{i}\t{exchange}\t1_0\t{i+1}\t0" for i in range(10)]
    ) + "\n"

    instance.query(
        f"""
        DROP TABLE {db}.consumer;
        DROP TABLE {db}.view;
        DROP TABLE {db}.rabbitmq_virtuals_mv
    """
    )

    assert TSV(result) == TSV(expected)
    assert table_name_result == "rabbitmq_virtuals_mv\t10\n"


def test_rabbitmq_many_consumers_to_each_queue(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.destination;
        CREATE TABLE {db}.destination(key UInt64, value UInt64, channel_id String)
        ENGINE = MergeTree()
        ORDER BY key;
    """
    )

    num_tables = 4
    for table_id in range(num_tables):
        logging.debug(("Setting up table {}".format(table_id)))
        instance.query(
            f"""
            DROP TABLE IF EXISTS {db}.many_consumers_{table_id};
            DROP TABLE IF EXISTS {db}.many_consumers_{table_id}_mv;
            CREATE TABLE {db}.many_consumers_{table_id} (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_exchange_name = '{unique}_many_consumers',
                         rabbitmq_num_queues = 2,
                         rabbitmq_num_consumers = 2,
                         rabbitmq_flush_interval_ms=1000,
                         rabbitmq_max_block_size=100,
                         rabbitmq_queue_base = '{unique}_many_consumers',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_row_delimiter = '\\n';
            CREATE MATERIALIZED VIEW {db}.many_consumers_{table_id}_mv TO {db}.destination AS
            SELECT key, value, _channel_id as channel_id FROM {db}.many_consumers_{table_id};
        """
        )

    i = [0]
    messages_num = 1000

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
                exchange=f"{unique}_many_consumers",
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
        time.sleep(random.uniform(0, 1))
        thread.start()

    check_expected_result_polling(messages_num * threads_num, f"SELECT count() FROM {db}.destination")

    result2 = instance.query(f"SELECT count(DISTINCT channel_id) FROM {db}.destination")

    for thread in threads:
        thread.join()

    for consumer_id in range(num_tables):
        instance.query(
            f"""
            DROP TABLE {db}.many_consumers_{consumer_id};
            DROP TABLE {db}.many_consumers_{consumer_id}_mv;
        """
        )

    instance.query(
        f"""
        DROP TABLE {db}.destination;
    """
    )

    # 4 tables, 2 consumers for each table => 8 consumer tags
    assert int(result2) == 8


def test_rabbitmq_commit_on_block_write(rabbitmq_cluster, db, unique):
    logging.getLogger("pika").propagate = False
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_block',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_base = '{unique}_block',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size = 100,
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.rabbitmq;
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    cancel = threading.Event()

    i = [0]

    def produce():
        while not cancel.is_set():
            messages = []
            for _ in range(101):
                messages.append(json.dumps({"key": i[0], "value": i[0]}))
                i[0] += 1
            for message in messages:
                channel.basic_publish(exchange=f"{unique}_block", routing_key="", body=message)

    rabbitmq_thread = threading.Thread(target=produce)
    rabbitmq_thread.start()

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        if int(instance.query(f"SELECT count() FROM {db}.view")) != 0:
            break
        time.sleep(1)
    else:
        cancel.set()
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The count is still 0."
        )

    cancel.set()

    instance.query(f"DETACH TABLE {db}.rabbitmq;")

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        if (
            int(
                instance.query(
                    "SELECT count() FROM system.tables WHERE database='test' AND name='rabbitmq'"
                )
            )
            != 1
        ):
            break
        time.sleep(1)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The table 'rabbitmq' still exists."
        )

    instance.query(f"ATTACH TABLE {db}.rabbitmq;")

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        if int(instance.query(f"SELECT uniqExact(key) FROM {db}.view")) >= i[0]:
            break
        time.sleep(1)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The uniqExact(key) is still less than {i[0]}."
        )

    result = int(instance.query(f"SELECT count() == uniqExact(key) FROM {db}.view"))

    instance.query(
        f"""
        DROP TABLE {db}.consumer;
        DROP TABLE {db}.view;
    """
    )

    rabbitmq_thread.join()
    connection.close()

    assert result == 1, "Messages from RabbitMQ get duplicated!"


def test_rabbitmq_no_connection_at_startup_1(rabbitmq_cluster, db, unique):
    error = instance.query_and_get_error(
        f"""
        CREATE TABLE {db}.cs (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'no_connection_at_startup:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_cs',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_num_consumers = '5',
                     rabbitmq_row_delimiter = '\\n';
    """
    )
    assert "CANNOT_CONNECT_RABBITMQ" in error


def test_rabbitmq_format_factory_settings(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.format_settings (
            id String, date DateTime
        ) ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_format_settings',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_format = 'JSONEachRow',
                     date_time_input_format = 'best_effort';
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    message = json.dumps(
        {"id": "format_settings_test", "date": "2021-01-19T14:42:33.1829214Z"}
    )
    expected = instance.query(
        """SELECT parseDateTimeBestEffort(CAST('2021-01-19T14:42:33.1829214Z', 'String'))"""
    )

    channel.basic_publish(exchange=f"{unique}_format_settings", routing_key="", body=message)
    result = ""
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance.query(f"SELECT date FROM {db}.format_settings")
        if result == expected:
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match the expected value."
        )

    instance.query(
        f"""
        CREATE TABLE {db}.view (
            id String, date DateTime
        ) ENGINE = MergeTree ORDER BY id;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.format_settings;
        """
    )

    channel.basic_publish(exchange=f"{unique}_format_settings", routing_key="", body=message)

    result = ""
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance.query(f"SELECT date FROM {db}.view")
        if result == expected:
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match the expected value."
        )

    connection.close()
    instance.query(
        f"""
        DROP TABLE {db}.consumer;
        DROP TABLE {db}.format_settings;
    """
    )

    assert result == expected


def test_rabbitmq_vhost(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq_vhost (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_vhost',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_vhost = '/'
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.basic_publish(
        exchange=f"{unique}_vhost", routing_key="", body=json.dumps({"key": 1, "value": 2})
    )
    connection.close()
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance.query(
            f"SELECT * FROM {db}.rabbitmq_vhost ORDER BY key", ignore_error=True
        )
        if result == "1\t2\n":
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match the expected value '1\\t2\\n'."
        )


def test_rabbitmq_trickle_does_not_spin_event_loop(rabbitmq_cluster, db, unique):
    # A trickle of messages must not keep a core busy: the event loop blocks in the poller.
    if instance.is_built_with_sanitizer():
        pytest.skip("CPU-tick bound is meaningless under sanitizers; covered by gtest LoopingTaskBlocksAndStops")
    instance.query(
        f"""
        CREATE TABLE {db}.trickle (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_trickle',
                     rabbitmq_queue_base = '{unique}_trickle',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_flush_interval_ms = 2000,
                     rabbitmq_max_block_size = 1000;
        CREATE TABLE {db}.view (key UInt64, value UInt64)
            ENGINE = MergeTree ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.trickle;
        """
    )

    def server_cpu_ticks():
        # utime + stime of the whole server, in clock ticks (100/s).
        return int(instance.exec_in_container(
            ["bash", "-c", "pid=$(awk '/^PID:/{print $2}' /var/lib/clickhouse/status); "
             "sed 's/.*) //' /proc/$pid/stat | awk '{print $12+$13}'"],
            user="root",
        ))

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    def publish(key):
        channel.basic_publish(
            exchange=f"{unique}_trickle", routing_key="", body=json.dumps({"key": key, "value": key})
        )

    # One message first, so the measurement starts with streaming already active.
    publish(0)
    check_expected_result_polling(1, f"SELECT count() FROM {db}.view")

    # Idle window first: only the difference counts, so a slow (sanitizer) build does not fail the test.
    before = server_cpu_ticks()
    time.sleep(10)
    idle = server_cpu_ticks() - before

    before = server_cpu_ticks()
    for key in range(1, 51):
        publish(key)
        time.sleep(0.2)
    busy = server_cpu_ticks() - before
    connection.close()

    check_expected_result_polling(51, f"SELECT count() FROM {db}.view")

    # ~10 s window: a spinning loop adds most of a core (~1000 ticks).
    logging.info(f"CPU ticks in 10 s: {idle} idle, {busy} while consuming")
    assert busy - idle < 300, (
        f"the server used {busy} CPU ticks while consuming 50 messages over 10 s and {idle} idle; "
        "the event loop is spinning instead of blocking in the poller"
    )


def test_rabbitmq_drop_table_properly(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq_drop (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_exchange_name = '{unique}_drop',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_base = '{unique}_rabbit_queue_drop'
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    channel.basic_publish(
        exchange=f"{unique}_drop", routing_key="", body=json.dumps({"key": 1, "value": 2})
    )
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance.query(
            f"SELECT * FROM {db}.rabbitmq_drop ORDER BY key", ignore_error=True
        )
        if result == "1\t2\n":
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match the expected value '1\\t2\\n'."
        )

    exists = channel.queue_declare(queue=f"{unique}_rabbit_queue_drop", passive=True)
    assert exists

    instance.query(f"DROP TABLE {db}.rabbitmq_drop")

    # Only a 404 means the queue is gone. A successful passive declare leaves the channel
    # usable, and the 404 path breaks out at once, so the channel is never used after the
    # broker closes it.
    queue_removal_timeout_sec = 30
    deadline = time.monotonic() + queue_removal_timeout_sec
    while True:
        try:
            channel.queue_declare(queue=f"{unique}_rabbit_queue_drop", passive=True)
        except pika.exceptions.ChannelClosedByBroker as e:
            assert e.reply_code == 404, f"unexpected channel close: {e}"
            break
        # The last declare lands at the deadline, so the accepted window is exactly
        # queue_removal_timeout_sec.
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            pytest.fail(
                f"Queue {unique}_rabbit_queue_drop still exists "
                f"{queue_removal_timeout_sec} seconds after DROP TABLE."
            )
        time.sleep(min(0.5, remaining))


def test_rabbitmq_drop_table_waits_for_consumer_channels(rabbitmq_cluster, db, unique):
    # A queue.delete carries AMQP::ifunused, and AMQP orders method completion per channel only,
    # so the delete is issued on a fresh channel while the consumer may still be registered on
    # its own one, and a classic queue then refuses it. The broker deregisters a channel's
    # consumers while handling its channel.close, before answering it, so DROP TABLE must see
    # that answer before it asks for the deletion.
    table = f"{db}.rabbitmq_drop_awaits"
    queue = f"{unique}_rabbit_queue_drop_awaits"
    instance.query(
        f"""
        CREATE TABLE {table} (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_exchange_name = '{unique}_drop_awaits',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_base = '{queue}'
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.basic_publish(
        exchange=f"{unique}_drop_awaits", routing_key="", body=json.dumps({"key": 1, "value": 2})
    )

    # Reading attaches the consumer whose channel the deletion has to wait for.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        if instance.query(f"SELECT * FROM {table} ORDER BY key", ignore_error=True) == "1\t2\n":
            break
        time.sleep(0.05)
    else:
        pytest.fail(f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached before reading a message.")

    assert channel.queue_declare(queue=queue, passive=True)

    # Both patterns are scoped to this table's own logger, so no other test in this module can
    # satisfy them, and the close they match is this table's own consumer connection. The consumer
    # closes its connection synchronously: the line is logged after the broker confirmed the close,
    # which it does after removing the consumer.
    closed_pattern = f"StorageRabbitMQ ({table}): Consumer channel .* is closed"
    deleted_pattern = f"StorageRabbitMQ ({table}): Successfully deleted queue {queue}"

    def first_timestamp(lines):
        match = re.search(r"\d{4}\.\d{2}\.\d{2} \d{2}:\d{2}:\d{2}\.\d+", lines)
        assert match, f"no timestamp in matched log lines: {lines}"
        return match.group(0)

    assert not instance.grep_in_log(closed_pattern), "consumer channel closed before DROP TABLE"

    instance.query(f"DROP TABLE {table}")

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        deleted = instance.grep_in_log(deleted_pattern, only_latest=True)
        if deleted:
            break
        time.sleep(0.5)
    else:
        pytest.fail(f"Queue {queue} was not deleted within {DEFAULT_TIMEOUT_SEC} seconds.")

    closed = instance.grep_in_log(closed_pattern, only_latest=True)
    assert closed, "DROP TABLE deleted the queue without awaiting the consumer channel close"
    assert first_timestamp(closed) <= first_timestamp(deleted), (
        f"consumer channel closed after the queue was deleted:\n{closed}\n{deleted}"
    )

    # The queue must be really gone, not merely reported as deleted. Only a 404 means that.
    try:
        channel.queue_declare(queue=queue, passive=True)
    except pika.exceptions.ChannelClosedByBroker as e:
        assert e.reply_code == 404, f"unexpected channel close: {e}"
    else:
        pytest.fail(f"Queue {queue} still exists after DROP TABLE.")


def test_rabbitmq_detach_after_failed_truncate_keeps_queue(rabbitmq_cluster, db, unique):
    # checkTableCanBeDropped() marks the table before the statement it guards can fail, and nothing
    # ever unmarks it, so a table whose TRUNCATE threw stays marked while remaining fully alive. A
    # later DETACH is not a drop, so it must leave the queue and its unconsumed messages alone.
    table = f"{db}.rabbitmq_detach_keeps_queue"
    queue = f"{unique}_rabbit_queue_detach_keeps"
    instance.query(
        f"""
        CREATE TABLE {table} (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_exchange_name = '{unique}_detach_keeps',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_base = '{queue}'
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.basic_publish(
        exchange=f"{unique}_detach_keeps", routing_key="", body=json.dumps({"key": 1, "value": 2})
    )

    # Reading attaches the consumer, so the shutdown below takes the same path a drop would.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        if instance.query(f"SELECT * FROM {table} ORDER BY key", ignore_error=True) == "1\t2\n":
            break
        time.sleep(0.05)
    else:
        pytest.fail(f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached before reading a message.")

    assert channel.queue_declare(queue=queue, passive=True)

    # RabbitMQ does not implement truncate, so this throws after the table was already marked.
    error = instance.query_and_get_error(f"TRUNCATE TABLE {table}")
    assert "NOT_IMPLEMENTED" in error, f"TRUNCATE failed for another reason: {error}"

    # The table is still alive, so the mark it now carries must not turn this into a queue deletion.
    instance.query(f"DETACH TABLE {table}")

    # Both patterns are scoped to this table's own logger, so no other test can satisfy them. The
    # refusal line is checked as well, so a delete that was attempted and refused cannot pass for
    # one that was never attempted.
    deleted_pattern = f"StorageRabbitMQ ({table}): Successfully deleted queue {queue}"
    failed_pattern = f"StorageRabbitMQ ({table}): Failed to delete queue {queue}"
    assert not instance.grep_in_log(deleted_pattern), "DETACH TABLE deleted the queue"
    assert not instance.grep_in_log(failed_pattern), "DETACH TABLE tried to delete the queue"

    # A passive declare that 404s closes the channel, so ask on a channel nothing else has used.
    check_channel = connection.channel()
    assert check_channel.queue_declare(queue=queue, passive=True), (
        f"Queue {queue} is gone after DETACH TABLE."
    )

    instance.query(f"ATTACH TABLE {table}")
    instance.query(f"DROP TABLE {table}")


def test_rabbitmq_queue_settings(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq_settings (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_rabbit_exchange',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_base = '{unique}_rabbit_queue_settings',
                     rabbitmq_queue_settings_list = 'x-max-length=10,x-overflow=reject-publish'
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    for i in range(50):
        channel.basic_publish(
            exchange=f"{unique}_rabbit_exchange",
            routing_key="",
            body=json.dumps({"key": 1, "value": 2}),
        )
    connection.close()

    instance.query(
        f"""
        CREATE TABLE {db}.view (key UInt64, value UInt64)
        ENGINE = MergeTree ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.rabbitmq_settings;
        """
    )

    time.sleep(5)

    check_expected_result_polling(10, f"SELECT count() FROM {db}.view")

    instance.query(f"DROP TABLE {db}.rabbitmq_settings")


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
        time.sleep(random.uniform(0, 1))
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


def test_rabbitmq_produce_consume_avro(rabbitmq_cluster, db, unique):
    num_rows = 75

    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.view;
        DROP TABLE IF EXISTS {db}.rabbit;
        DROP TABLE IF EXISTS {db}.rabbit_writer;

        CREATE TABLE {db}.rabbit_writer (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_format = 'Avro',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_exchange_name = '{unique}_avro',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'avro';

        CREATE TABLE {db}.rabbit (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_format = 'Avro',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_exchange_name = '{unique}_avro',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'avro';

        CREATE MATERIALIZED VIEW {db}.view Engine=Log AS
            SELECT key, value FROM {db}.rabbit;
    """
    )

    instance.query(
        f"INSERT INTO {db}.rabbit_writer select number*10 as key, number*100 as value from numbers({num_rows}) SETTINGS output_format_avro_rows_in_file = 7"
    )

    # Ideally we should wait for an event
    time.sleep(3)

    expected_num_rows = instance.query(
        f"SELECT COUNT(1) FROM {db}.view", ignore_error=True
    )
    assert int(expected_num_rows) == num_rows

    expected_max_key = instance.query(
        f"SELECT max(key) FROM {db}.view", ignore_error=True
    )
    assert int(expected_max_key) == (num_rows - 1) * 10


def test_rabbitmq_bad_args(rabbitmq_cluster, db, unique):
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.exchange_declare(exchange=f"{unique}_f", exchange_type="fanout")
    assert "Unable to declare exchange" in instance.query_and_get_error(
        f"""
        CREATE TABLE {db}.drop (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_exchange_name = '{unique}_f',
                     rabbitmq_format = 'JSONEachRow';
    """
    )


def test_rabbitmq_issue_30691(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq_drop (json String)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_exchange_name = '{unique}_30691',
                     rabbitmq_row_delimiter = '\\n', -- Works only if adding this setting
                     rabbitmq_format = 'LineAsString',
                     rabbitmq_queue_base = '{unique}_30691';
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    channel.basic_publish(
        exchange=f"{unique}_30691",
        routing_key="",
        body=json.dumps(
            {
                "event_type": "purge",
                "as_src": 1234,
                "as_dst": 0,
                "as_path": "",
                "local_pref": 100,
                "med": 0,
                "peer_as_dst": 0,
                "ip_src": "<redacted ipv6>",
                "ip_dst": "<redacted ipv6>",
                "port_src": 443,
                "port_dst": 41930,
                "ip_proto": "tcp",
                "tos": 0,
                "stamp_inserted": "2021-10-26 15:20:00",
                "stamp_updated": "2021-10-26 15:23:14",
                "packets": 2,
                "bytes": 1216,
                "writer_id": "default_amqp/449206",
            }
        ),
    )
    result = ""
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance.query(f"SELECT * FROM {db}.rabbitmq_drop", ignore_error=True)
        logging.debug(result)
        if result != "":
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result is still empty."
        )
    assert (
        result.strip()
        == """{"event_type": "purge", "as_src": 1234, "as_dst": 0, "as_path": "", "local_pref": 100, "med": 0, "peer_as_dst": 0, "ip_src": "<redacted ipv6>", "ip_dst": "<redacted ipv6>", "port_src": 443, "port_dst": 41930, "ip_proto": "tcp", "tos": 0, "stamp_inserted": "2021-10-26 15:20:00", "stamp_updated": "2021-10-26 15:23:14", "packets": 2, "bytes": 1216, "writer_id": "default_amqp/449206"}"""
    )


def test_rabbitmq_drop_mv(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.drop_mv (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_mv',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_queue_base = '{unique}_drop_mv';
    """
    )
    instance.query(
        f"""
        CREATE TABLE {db}.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
    """
    )
    instance.query(
        f"""
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.drop_mv;
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    for i in range(20):
        channel.basic_publish(
            exchange=f"{unique}_mv", routing_key="", body=json.dumps({"key": i, "value": i})
        )

    check_expected_result_polling(20, f"SELECT count() FROM {db}.view")

    instance.query(f"DROP VIEW {db}.consumer SYNC")
    for i in range(20, 40):
        channel.basic_publish(
            exchange=f"{unique}_mv", routing_key="", body=json.dumps({"key": i, "value": i})
        )

    instance.query(
        f"""
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.drop_mv;
    """
    )
    for i in range(40, 50):
        channel.basic_publish(
            exchange=f"{unique}_mv", routing_key="", body=json.dumps({"key": i, "value": i})
        )

    check_expected_result_polling(50, f"SELECT count() FROM {db}.view")

    result = instance.query(f"SELECT * FROM {db}.view ORDER BY key")
    rabbitmq_check_result(result, True)

    instance.query(f"DROP VIEW {db}.consumer SYNC")
    time.sleep(10)
    for i in range(50, 60):
        channel.basic_publish(
            exchange=f"{unique}_mv", routing_key="", body=json.dumps({"key": i, "value": i})
        )
    connection.close()

    count = 0
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        count = int(instance.query(f"SELECT count() FROM {db}.drop_mv"))
        if count:
            break
        time.sleep(0.05)
    else:
        pytest.fail("Time limit of 30 seconds reached. The count is still 0.")

    instance.query(f"DROP TABLE {db}.drop_mv")
    assert count > 0


def test_rabbitmq_random_detach(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_random',
                     rabbitmq_queue_base = '{unique}_random',
                     rabbitmq_num_queues = 2,
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_num_consumers = 2,
                     rabbitmq_format = 'JSONEachRow';
        CREATE TABLE {db}.view (key UInt64, value UInt64, channel_id String)
            ENGINE = MergeTree
            ORDER BY key;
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
        for j in range(messages_num):
            messages.append(json.dumps({"key": i[0], "value": i[0]}))
            i[0] += 1
            mes_id = str(i)
            channel.basic_publish(
                exchange=f"{unique}_random",
                routing_key="",
                properties=pika.BasicProperties(message_id=mes_id),
                body=messages[-1],
            )
        connection.close()

    threads = []
    threads_num = 20

    for _ in range(threads_num):
        threads.append(threading.Thread(target=produce))
    for thread in threads:
        time.sleep(random.uniform(0, 1))
        thread.start()

    for thread in threads:
        thread.join()


def test_rabbitmq_predefined_configuration(rabbitmq_cluster, db, unique):
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ(rabbit1, rabbitmq_vhost = '/')
            SETTINGS rabbitmq_flush_interval_ms=1000;
        """
    )

    # Exchange name 'named' is hardcoded in the named collection config (named_collection.xml)
    channel.basic_publish(
        exchange="named", routing_key="", body=json.dumps({"key": 1, "value": 2})
    )

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance.query(
            f"SELECT * FROM {db}.rabbitmq ORDER BY key", ignore_error=True
        )
        if result == "1\t2\n":
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match the expected value '1\\t2\\n'."
        )

    instance.restart_clickhouse()
    channel.basic_publish(
        exchange="named", routing_key="", body=json.dumps({"key": 1, "value": 2})
    )
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance.query(
            f"SELECT * FROM {db}.rabbitmq ORDER BY key", ignore_error=True
        )
        if result == "1\t2\n":
            break
        time.sleep(0.05)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match the expected value '1\\t2\\n'."
        )


def test_rabbitmq_server_credentials_need_configured_destination(rabbitmq_cluster, db, unique):
    # The `<rabbitmq>` credentials of configs/rabbitmq.xml are not used for a host that the table names.
    error = instance.query_and_get_error(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_exchange_name = '{unique}_own_host',
                     rabbitmq_format = 'JSONEachRow';
        """
    )
    assert "comes from a named collection defined in the server configuration" in error

    # They are used for the destination of a named collection defined in the server configuration.
    instance.query(
        f"""
        CREATE TABLE {db}.rabbit_in (key UInt64, value UInt64)
            ENGINE = RabbitMQ(rabbit_server_credentials, rabbitmq_exchange_name = '{unique}_configured', rabbitmq_commit_on_select = 1);
        CREATE TABLE {db}.rabbit_out (key UInt64, value UInt64)
            ENGINE = RabbitMQ(rabbit_server_credentials, rabbitmq_exchange_name = '{unique}_configured');
        INSERT INTO {db}.rabbit_out VALUES (1, 1), (2, 2), (3, 3);
        """
    )
    check_direct_select_result_polling(
        f"SELECT * FROM {db}.rabbit_in ORDER BY key", reference="1\t1\n2\t2\n3\t3"
    )


def test_rabbitmq_msgpack(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        drop table if exists {db}.rabbit_in;
        drop table if exists {db}.rabbit_out;
        create table
            {db}.rabbit_in (val String)
            engine=RabbitMQ
            settings rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_xhep',
                     rabbitmq_format = 'MsgPack',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_num_consumers = 1;
        create table
            {db}.rabbit_out (val String)
            engine=RabbitMQ
            settings rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_xhep',
                     rabbitmq_format = 'MsgPack',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_num_consumers = 1;
        set stream_like_engine_allow_direct_select=1;
        insert into {db}.rabbit_out select 'kek';
        """
    )

    result = ""
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance.query(f"select * from {db}.rabbit_in;")
        if result.strip() == "kek":
            break
        time.sleep(1)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match 'kek'."
        )

    assert result.strip() == "kek"


def test_rabbitmq_address(rabbitmq_cluster, db, unique):
    instance2.query(f"CREATE DATABASE IF NOT EXISTS {db}")
    instance2.query(
        f"""
        drop table if exists {db}.rabbit_in;
        drop table if exists {db}.rabbit_out;
        create table
            {db}.rabbit_in (val String)
            engine=RabbitMQ
            SETTINGS rabbitmq_exchange_name = '{unique}_rxhep',
                     rabbitmq_format = 'CSV',
                     rabbitmq_num_consumers = 1,
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_address='amqp://root:clickhouse@rabbitmq1:5672/';
        create table
            {db}.rabbit_out (val String) engine=RabbitMQ
            SETTINGS rabbitmq_exchange_name = '{unique}_rxhep',
                     rabbitmq_format = 'CSV',
                     rabbitmq_num_consumers = 1,
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_address='amqp://root:clickhouse@rabbitmq1:5672/';
        set stream_like_engine_allow_direct_select=1;
        insert into {db}.rabbit_out select 'kek';
    """
    )

    result = ""
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        result = instance2.query(f"select * from {db}.rabbit_in;")
        if result.strip() == "kek":
            break
        time.sleep(1)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The result did not match 'kek'."
        )

    assert result.strip() == "kek"

    instance2.query(f"DROP DATABASE {db} SYNC")


def test_format_with_prefix_and_suffix(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_insert',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'custom',
                     rabbitmq_format = 'CustomSeparated';
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    consumer_connection = pika.BlockingConnection(parameters)

    consumer = consumer_connection.channel()
    result = consumer.queue_declare(queue="")
    queue_name = result.method.queue
    consumer.queue_bind(exchange=f"{unique}_insert", queue=queue_name, routing_key="custom")

    instance.query(
        f"INSERT INTO {db}.rabbitmq select number*10 as key, number*100 as value from numbers(2) settings format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>\n'"
    )

    insert_messages = []

    def onReceived(channel, method, properties, body):
        message = body.decode()
        insert_messages.append(message)
        logging.debug(f"Received {len(insert_messages)} message: {message}")
        if len(insert_messages) == 2:
            channel.stop_consuming()

    consumer.basic_consume(queue_name, onReceived)

    consumer.start_consuming()
    consumer_connection.close()

    assert (
        "".join(insert_messages)
        == "<prefix>\n0\t0\n<suffix>\n<prefix>\n10\t100\n<suffix>\n"
    )


def test_max_rows_per_message(rabbitmq_cluster, db, unique):
    num_rows = 5

    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.view;
        DROP TABLE IF EXISTS {db}.rabbit;

        CREATE TABLE {db}.rabbit (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_format = 'CustomSeparated',
                     rabbitmq_exchange_name = '{unique}_custom',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_routing_key_list = 'custom1',
                     rabbitmq_max_rows_per_message = 3,
                     rabbitmq_flush_interval_ms = 1000,
                     format_custom_result_before_delimiter = '<prefix>\n',
                     format_custom_result_after_delimiter = '<suffix>\n';

        CREATE MATERIALIZED VIEW {db}.view Engine=Log AS
            SELECT key, value FROM {db}.rabbit;
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    consumer_connection = pika.BlockingConnection(parameters)

    consumer = consumer_connection.channel()
    result = consumer.queue_declare(queue="")
    queue_name = result.method.queue
    consumer.queue_bind(exchange=f"{unique}_custom", queue=queue_name, routing_key="custom1")

    instance.query(
        f"INSERT INTO {db}.rabbit select number*10 as key, number*100 as value from numbers({num_rows}) settings format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>\n'"
    )

    insert_messages = []

    def onReceived(channel, method, properties, body):
        insert_messages.append(body.decode())
        if len(insert_messages) == 2:
            channel.stop_consuming()

    consumer.basic_consume(queue_name, onReceived)
    consumer.start_consuming()
    consumer_connection.close()

    assert len(insert_messages) == 2

    assert (
        "".join(insert_messages)
        == "<prefix>\n0\t0\n10\t100\n20\t200\n<suffix>\n<prefix>\n30\t300\n40\t400\n<suffix>\n"
    )

    check_expected_result_polling(num_rows, f"SELECT count() FROM {db}.view")

    result = instance.query(f"SELECT * FROM {db}.view ORDER BY key")
    assert result == "0\t0\n10\t100\n20\t200\n30\t300\n40\t400\n"


def test_max_rows_per_message_zero(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbit (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_exchange_name = '{unique}_zero',
                     rabbitmq_max_rows_per_message = 0;
        """
    )

    assert "BAD_ARGUMENTS" in instance.query_and_get_error(f"INSERT INTO {db}.rabbit VALUES (1, 2)", timeout=60)


def test_rabbitmq_insert_uses_table_format_settings(rabbitmq_cluster, db, unique):
    # An INSERT applies the format settings and the schema of the table definition, as reading from the table does.
    instance.create_format_schema(
        f"{unique}.proto", 'syntax = "proto3"; message KeyValueProto { uint64 key = 1; string value = 2; }'
    )
    cases = {
        "csv": ("key UInt64, value String", "rabbitmq_format = 'CSV', format_csv_delimiter = ';'", "VALUES (1, 'x')"),
        # The INSERT sets the opposite value: the table's value wins, as for a SELECT from the table.
        "json": (
            "x UInt64",
            "rabbitmq_format = 'JSONEachRow', output_format_json_quote_64bit_integers = 1",
            "SETTINGS output_format_json_quote_64bit_integers = 0 VALUES (44)",
        ),
        # The column order differs from the field numbers, so an autogenerated schema encodes differently.
        "protobuf": (
            "value String, key UInt64",
            f"rabbitmq_format = 'Protobuf', rabbitmq_schema = '{unique}.proto:KeyValueProto'",
            "VALUES ('x', 1)",
        ),
        "avro": ("key UInt64", "rabbitmq_format = 'Avro', output_format_avro_rows_in_file = 2", "VALUES (1), (2)"),
    }
    credentials = pika.PlainCredentials("root", "clickhouse")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    )
    channel = connection.channel()
    messages = {}
    for name, (columns, settings, values) in cases.items():
        exchange = f"{unique}_{name}"
        channel.exchange_declare(exchange=exchange, exchange_type="fanout")
        channel.queue_declare(queue=exchange)
        channel.queue_bind(exchange=exchange, queue=exchange)
        instance.query(
            f"""
            CREATE TABLE {db}.{name} ({columns})
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_exchange_name = '{exchange}',
                         rabbitmq_queue_consume = 1,
                         rabbitmq_queue_base = '{exchange}_unused',
                         {settings};
            """
        )
        instance.query(f"INSERT INTO {db}.{name} {values}", timeout=60)
        messages[name] = []
        while (body := channel.basic_get(queue=exchange, auto_ack=True)[2]) is not None:
            messages[name].append(body)
        channel.queue_delete(queue=exchange)
        channel.exchange_delete(exchange=exchange)
    connection.close()

    decoded = []
    for body in messages["protobuf"]:
        message = rabbitmq_pb2.KeyValueProto()
        # `Protobuf` is length-delimited, the length of this message fits in one byte.
        message.ParseFromString(body[1:])
        decoded.append((message.key, message.value))
    observed = {"csv": messages["csv"], "json": messages["json"], "protobuf": decoded, "avro": len(messages["avro"])}
    assert observed == {
        "csv": [b'1;"x"\n'],
        "json": [b'{"x":"44"}\n'],
        "protobuf": [(1, "x")],
        # Both rows in one message.
        "avro": 1,
    }, messages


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


def test_block_based_formats_1(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_PrettySpace',
                     rabbitmq_exchange_type = 'direct',
                     rabbitmq_max_block_size = 100,
                     rabbitmq_flush_interval_ms = 1000,
                     rabbitmq_routing_key_list = 'PrettySpace',
                     rabbitmq_format = 'PrettySpace';
    """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    consumer_connection = pika.BlockingConnection(parameters)

    consumer = consumer_connection.channel()
    result = consumer.queue_declare(queue="")
    queue_name = result.method.queue
    consumer.queue_bind(
        exchange=f"{unique}_PrettySpace", queue=queue_name, routing_key="PrettySpace"
    )

    instance.query(
        f"INSERT INTO {db}.rabbitmq SELECT number * 10 as key, number * 100 as value FROM numbers(5) settings max_block_size=2, optimize_trivial_insert_select=0, output_format_pretty_color=1, output_format_pretty_row_numbers=0;"
    )
    insert_messages = []

    def onReceived(channel, method, properties, body):
        insert_messages.append(body.decode())
        if len(insert_messages) == 3:
            channel.stop_consuming()

    consumer.basic_consume(queue_name, onReceived)
    consumer.start_consuming()
    consumer_connection.close()

    assert len(insert_messages) == 3

    data = []
    for message in insert_messages:
        split = message.split("\n")
        assert split[0] == " \x1b[1mkey\x1b[0m   \x1b[1mvalue\x1b[0m"
        assert split[1] == ""
        assert split[-1] == ""
        data += [line.split() for line in split[2:-1]]

    assert data == [
        ["0", "0"],
        ["10", "100"],
        ["20", "200"],
        ["30", "300"],
        ["40", "400"],
    ]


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


def test_rabbitmq_flush_by_block_size(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
         DROP TABLE IF EXISTS {db}.view;
         DROP TABLE IF EXISTS {db}.consumer;

         CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
             ENGINE = RabbitMQ
             SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                      rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                      rabbitmq_exchange_name = '{unique}_flush_by_block',
                      rabbitmq_queue_base = '{unique}_flush_by_block',
                      rabbitmq_max_block_size = 100,
                      rabbitmq_flush_interval_ms = 640000, /* should not flush by time during test */
                      rabbitmq_format = 'JSONEachRow';

         CREATE TABLE {db}.view (key UInt64, value UInt64)
             ENGINE = MergeTree()
             ORDER BY key;

         CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
             SELECT * FROM {db}.rabbitmq;

        SYSTEM STOP MERGES;
     """
    )

    cancel = threading.Event()

    def produce():
        credentials = pika.PlainCredentials("root", "clickhouse")
        parameters = pika.ConnectionParameters(
            rabbitmq_cluster.rabbitmq_ip,
            rabbitmq_cluster.rabbitmq_port,
            "/",
            credentials,
        )
        connection = pika.BlockingConnection(parameters)

        while not cancel.is_set():
            try:
                channel = connection.channel()
                channel.basic_publish(
                    exchange=f"{unique}_flush_by_block",
                    routing_key="",
                    body=json.dumps({"key": 0, "value": 0}),
                )
            except Exception as e:
                logging.debug(f"Got error: {str(e)}")

    produce_thread = threading.Thread(target=produce)
    produce_thread.start()

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        if (
            int(
                instance.query(
                    f"SELECT count() FROM system.parts WHERE database = '{db}' AND table = 'view' AND name = 'all_1_1_0'"
                )
            )
            != 0
        ):
            break
        time.sleep(0.5)
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The part 'all_1_1_0' is still missing."
        )

    cancel.set()
    produce_thread.join()

    # more flushes can happens during test, we need to check only result of first flush (part named all_1_1_0).
    result = instance.query(f"SELECT count() FROM {db}.view WHERE _part='all_1_1_0'")
    # logging.debug(result)

    instance.query(
        f"""
         DROP TABLE {db}.consumer;
         DROP TABLE {db}.view;
         DROP TABLE {db}.rabbitmq;
     """
    )

    # 100 = first poll should return 100 messages (and rows)
    # not waiting for stream_flush_interval_ms
    assert (
        int(result) == 100
    ), "Messages from rabbitmq should be flushed when block of size rabbitmq_max_block_size is formed!"


def test_rabbitmq_flush_by_time(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.view;
        DROP TABLE IF EXISTS {db}.consumer;

        CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_flush_by_time',
                     rabbitmq_queue_base = '{unique}_flush_by_time',
                     rabbitmq_max_block_size = 100,
                     rabbitmq_flush_interval_ms = 5000,
                     rabbitmq_format = 'JSONEachRow';

        CREATE TABLE {db}.view (key UInt64, value UInt64, ts DateTime64(3) MATERIALIZED now64(3))
            ENGINE = MergeTree()
            ORDER BY key;
    """
    )

    cancel = threading.Event()

    def produce():
        credentials = pika.PlainCredentials("root", "clickhouse")
        parameters = pika.ConnectionParameters(
            rabbitmq_cluster.rabbitmq_ip,
            rabbitmq_cluster.rabbitmq_port,
            "/",
            credentials,
        )
        connection = pika.BlockingConnection(parameters)

        while not cancel.is_set():
            try:
                channel = connection.channel()
                channel.basic_publish(
                    exchange=f"{unique}_flush_by_time",
                    routing_key="",
                    body=json.dumps({"key": 0, "value": 0}),
                )
                logging.debug("Produced a message")
                time.sleep(0.8)
            except Exception as e:
                logging.debug(f"Got error: {str(e)}")

    produce_thread = threading.Thread(target=produce)
    produce_thread.start()

    instance.query(
        f"""
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT * FROM {db}.rabbitmq;
    """
    )

    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        time.sleep(0.2)
        total_count = instance.query(
            f"SELECT count() FROM system.parts WHERE database = '{db}' AND table = 'view'"
        )
        logging.debug(f"kssenii total count: {total_count}")
        count = int(
            instance.query(
                f"SELECT count() FROM system.parts WHERE database = '{db}' AND table = 'view' AND name = 'all_1_1_0'"
            )
        )
        logging.debug(f"kssenii count: {count}")
        if count > 0:
            break
    else:
        pytest.fail(
            f"Time limit of {DEFAULT_TIMEOUT_SEC} seconds reached. The part 'all_1_1_0' is still missing."
        )

    time.sleep(12)
    result = instance.query(f"SELECT uniqExact(ts) FROM {db}.view")

    cancel.set()
    produce_thread.join()

    instance.query(
        f"""
        DROP TABLE {db}.consumer;
        DROP TABLE {db}.view;
        DROP TABLE {db}.rabbitmq;
    """
    )

    assert int(result) == 3


def test_rabbitmq_handle_error_mode_stream(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.rabbitmq;
        DROP TABLE IF EXISTS {db}.view;
        DROP TABLE IF EXISTS {db}.data;
        DROP TABLE IF EXISTS {db}.errors;
        DROP TABLE IF EXISTS {db}.errors_view;

        CREATE TABLE {db}.rabbit (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{rabbitmq_cluster.rabbitmq_host}:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_select',
                     rabbitmq_commit_on_select = 1,
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_row_delimiter = '\\n',
                     rabbitmq_handle_error_mode = 'stream';


        CREATE TABLE {db}.errors (error Nullable(String), broken_message Nullable(String))
             ENGINE = MergeTree()
             ORDER BY tuple();

        CREATE MATERIALIZED VIEW {db}.errors_view TO {db}.errors AS
                SELECT _error as error, _raw_message as broken_message FROM {db}.rabbit where not isNull(_error);

        CREATE TABLE {db}.data (key UInt64, value UInt64)
             ENGINE = MergeTree()
             ORDER BY key;

        CREATE MATERIALIZED VIEW {db}.view TO {db}.data AS
                SELECT key, value FROM {db}.rabbit;
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    messages = []
    num_rows = 50
    for i in range(num_rows):
        if i % 2 == 0:
            messages.append(json.dumps({"key": i, "value": i}))
        else:
            messages.append("Broken message " + str(i))

    for message in messages:
        channel.basic_publish(exchange=f"{unique}_select", routing_key="", body=message)

    connection.close()
    # The order of messages in select * from {db}.rabbitmq is not guaranteed, so sleep to collect everything in one select
    time.sleep(1)

    check_expected_result_polling(num_rows, f"SELECT count() FROM {db}.data")

    result = instance.query(f"SELECT * FROM {db}.data ORDER by key")
    expected = "0\t0\n" * (num_rows // 2)
    for i in range(num_rows):
        if i % 2 == 0:
            expected += str(i) + "\t" + str(i) + "\n"

    assert result == expected

    check_expected_result_polling(num_rows / 2, f"SELECT count() FROM {db}.errors")

    broken_messages = instance.query(
        f"SELECT broken_message FROM {db}.errors order by broken_message"
    )
    expected = []
    for i in range(num_rows):
        if i % 2 != 0:
            expected.append("Broken message " + str(i) + "\n")

    expected = "".join(sorted(expected))
    assert broken_messages == expected


def test_rabbitmq_handle_error_mode_stream_enum_type_default(rabbitmq_cluster, db, unique):
    # The row of a message that fails to parse gets the type default: the smallest element of an Enum without 0.
    instance.query(
        f"""
        CREATE TABLE {db}.rabbit (key UInt64, e Enum8('a' = 1, 'b' = 2))
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{rabbitmq_cluster.rabbitmq_host}:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_enum',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_row_delimiter = '\\n',
                     rabbitmq_handle_error_mode = 'stream';

        CREATE TABLE {db}.data (key UInt64, e Enum8('a' = 1, 'b' = 2), failed UInt8)
             ENGINE = MergeTree()
             ORDER BY key;

        CREATE MATERIALIZED VIEW {db}.view TO {db}.data AS
                SELECT key, e, isNotNull(_error) AS failed FROM {db}.rabbit;
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    for message in [json.dumps({"key": 1, "e": "b"}), "not json"]:
        channel.basic_publish(exchange=f"{unique}_enum", routing_key="", body=message)
    connection.close()

    check_expected_result_polling(2, f"SELECT count() FROM {db}.data")
    assert instance.query(f"SELECT key, e, failed FROM {db}.data ORDER BY key") == "0\ta\t1\n1\tb\t0\n"


def test_attach_broken_table(rabbitmq_cluster, db, unique):
    table_name = f"rabbit_queue_{uuid.uuid4().hex}"
    instance.query(
        f"""
        DROP TABLE IF EXISTS {table_name};
        ATTACH TABLE {table_name} UUID '{uuid.uuid4()}' (`payload` String) ENGINE = RabbitMQ SETTINGS rabbitmq_host_port = 'nonexisting:5671', rabbitmq_format = 'JSONEachRow', rabbitmq_username = 'test', rabbitmq_password = 'test'
        """
    )

    error = instance.query_and_get_error(f"SELECT * FROM {table_name}")
    assert "CANNOT_CONNECT_RABBITMQ" in error
    error = instance.query_and_get_error(f"INSERT INTO {table_name} VALUES ('test')")
    assert "CANNOT_CONNECT_RABBITMQ" in error


def test_rabbitmq_setup_retry_after_failure_on_second_queue(rabbitmq_cluster, db, unique):
    # A table attached while its second queue cannot be declared retries the setup. Each attempt declared the first
    # queue and added it to the list of queues again, so the table subscribed to it and deleted it on DROP TABLE once
    # per failed attempt.
    queues = [f"1_{db}_rabbitmq", f"2_{db}_rabbitmq"]
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    for queue in queues:
        channel.queue_delete(queue=queue)  # Left over from an earlier run under the same name.
    # The table declares its queues without arguments, so its setup fails on this one.
    channel.queue_declare(queue=queues[1], durable=True, arguments={"x-max-length": 5})

    # Counted before the table starts: the log keeps the lines of earlier runs under the same name.
    deleted = [f"StorageRabbitMQ ({db}.rabbitmq): Successfully deleted queue {queue}," for queue in queues]
    deleted_before = [int(instance.count_in_log(pattern)) for pattern in deleted]

    # Unlike CREATE, ATTACH keeps a table whose setup failed, and the setup is retried every 500 ms.
    instance.query(
        f"""
        ATTACH TABLE {db}.rabbitmq UUID '{uuid.uuid4()}' (key UInt64) ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_num_queues = 2,
                     rabbitmq_flush_interval_ms = 500;
        """
    )
    assert "CANNOT_CONNECT_RABBITMQ" in instance.query_and_get_error(f"SELECT * FROM {db}.rabbitmq")
    instance.query(
        f"""
        CREATE TABLE {db}.view (key UInt64) ENGINE = MergeTree ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS SELECT key FROM {db}.rabbitmq;
        """
    )
    channel.queue_delete(queue=queues[1])

    def consumer_count(queue):
        # A passive declare of a missing queue closes the channel, so use a new one.
        probe = connection.channel()
        try:
            count = probe.queue_declare(queue=queue, passive=True).method.consumer_count
        except pika.exceptions.ChannelClosedByBroker:
            return 0
        probe.close()
        return count

    # The consumer subscribes to the queues in the order of the list, so to the first one before the second one.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while consumer_count(queues[1]) == 0:
        assert time.monotonic() < deadline, "the table did not subscribe to the second queue"
        time.sleep(0.1)
    assert [consumer_count(queue) for queue in queues] == [1, 1]

    for i in range(10):
        channel.basic_publish(
            exchange=unique,
            routing_key="",
            body=json.dumps({"key": i}),
            properties=pika.BasicProperties(message_id=str(i)),
        )
    check_expected_result_polling(10, f"SELECT count() FROM {db}.view")

    instance.query(f"DROP TABLE {db}.rabbitmq SYNC")
    # The queues are deleted in the order of the list, so the first one is done once the second one is.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while int(instance.count_in_log(deleted[1])) == deleted_before[1]:
        assert time.monotonic() < deadline, "DROP TABLE did not delete the second queue"
        time.sleep(0.1)
    assert [int(instance.count_in_log(p)) - b for p, b in zip(deleted, deleted_before)] == [1, 1]
    connection.close()


def test_rabbitmq_drop_after_setup_retry_fails_on_replaced_queue(rabbitmq_cluster, db, unique):
    # A retry of the setup that fails earlier than the first attempt must not forget the queues that the first attempt
    # declared, or DROP TABLE leaves them bound to the exchange. The queue that replaced the first one with other
    # arguments is not the table's queue, so DROP TABLE must keep it.
    queues = [f"{i}_{db}_rabbitmq" for i in (1, 2, 3)]
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    for queue in queues:
        channel.queue_delete(queue=queue)  # Left over from an earlier run under the same name.
    # The table declares its queues without arguments, so its setup fails on this one.
    channel.queue_declare(queue=queues[2], durable=True, arguments={"x-max-length": 5})

    def queue_exists(queue):
        # A passive declare of a missing queue closes the channel, so use a new one.
        probe = connection.channel()
        try:
            probe.queue_declare(queue=queue, passive=True)
        except pika.exceptions.ChannelClosedByBroker:
            return False
        probe.close()
        return True

    # Unlike CREATE, ATTACH keeps a table whose setup failed, and the setup is retried every 500 ms.
    instance.query(
        f"""
        ATTACH TABLE {db}.rabbitmq UUID '{uuid.uuid4()}' (key UInt64) ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_num_queues = 3;
        """
    )
    # The attempt in ATTACH declared the first two queues and failed on the third one.
    assert "CANNOT_CONNECT_RABBITMQ" in instance.query_and_get_error(f"SELECT * FROM {db}.rabbitmq")
    assert [queue_exists(queue) for queue in queues] == [True, True, True]

    # Replace the first queue with one that the table cannot declare, so the retries fail on it.
    refused = f"for queue .{queues[0]}. in vhost"
    refused_before = int(instance.count_in_log(refused))
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while True:
        channel.queue_delete(queue=queues[0])
        try:
            channel.queue_declare(queue=queues[0], durable=True, arguments={"x-max-length": 6})
            break
        except pika.exceptions.ChannelClosedByBroker as e:
            # A retry declared the queue again between the two calls.
            assert e.reply_code == 406 and time.monotonic() < deadline, f"the first queue was not replaced: {e}"
            channel = connection.channel()
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while int(instance.count_in_log(refused)) == refused_before:
        assert time.monotonic() < deadline, "the setup was not retried after the first queue was replaced"
        time.sleep(0.1)

    instance.query(f"DROP TABLE {db}.rabbitmq SYNC")
    assert [queue_exists(queue) for queue in queues] == [True, False, True]
    for queue in (queues[0], queues[2]):
        channel.queue_delete(queue=queue)
    connection.close()


def test_rabbitmq_drop_after_setup_retry_refused_access_to_queue(rabbitmq_cluster, db, unique):
    # A retry of the setup that the broker refuses a queue for a reason other than conflicting arguments, here a missing
    # permission, must keep that queue for DROP TABLE: it is still the queue that an earlier attempt declared.
    # A dedicated vhost isolates the permission changes.
    api = f"http://{rabbitmq_cluster.rabbitmq_ip}:{rabbitmq_cluster.rabbitmq_management_port}/api"
    auth = ("root", "clickhouse")
    queues = [f"{i}_{db}_rabbitmq" for i in (1, 2)]

    def management(method, path, **kwargs):
        requests.request(method, f"{api}/{path}", auth=auth, timeout=30, **kwargs).raise_for_status()

    def allow_configure(regex):
        management("PUT", f"permissions/{unique}/root", json={"configure": regex, "write": ".*", "read": ".*"})

    def queue_exists(queue):
        return requests.get(f"{api}/queues/{unique}/{queue}", auth=auth, timeout=30).status_code == 200

    def wait_for_refusal(resource, description):
        pattern = f"access to {resource} in vhost"
        count = int(instance.count_in_log(pattern))
        deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
        while int(instance.count_in_log(pattern)) == count:
            assert time.monotonic() < deadline, description
            time.sleep(0.1)

    management("PUT", f"vhosts/{unique}")
    try:
        allow_configure(".*")
        # The table declares its queues without arguments, so its setup fails on the second one.
        management("PUT", f"queues/{unique}/{queues[1]}", json={"durable": True, "arguments": {"x-max-length": 5}})
        # Unlike CREATE, ATTACH keeps a table whose setup failed, and the setup is retried every 500 ms.
        instance.query(
            f"""
            ATTACH TABLE {db}.rabbitmq UUID '{uuid.uuid4()}' (key UInt64) ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_vhost = '{unique}',
                         rabbitmq_exchange_name = '{unique}',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_num_queues = 2;
            """
        )
        assert "CANNOT_CONNECT_RABBITMQ" in instance.query_and_get_error(f"SELECT * FROM {db}.rabbitmq")
        assert [queue_exists(queue) for queue in queues] == [True, True]

        # The exchanges are named after the exchange of the table, the queues start with a number.
        allow_configure(f"^{unique}")
        wait_for_refusal(f"queue .{queues[0]}.", "the retries were not refused the first queue")
        # The attempts run one after another, so once one is refused the exchange, none declares the first queue again.
        allow_configure("")
        wait_for_refusal(f"exchange .{unique}.", "the retries were not refused the exchange")
        # DROP TABLE can delete the queues, while the retries are still refused the exchange before they reach a queue.
        allow_configure("^[0-9]+_")

        instance.query(f"DROP TABLE {db}.rabbitmq SYNC")
        assert [queue_exists(queue) for queue in queues] == [False, True]
    finally:
        requests.delete(f"{api}/vhosts/{unique}", auth=auth, timeout=30)


def test_rabbitmq_nack_failed_insert(rabbitmq_cluster, db, unique):
    table_name = f"nack_failed_insert_{uuid.uuid4().hex}"
    exchange = f"{table_name}_exchange"

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    deadl_exchange = f"{unique}_deadl"
    channel.exchange_declare(exchange=deadl_exchange)

    result = channel.queue_declare(queue=f"{unique}_deadq")
    queue_name = result.method.queue
    channel.queue_bind(exchange=deadl_exchange, routing_key="", queue=queue_name)

    instance.query(
        f"""
        CREATE TABLE {db}.{table_name} (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{rabbitmq_cluster.rabbitmq_host}:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_exchange_name = '{exchange}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_settings_list='x-dead-letter-exchange={deadl_exchange}';

        DROP TABLE IF EXISTS {db}.view;
        CREATE TABLE {db}.view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;

        DROP TABLE IF EXISTS {db}.consumer;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT intDiv(key, if(key < 25, 0, 1)) as key, value FROM {db}.{table_name};
        """
    )

    num_rows = 25
    log_anchor = instance.count_log_lines()
    for i in range(num_rows):
        message = json.dumps({"key": i, "value": i}) + "\n"
        channel.basic_publish(exchange=exchange, routing_key="", body=message)

    instance.wait_for_log_line(
        "Failed to push to views. Error: Code: 153. DB::Exception: Division by zero",
        look_behind_lines=f"+{log_anchor}",
    )

    count = [0]

    def on_consume(channel, method, properties, body):
        data = json.loads(body)
        message = json.dumps({"key": data["key"] + 100, "value": data["value"]}) + "\n"
        channel.basic_publish(exchange=exchange, routing_key="", body=message)
        count[0] += 1
        if count[0] == num_rows:
            channel.stop_consuming()

    channel.basic_consume(queue_name, on_consume)
    channel.start_consuming()

    check_expected_result_polling(num_rows, f"SELECT count() FROM {db}.view")

    instance.query(
        f"""
        DROP TABLE {db}.consumer;
        DROP TABLE {db}.view;
        DROP TABLE {db}.{table_name};
    """
    )
    connection.close()


def view_test(expected_num_messages, _exchange_name, db):
    result = instance.query(f"SELECT COUNT(1) FROM {db}.errors")

    assert int(result) == expected_num_messages


def dead_letter_queue_test(expected_num_messages, exchange_name, _db):
    result = instance.query("SELECT * FROM system.dead_letter_queue FORMAT Vertical")

    logging.debug(f"system.dead_letter_queue content is {result}")

    rows = int(
        instance.query(
            f"SELECT count() FROM system.dead_letter_queue WHERE rabbitmq_exchange_name = '{exchange_name}'"
        )
    )
    assert rows == expected_num_messages


def rabbitmq_reject_broken_messages(
    rabbitmq_cluster, db, unique, handle_error_mode, additional_dml, check_method, broken_messages_rejected
):
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    deadletter_exchange = f"{unique}_deadletter_exchange_{handle_error_mode}"
    deadletter_queue = f"{unique}_deadletter_queue_{handle_error_mode}"
    channel.exchange_declare(exchange=deadletter_exchange)

    exchange = f"{unique}_select_{handle_error_mode}_{int(time.time())}"

    result = channel.queue_declare(queue=deadletter_queue)
    channel.queue_bind(
        exchange=deadletter_exchange, routing_key="", queue=deadletter_queue
    )

    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.rabbitmq;
        DROP TABLE IF EXISTS {db}.view;
        DROP TABLE IF EXISTS {db}.data;
        DROP TABLE IF EXISTS {db}.errors;
        DROP TABLE IF EXISTS {db}.errors_view;

        CREATE TABLE {db}.rabbit (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{rabbitmq_cluster.rabbitmq_host}:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{exchange}',
                     rabbitmq_commit_on_select = 1,
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_row_delimiter = '\\n',
                     rabbitmq_handle_error_mode = '{handle_error_mode}',
                     rabbitmq_queue_settings_list='x-dead-letter-exchange={deadletter_exchange}';


        CREATE TABLE {db}.errors (error Nullable(String), broken_message Nullable(String))
             ENGINE = MergeTree()
             ORDER BY tuple();

        CREATE TABLE {db}.data (key UInt64, value UInt64)
             ENGINE = MergeTree()
             ORDER BY key;

        CREATE MATERIALIZED VIEW {db}.view TO {db}.data AS
                SELECT key, value FROM {db}.rabbit;

        {additional_dml};

        """
    )

    messages = []
    num_rows = 50
    num_good_messages = 0

    for i in range(num_rows):
        if (i+1) % 2 == 0:   # let's finish on good message to not miss the latest one
            messages.append(json.dumps({"key": i, "value": i}))
            num_good_messages += 1
        else:
            messages.append("Broken message " + str(i))

    for message in messages:
        channel.basic_publish(exchange=exchange, routing_key="", body=message)

    time.sleep(1)

    expected_num_rows = num_good_messages if broken_messages_rejected else num_rows

    check_expected_result_polling(expected_num_rows, f"SELECT count() FROM {db}.data")

    dead_letters = []
    num_bad_messages = num_rows - num_good_messages

    def on_dead_letter(channel, method, properties, body):
        dead_letters.append(body)
        if len(dead_letters) == num_bad_messages:
            channel.stop_consuming()

    channel.basic_consume(deadletter_queue, on_dead_letter)
    channel.start_consuming()

    assert len(dead_letters) == num_bad_messages

    i = 0
    for letter in dead_letters:
        assert f"Broken message {i}" in str(letter)
        i += 2

    result = instance.query(f"SELECT * FROM {db}.errors FORMAT Vertical")
    logging.debug(f"{db}.errors contains {result}")

    check_method(len(dead_letters), exchange, db)

    connection.close()


def test_rabbitmq_reject_broken_messages_stream(rabbitmq_cluster, db, unique):
    rabbitmq_reject_broken_messages(
        rabbitmq_cluster,
        db,
        unique,
        "stream",
        f"CREATE MATERIALIZED VIEW {db}.errors_view TO {db}.errors AS SELECT _error as error, _raw_message as broken_message FROM {db}.rabbit where not isNull(_error)",
        view_test,
        broken_messages_rejected = False,
    )


def test_rabbitmq_reject_broken_messages_dead_letter_queue(rabbitmq_cluster, db, unique):
    rabbitmq_reject_broken_messages(
        rabbitmq_cluster,
        db,
        unique,
        "dead_letter_queue",
        "",
        dead_letter_queue_test,
        broken_messages_rejected = True,
    )


def test_rabbitmq_json_type(rabbitmq_cluster, db, unique):
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (data JSON)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_json_type',
                     rabbitmq_format = 'JSONAsObject',
                     rabbitmq_commit_on_select = 1,
                     rabbitmq_flush_interval_ms=1000,
                     rabbitmq_max_block_size=100,
                     rabbitmq_queue_base = '{unique}_json_type',
                     rabbitmq_row_delimiter = '\\n';
        CREATE TABLE {db}.view (a Int64)
            ENGINE = MergeTree()
            ORDER BY a;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT data.a::Int64 as a FROM {db}.rabbitmq;
        """
    )

    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    messages = [
        '{"a" : 1}',
        '{"a" : 2}',
    ]

    for message in messages:
        channel.basic_publish(exchange=f"{unique}_json_type", routing_key="", body=message)
    connection.close()

    while int(instance.query(f"SELECT count() FROM {db}.view")) < 2:
        time.sleep(1)

    result = instance.query(f"SELECT * FROM {db}.view ORDER BY a;")

    expected = """\
1
2
"""

    assert TSV(result) == TSV(expected)

    instance.query(
        f"""
        DROP TABLE {db}.view;
        DROP TABLE {db}.consumer;
        DROP TABLE {db}.rabbitmq;
    """
    )


def test_hiding_credentials(rabbitmq_cluster, db, unique):
    table_name = "test_hiding_credentials"
    exchange = f"{unique}_{table_name}"
    instance.query(
        f"""
        DROP TABLE IF EXISTS {db}.{table_name};
        CREATE TABLE {db}.{table_name} (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{rabbitmq_cluster.rabbitmq_host}:{cluster.rabbitmq_port}',
                     rabbitmq_exchange_name = '{exchange}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_username = 'clickhouse',
                     rabbitmq_password = 'rabbitmq',
                     rabbitmq_address = 'amqp://root:clickhouse@rabbitmq1:5672/';
        """
    )

    instance.query("SYSTEM FLUSH LOGS")
    message = instance.query(f"SELECT message FROM system.text_log WHERE message ILIKE '%CREATE TABLE {db}.{table_name}%'")
    assert "rabbitmq_password = \\'[HIDDEN]\\'" in  message
    assert "rabbitmq_address = \\'[HIDDEN]\\'" in  message


def test_rabbitmq_default_mode_nack_on_parse_error(rabbitmq_cluster, db, unique):
    """When rabbitmq_handle_error_mode = 'default' and a message fails to parse,
    the message must be properly nack'd (not left permanently unacked).
    Regression test for https://github.com/ClickHouse/ClickHouse/issues/73541
    """
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    deadletter_exchange = f"{unique}_dlx"
    deadletter_queue = f"{unique}_dlq"
    channel.exchange_declare(exchange=deadletter_exchange)
    channel.queue_declare(queue=deadletter_queue)
    channel.queue_bind(exchange=deadletter_exchange, routing_key="", queue=deadletter_queue)

    exchange = f"{unique}_exchange"

    instance.query(
        f"""
        CREATE TABLE {db}.rabbit (key UInt64, value UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = '{rabbitmq_cluster.rabbitmq_host}:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{exchange}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_flush_interval_ms = 1000,
                     rabbitmq_queue_settings_list = 'x-dead-letter-exchange={deadletter_exchange}';

        CREATE TABLE {db}.data (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;

        CREATE MATERIALIZED VIEW {db}.view TO {db}.data AS
            SELECT key, value FROM {db}.rabbit;
        """
    )

    num_bad = 10
    for i in range(num_bad):
        # String value for a UInt64 column triggers a parse error in DEFAULT mode
        channel.basic_publish(
            exchange=exchange, routing_key="",
            body=json.dumps({"key": f"not_a_number_{i}", "value": i}),
        )

    # Wait for the error to appear in logs, proving the messages were consumed
    instance.wait_for_log_line("Failed to push to views.*Cannot parse input")

    # Bad messages must arrive in the dead-letter queue (proving they were nack'd)
    dead_letters = []

    def on_dead_letter(ch, method, properties, body):
        dead_letters.append(body)
        if len(dead_letters) == num_bad:
            ch.stop_consuming()

    channel.basic_consume(deadletter_queue, on_dead_letter, auto_ack=True)
    min_expected = 2
    deadline = time.monotonic() + 30
    while len(dead_letters) < min_expected and time.monotonic() < deadline:
        connection.process_data_events(time_limit=1)

    # Requiring more than one dead letter is what makes this test catch a wedged
    # channel: a single nack can go out even when no further frame ever will, so
    # the second dead letter is the one that proves the channel still transmits.
    assert len(dead_letters) >= min_expected, (
        f"Only {len(dead_letters)} dead-lettered messages received within 30 seconds, "
        f"expected at least {min_expected}. Messages were likely left permanently "
        "unacked instead of being nack'd, or the consumer channel stopped transmitting."
    )

    # Now publish good messages and verify they are consumed
    num_good = 10
    for i in range(num_good):
        channel.basic_publish(
            exchange=exchange, routing_key="",
            body=json.dumps({"key": i, "value": i}),
        )

    check_expected_result_polling(num_good, f"SELECT count() FROM {db}.data")

    channel.queue_delete(deadletter_queue)
    channel.exchange_delete(deadletter_exchange)
    connection.close()


@pytest.mark.parametrize(
    "setting_name",
    ["message_queue_disable_insertion", "disable_insertion_and_mutation"],
)
def test_disable_message_queue_insertion(rabbitmq_cluster, db, unique, setting_name):
    assert (
        "false"
        == instance.query(f"SELECT getServerSetting('{setting_name}')").strip()
    )

    try:
        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            f"<{setting_name}>0</{setting_name}>",
            f"<{setting_name}>1</{setting_name}>",
        )
        instance.restart_clickhouse()

        assert (
            "true"
            == instance.query(f"SELECT getServerSetting('{setting_name}')").strip()
        )

        # Create RabbitMQ table, destination table, and MV
        exchange = f"{unique}_disable_insertion"
        instance.query(
            f"""
            CREATE TABLE {db}.rabbitmq (key UInt64, value UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_exchange_name = '{exchange}',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_flush_interval_ms = 1000,
                         rabbitmq_queue_base = '{exchange}',
                         rabbitmq_queue_consume = 1;
            CREATE TABLE {db}.view (key UInt64, value UInt64)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
                SELECT * FROM {db}.rabbitmq;
        """
        )

        # Disabled streaming storages must remain registered so they can be renamed.
        instance.query(f"RENAME TABLE {db}.rabbitmq TO {db}.rabbitmq_renamed")
        instance.query(f"RENAME TABLE {db}.rabbitmq_renamed TO {db}.rabbitmq")

        # Produce messages while insertion is disabled
        credentials = pika.PlainCredentials("root", "clickhouse")
        parameters = pika.ConnectionParameters(
            rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
        )
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        channel.exchange_declare(exchange=exchange, exchange_type="fanout", durable=True)
        channel.queue_declare(queue=exchange, durable=True)
        channel.queue_bind(exchange=exchange, queue=exchange)

        error_patterns = [
            "Insert queries are prohibited",
            "Message queue insertion is disabled",
            "Error while streaming to views",
            "Failed to process data",
        ]
        error_counts = {
            pattern: int(instance.count_in_log(pattern)) for pattern in error_patterns
        }

        for i in range(10):
            channel.basic_publish(
                exchange=exchange, routing_key="",
                body=json.dumps({"key": i, "value": i}),
            )

        # Wait — no rows should appear
        time.sleep(10)
        assert 0 == int(instance.query(f"SELECT count() FROM {db}.view"))
        queue_state = channel.queue_declare(queue=exchange, passive=True).method
        assert 10 == queue_state.message_count
        assert 0 == queue_state.consumer_count

        for pattern, count in error_counts.items():
            assert count == int(instance.count_in_log(pattern))

        # Direct INSERT INTO the RabbitMQ table (producer write) must still work
        instance.query(
            f"INSERT INTO {db}.rabbitmq FORMAT JSONEachRow"
            ' {"key": 999, "value": 999}'
        )

        # Re-enable insertion
        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            f"<{setting_name}>1</{setting_name}>",
            f"<{setting_name}>0</{setting_name}>",
        )
        instance.restart_clickhouse()

        assert (
            "false"
            == instance.query(f"SELECT getServerSetting('{setting_name}')").strip()
        )

        # Rows should flow through now (10 original + 1 from direct INSERT)
        check_expected_result_polling(11, f"SELECT count() FROM {db}.view")

        connection.close()
    finally:
        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            f"<{setting_name}>1</{setting_name}>",
            f"<{setting_name}>0</{setting_name}>",
        )
        instance.restart_clickhouse()


def test_rabbitmq_reconnect_drops_stale_deliveries(rabbitmq_cluster, db, unique):
    # After a reconnect the consumer gets new channels, but deliveries of the old ones stayed queued. They were inserted
    # and, never acked, redelivered and inserted again. A block mixing both channels also acked an old delivery tag on
    # the new channel: if the broker does not know the tag, it closes the channel and redelivers its whole window;
    # otherwise it acks messages that were not inserted yet.
    block_size = 100
    messages_num = 10000
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}',
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_max_block_size = {block_size},
                     rabbitmq_flush_interval_ms = 1000;
        CREATE TABLE {db}.view (key UInt64) ENGINE = MergeTree ORDER BY key;
        """
    )

    def rabbitmqctl(*args, **kwargs):
        return rabbitmq_cluster.exec_in_container(
            rabbitmq_cluster.rabbitmq_docker_id,
            ["env", f"RABBITMQ_ERLANG_COOKIE={rabbitmq_cluster.rabbitmq_cookie}", "rabbitmqctl", *args],
            **kwargs,
        )

    def view_rows():
        return int(instance.query(f"SELECT count() FROM {db}.view"))

    credentials = pika.PlainCredentials("root", "clickhouse")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    )
    channel = connection.channel()
    channel.confirm_delivery()
    for i in range(messages_num):
        channel.basic_publish(exchange=unique, routing_key="", body=json.dumps({"key": i}))
    connection.close()

    # The consumer subscribes once a view is attached and then gets the whole backlog at once. A block of 100 rows takes
    # 0.2 s, so most of the backlog is still queued in the consumer when the connection drops.
    instance.query(
        f"CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS "
        f"SELECT key FROM {db}.rabbitmq WHERE sleepEachRow(0.002) = 0"
    )
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while view_rows() < 5 * block_size:
        assert time.monotonic() < deadline, "consumption did not start"
        time.sleep(0.1)
    # Through the management API: a new rabbitmqctl process occasionally never returns.
    requests.delete(
        f"http://{rabbitmq_cluster.rabbitmq_ip}:{rabbitmq_cluster.rabbitmq_management_port}/api/connections/username/root",
        auth=("root", "clickhouse"),
        headers={"X-Reason": "test"},
        timeout=30,
    ).raise_for_status()
    assert view_rows() < messages_num // 2, "the backlog was consumed before the connection dropped"
    instance.wait_for_log_line(f"\\({db}.rabbitmq\\): Connection restored")

    # Done once the broker holds nothing for the queue and nothing more is inserted.
    abandoned_calls = 0

    def queue_drained():
        nonlocal abandoned_calls
        # A rabbitmqctl call occasionally never returns, so give up on it and ask again.
        try:
            out = rabbitmqctl("-q", "list_queues", "name", "messages_ready", "messages_unacknowledged", timeout=30)
        except Exception as e:
            if not isinstance(e.__cause__, subprocess.TimeoutExpired):
                raise
            abandoned_calls += 1
            logging.warning("rabbitmqctl list_queues did not return within 30 s, asking again")
            return False
        queues = [line.split() for line in out.splitlines() if unique in line]
        return bool(queues) and all(q[1] == "0" and q[2] == "0" for q in queues)

    deadline = time.monotonic() + 3 * DEFAULT_TIMEOUT_SEC
    last_count, stable_since = -1, time.monotonic()
    while not (time.monotonic() - stable_since >= 3 and queue_drained()):
        current = view_rows()
        assert time.monotonic() < deadline, f"consumption did not finish, {current} rows, {abandoned_calls} rabbitmqctl calls timed out"
        if current != last_count:
            last_count, stable_since = current, time.monotonic()
        time.sleep(0.5)

    assert int(instance.query(f"SELECT uniqExact(key) FROM {db}.view")) == messages_num
    bad_acks = instance.exec_in_container(
        ["bash", "-c", f"grep -c '({db}.rabbitmq).*unknown delivery tag' /var/log/clickhouse-server/clickhouse-server.log || true"]
    ).strip()
    duplicates = view_rows() - messages_num
    logging.info(f"{duplicates} duplicates after the reconnect")
    assert bad_acks == "0", f"{bad_acks} acks with a delivery tag of a replaced channel"
    # With one consumer, only the block in flight when the connection dropped comes back legitimately. If the connection
    # drops while that block is being acked, the next cycle may read one more block from the old channel before it
    # notices, hence at most two blocks. Replaying the queued deliveries duplicates most of the backlog.
    assert duplicates <= 2 * block_size, f"{duplicates} duplicates"


def test_rabbitmq_read_consumers_in_parallel(rabbitmq_cluster, unique):
    # With parallel_view_processing=0 the sources of several consumers ran one after another on one thread. They share
    # the flush deadline of a cycle, so once the first source had used it the others returned after one message each,
    # and their messages waited many cycles. Measured from publish to insert (squashing would hide it in part counts).
    node = serial_views_instance
    node.query(
        f"""
        DROP DATABASE IF EXISTS {unique} SYNC;
        CREATE DATABASE {unique};
        CREATE TABLE {unique}.rabbitmq (key UInt64, sent Float64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}',
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_num_consumers = 4,
                     rabbitmq_num_queues = 1,
                     rabbitmq_flush_interval_ms = 1000;
        CREATE TABLE {unique}.view (key UInt64, delay Float64) ENGINE = MergeTree ORDER BY key;
        CREATE MATERIALIZED VIEW {unique}.consumer TO {unique}.view AS
            SELECT key, toUnixTimestamp64Milli(now64(3)) / 1000 - sent AS delay FROM {unique}.rabbitmq;
        """
    )

    # A steady trickle for about 20 seconds: every consumer of the queue gets some messages in each cycle.
    messages_num = 2000
    credentials = pika.PlainCredentials("root", "clickhouse")
    connection = pika.BlockingConnection(pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials))
    # Publish only once all 4 consumers are subscribed (the queue is 1_<queue_base>). The table declares the queue
    # asynchronously after CREATE returns, and a passive declare of a missing queue closes the channel, so use a new one.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while True:
        probe = connection.channel()
        try:
            consumer_count = probe.queue_declare(queue=f"1_{unique}", passive=True).method.consumer_count
            probe.close()
        except pika.exceptions.ChannelClosedByBroker:
            consumer_count = 0
        if consumer_count >= 4:
            break
        assert time.monotonic() < deadline, "not all consumers subscribed"
        time.sleep(0.1)
    channel = connection.channel()
    channel.confirm_delivery()
    for i in range(messages_num):
        channel.basic_publish(exchange=unique, routing_key="", body=json.dumps({"key": i, "sent": time.time()}))
        time.sleep(0.01)
    connection.close()

    check_expected_result_polling(messages_num, f"SELECT uniqExact(key) FROM {unique}.view", instance=node)
    late, max_delay = node.query(f"SELECT countIf(delay > 5), round(max(delay), 1) FROM {unique}.view").split()
    node.query(f"DROP DATABASE {unique} SYNC")
    logging.info(f"{late} of {messages_num} messages inserted more than 5 s after publishing, max delay {max_delay} s")
    # Read in parallel, a message waits about one flush interval (1 s). Read one after another, about half of them
    # waited longer than 5 s.
    assert int(late) < messages_num // 20, f"{late} messages inserted more than 5 s after publishing (max {max_delay} s)"


def test_rabbitmq_backlog_larger_than_received_queue(rabbitmq_cluster, db, unique):
    # https://github.com/ClickHouse/ClickHouse/issues/54775: without basic.qos the broker pushed the whole backlog.
    # Once more than the internal queue of received messages (100000) was in flight, the event loop thread blocked in
    # the delivery callback while the streaming thread waited for that loop to stop: consumption and DROP hung forever.
    num_messages = 150000
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )

    # The whole backlog is queued before the table starts, so the result does not depend on the publish rate.
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.queue_delete(queue=unique)  # Left over from an earlier run under the same name.
    channel.queue_declare(queue=unique, durable=True)
    for i in range(num_messages):
        channel.basic_publish(exchange="", routing_key=unique, body=json.dumps({"key": i}))
    # A passive queue.declare is answered ahead of deliveries the queue process has not handled yet.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while channel.queue_declare(queue=unique, passive=True).method.message_count < num_messages and time.monotonic() < deadline:
        time.sleep(0.1)
    assert num_messages == channel.queue_declare(queue=unique, passive=True).method.message_count
    connection.close()

    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}',
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_max_block_size = 1000,
                     rabbitmq_flush_interval_ms = 1000;
        CREATE TABLE {db}.view (key UInt64) ENGINE = MergeTree ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS
            SELECT key FROM {db}.rabbitmq WHERE sleepEachRow(0.0002) = 0;
        """
    )

    try:
        check_expected_result_polling(num_messages, f"SELECT count() FROM {db}.view")
        assert num_messages == int(instance.query(f"SELECT uniqExact(key) FROM {db}.view"))
        instance.query(f"DROP TABLE {db}.rabbitmq SYNC", timeout=60)
    except BaseException:
        # With the bug the threads stay deadlocked and every DROP hangs, including the fixture's DROP DATABASE.
        # Kill the server and delete the backlog, so the reattached table can be dropped and the test FAILs cleanly.
        instance.stop_clickhouse(kill=True)
        connection = pika.BlockingConnection(parameters)
        connection.channel().queue_delete(queue=unique)
        connection.close()
        instance.start_clickhouse()
        raise


def test_rabbitmq_empty_messages_are_acked(rabbitmq_cluster, db, unique):
    # Messages without rows were never acked. With basic.qos each of them would hold a prefetch slot forever.
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.queue_delete(queue=unique)  # Left over from an earlier run under the same name.
    channel.queue_declare(queue=unique, durable=True)
    # Empty messages last: an ack of a later row (`multiple`) would cover them and hide the bug.
    for i in range(10):
        channel.basic_publish(exchange="", routing_key=unique, body=json.dumps({"key": i}))
    for _ in range(1000):
        channel.basic_publish(exchange="", routing_key=unique, body="")
    # Counted before the table starts: the log keeps the lines of earlier runs under the same name.
    acked = f"StorageRabbitMQ ({db}.rabbitmq).*deliveryTags up to 1010 on"
    before = int(instance.count_in_log(acked))

    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_queue_consume = 1,
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_flush_interval_ms = 1000;
        CREATE TABLE {db}.view (key UInt64) ENGINE = MergeTree ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS SELECT key FROM {db}.rabbitmq;
        """
    )
    check_expected_result_polling(10, f"SELECT count() FROM {db}.view")
    # The empty messages follow the rows on one channel (delivery tags 11 to 1010) and may be acked one flush interval
    # later. Without the fix that never happens, and the broker check below fails.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while int(instance.count_in_log(acked)) == before and time.monotonic() < deadline:
        time.sleep(0.5)
    instance.query(f"DROP TABLE {db}.rabbitmq SYNC", timeout=60)

    # The broker requeues unacked messages when it closes the consumer channel; only then is the ready count final.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while channel.queue_declare(queue=unique, passive=True).method.consumer_count and time.monotonic() < deadline:
        time.sleep(0.5)
    state = channel.queue_declare(queue=unique, passive=True).method
    assert (state.consumer_count, state.message_count) == (0, 0)
    channel.queue_delete(queue=unique)
    connection.close()


def test_rabbitmq_block_ends_when_prefetch_is_used_up(rabbitmq_cluster, db, unique):
    # The broker sends at most 65535 unacked messages to a consumer, so a block larger than that can never fill up:
    # it has to end once the prefetch window is read, not when the long flush interval expires.
    num_messages = 70000
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.queue_delete(queue=unique)  # Left over from an earlier run under the same name.
    channel.queue_declare(queue=unique, durable=True)
    for i in range(num_messages):
        channel.basic_publish(exchange="", routing_key=unique, body=json.dumps({"key": i}))
    connection.close()

    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_queue_consume = 1,
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_max_block_size = 200000,
                     rabbitmq_flush_interval_ms = 120000;
        CREATE TABLE {db}.view (key UInt64) ENGINE = MergeTree ORDER BY key;
        CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS SELECT key FROM {db}.rabbitmq;
        """
    )
    # Waiting for the flush interval would take 120 s per block.
    deadline = time.monotonic() + 60
    while int(instance.query(f"SELECT count() FROM {db}.view")) < 65535 and time.monotonic() < deadline:
        time.sleep(1)
    assert int(instance.query(f"SELECT count() FROM {db}.view")) >= 65535
    instance.query(f"DROP TABLE {db}.rabbitmq SYNC", timeout=60)

    connection = pika.BlockingConnection(parameters)
    connection.channel().queue_delete(queue=unique)
    connection.close()


def _rabbitmq_connection(rabbitmq_cluster):
    credentials = pika.PlainCredentials("root", "clickhouse")
    return pika.BlockingConnection(
        pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    )


def _prequeue(rabbitmq_cluster, queue, bodies):
    connection = _rabbitmq_connection(rabbitmq_cluster)
    channel = connection.channel()
    channel.queue_delete(queue=queue)  # Left over from an earlier run under the same name.
    channel.queue_declare(queue=queue, durable=True)
    for body in bodies:
        channel.basic_publish(exchange="", routing_key=queue, body=body)
    connection.close()


def _select_until(query, done, settings=None):
    # A direct SELECT returns at once while nothing is delivered yet; each one runs the event loop for a while.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        out, err = instance.query_and_get_answer_with_error(
            query, settings={"stream_like_engine_allow_direct_select": 1, **(settings or {})}
        )
        if done(out, err):
            return
        time.sleep(0.05)
    pytest.fail(f"{query} did not return the expected result in {DEFAULT_TIMEOUT_SEC} s")


def _attach_view_and_check(rabbitmq_cluster, db, queue, expected, query):
    instance.query(f"CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS SELECT key FROM {db}.rabbitmq")
    try:
        check_expected_result_polling(expected, query)
        instance.query(f"DROP TABLE {db}.rabbitmq SYNC", timeout=60)
    except BaseException:
        # Restart, so a table stuck in a block cannot affect the following tests.
        instance.stop_clickhouse(kill=True)
        instance.start_clickhouse()
        raise
    finally:
        connection = _rabbitmq_connection(rabbitmq_cluster)
        connection.channel().queue_delete(queue=queue)
        connection.close()


@pytest.mark.parametrize("commit_on_select", [0, 1], ids=["no_commit", "failed_select"])
def test_rabbitmq_view_acks_messages_a_select_left_unacked(rabbitmq_cluster, db, unique, commit_on_select):
    # A direct SELECT leaves the message it read unacked (rabbitmq_commit_on_select = 0, or it failed). That message
    # held one of the consumer's 65535 prefetch slots, so with rabbitmq_flush_interval_ms = 0 the view's block waited
    # forever for a full window. Two windows, so the view's ack after the first one has to reach the broker.
    num_messages = 2 * 65535
    # The first message parses only with input_format_json_read_bools_as_numbers (the default).
    bodies = [json.dumps({"key": True})] + [json.dumps({"key": i}) for i in range(1, num_messages)]
    _prequeue(rabbitmq_cluster, unique, bodies)
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_queue_consume = 1,
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_commit_on_select = {commit_on_select},
                     rabbitmq_max_block_size = 200000,
                     rabbitmq_flush_interval_ms = 0;
        CREATE TABLE {db}.view (key UInt64) ENGINE = MergeTree ORDER BY key;
        """
    )
    # A SELECT reads one message per consumer (one here), the first one.
    query = f"SELECT key FROM {db}.rabbitmq"
    if commit_on_select:
        # Fails while parsing, before the SELECT can ack.
        _select_until(query, lambda out, err: "INCORRECT_DATA" in err or "CANNOT_PARSE" in err,
                      {"input_format_json_read_bools_as_numbers": 0})
    else:
        _select_until(query, lambda out, err: out == "1\n")

    # The view acks the SELECT's message with its first block, without inserting it (as on master).
    _attach_view_and_check(rabbitmq_cluster, db, unique, num_messages - 1, f"SELECT count() FROM {db}.view")


def test_rabbitmq_view_acks_a_window_selects_left_unacked(rabbitmq_cluster, db, unique):
    # Direct SELECTs read a whole prefetch window without acking it (empty messages, then key 0). The broker then
    # delivered nothing more to that consumer, and a view attached later never got a message to ack.
    _prequeue(rabbitmq_cluster, unique, [""] * 65534 + [json.dumps({"key": i}) for i in range(2)])
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_queue_consume = 1,
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_flush_interval_ms = 500;
        CREATE TABLE {db}.view (key UInt64) ENGINE = MergeTree ORDER BY key;
        """
    )
    # Each SELECT continues where the previous one stopped; key 0 is the last message of the window.
    _select_until(f"SELECT key FROM {db}.rabbitmq", lambda out, err: out == "0\n")

    _attach_view_and_check(rabbitmq_cluster, db, unique, 1, f"SELECT countIf(key = 1) FROM {db}.view")


def test_rabbitmq_rejected_messages_do_not_use_up_the_prefetch_window(rabbitmq_cluster, db, unique):
    # A rejected message is settled. When rejections still counted as unacked, after 65535 of them the prefetch window
    # looked used up after every message, and each block ended after one row. The first message is good, so the first
    # commit acks it below the rejected ones, which must stay settled after that ack. Without a flush interval a block
    # ends only when the window is used up: two windows of messages are two blocks.
    num_messages = 2 * 65535
    bodies = [json.dumps({"key": 1})] + ["not json"] * (num_messages - 2) + [json.dumps({"key": 2})]
    _prequeue(rabbitmq_cluster, unique, bodies)
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_queue_consume = 1,
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_handle_error_mode = 'stream',
                     reject_unhandled_messages = 1,
                     rabbitmq_max_block_size = 200000,
                     rabbitmq_flush_interval_ms = 0;
        CREATE TABLE {db}.view (key UInt64) ENGINE = MergeTree ORDER BY key;
        """
    )
    _attach_view_and_check(rabbitmq_cluster, db, unique, num_messages, f"SELECT count() FROM {db}.view")
    instance.query("SYSTEM FLUSH LOGS")
    inserts = int(instance.query(
        f"SELECT count() FROM system.part_log WHERE database = '{db}' AND table = 'view' AND event_type = 'NewPart'"))
    assert inserts == 2, f"{inserts} inserts for {num_messages} messages"


def test_rabbitmq_empty_commit_does_not_ack_a_rejected_message(rabbitmq_cluster, db, unique):
    # A direct SELECT leaves the first message unacked, and the view rejects the second one, which does not parse. The next
    # commit without messages acknowledged the rejected one: the broker closed the channel and delivered the first message
    # again, into the view. It has to acknowledge the first one instead.
    _prequeue(rabbitmq_cluster, unique, [json.dumps({"key": 5}), "not json"])
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_queue_consume = 1,
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_handle_error_mode = 'stream',
                     reject_unhandled_messages = 1,
                     rabbitmq_flush_interval_ms = 500;
        CREATE TABLE {db}.view (key UInt64) ENGINE = MergeTree ORDER BY key;
        """
    )
    _select_until(f"SELECT key FROM {db}.rabbitmq", lambda out, err: out == "5\n")
    # Counted before the view starts: the log keeps the lines of earlier runs under the same name.
    acked = f"StorageRabbitMQ ({db}.rabbitmq).*deliveryTags up to 1 on"
    before = int(instance.count_in_log(acked))
    instance.query(f"CREATE MATERIALIZED VIEW {db}.consumer TO {db}.view AS SELECT key FROM {db}.rabbitmq")
    check_expected_result_polling(1, f"SELECT count() > 0 FROM {db}.view")
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while int(instance.count_in_log(acked)) == before and time.monotonic() < deadline:
        time.sleep(0.5)
    # Only the rejected message, inserted with the default key in `stream` mode.
    assert instance.query(f"SELECT groupArray(key) FROM {db}.view") == "[0]\n"
    instance.query(f"DROP TABLE {db}.rabbitmq SYNC", timeout=60)
    connection = _rabbitmq_connection(rabbitmq_cluster)
    channel = connection.channel()
    # The broker requeues unacked messages when it closes the consumer channel; only then is the ready count final.
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while channel.queue_declare(queue=unique, passive=True).method.consumer_count and time.monotonic() < deadline:
        time.sleep(0.5)
    assert channel.queue_declare(queue=unique, passive=True).method.message_count == 0
    channel.queue_delete(queue=unique)
    connection.close()


def test_rabbitmq_insert_fails_on_a_message_that_cannot_be_encoded(rabbitmq_cluster, db, unique):
    # A routing key longer than 255 bytes, and headers that do not fit into a frame, cannot be encoded: the INSERT must fail
    # at once with the argument error, instead of reconnecting in a loop or succeeding without publishing anything.
    credentials = pika.PlainCredentials("root", "clickhouse")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    )
    channel = connection.channel()
    channel.queue_declare(queue=unique, durable=True)

    long_routing_key = "k" * 256
    large_header = "h=" + "x" * 150000  # The broker negotiates frames of 128 KiB.
    instance.query(
        f"""
        CREATE TABLE {db}.long_key (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = 'amq.fanout',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_consume = 1,
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_routing_key_list = '{long_routing_key}';
        CREATE TABLE {db}.large_header (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = 'amq.headers',
                     rabbitmq_exchange_type = 'headers',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_consume = 1,
                     rabbitmq_queue_base = '{unique}',
                     rabbitmq_routing_key_list = '{large_header}';
        """
    )
    for table in ["long_key", "large_header"]:
        error = instance.query_and_get_error(f"INSERT INTO {db}.{table} VALUES (1)", timeout=60)
        assert "BAD_ARGUMENTS" in error, error

    assert channel.queue_declare(queue=unique, passive=True).method.message_count == 0
    channel.queue_delete(queue=unique)
    connection.close()


def test_rabbitmq_insert_into_missing_exchange(rabbitmq_cluster, db, unique):
    # With rabbitmq_queue_consume = 1 the table declares nothing, so `never_declared` has no exchange.
    # `deleted` declares its exchange at CREATE; it is deleted below.
    instance.query(
        f"""
        CREATE TABLE {db}.never_declared (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_never_declared',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_base = '{unique}_never_declared',
                     rabbitmq_queue_consume = 1;
        CREATE TABLE {db}.deleted (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{unique}_deleted',
                     rabbitmq_format = 'JSONEachRow';
        """
    )
    credentials = pika.PlainCredentials("root", "clickhouse")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    )
    connection.channel().exchange_delete(exchange=f"{unique}_deleted")
    connection.close()

    # The last INSERT has more messages than fit in the producer's queue.
    for table, source in [
        ("never_declared", "VALUES (1)"),
        ("deleted", "VALUES (1)"),
        ("deleted", "SELECT number FROM numbers(100000)"),
    ]:
        error = instance.query_and_get_error(f"INSERT INTO {db}.{table} {source}", timeout=30)
        assert f"no exchange '{unique}_{table}'" in error, error

    # The INSERT reports the error of its SELECT, not the failed publish of the rows produced before it.
    error = instance.query_and_get_error(
        f"INSERT INTO {db}.deleted SELECT throwIf(number = 1) FROM numbers(2) SETTINGS max_block_size = 1", timeout=30
    )
    assert "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" in error, error


@pytest.mark.parametrize("async_insert, rows", [(0, 1), (1, 1), (0, 100000)])
def test_rabbitmq_kill_insert(rabbitmq_cluster, db, unique, async_insert, rows):
    # The queue rejects every message, so the producer republishes until the query is killed.
    # 100000 messages do not fit in the producer's queue, so that INSERT is killed while it waits for room in it.
    exchange = f"{unique}_full_{async_insert}_{rows}"
    credentials = pika.PlainCredentials("root", "clickhouse")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    )
    # A queue left by an earlier run with other arguments would fail the declaration below.
    try:
        cleanup = connection.channel()
        cleanup.queue_delete(queue=exchange)
        cleanup.exchange_delete(exchange=exchange)
        cleanup.close()
    except pika.exceptions.ChannelClosedByBroker:
        pass
    channel = connection.channel()
    channel.exchange_declare(exchange=exchange, exchange_type="fanout")
    channel.queue_declare(queue=exchange, arguments={"x-max-length": 0, "x-overflow": "reject-publish"})
    channel.queue_bind(exchange=exchange, queue=exchange)
    instance.query(
        f"""
        CREATE TABLE {db}.rabbitmq (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{exchange}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_base = '{unique}_unused',
                     rabbitmq_queue_consume = 1;
        """
    )

    query_id = f"{unique}_{uuid.uuid4().hex}"
    source = "VALUES (1)" if rows == 1 else f"SELECT number FROM numbers({rows})"
    # An asynchronous insert is published by its flush, a query of its own.
    if async_insert:
        producing_query = f"query_kind = 'AsyncInsertFlush' AND query LIKE '%{db}.rabbitmq%'"
    else:
        producing_query = f"query_id = '{query_id}'"
    errors = []
    insert = threading.Thread(
        target=lambda: errors.append(
            instance.query_and_get_error(
                f"INSERT INTO {db}.rabbitmq {source}",
                query_id=query_id,
                settings={"async_insert": async_insert},
                timeout=120,
            )
        ),
        daemon=True,
    )
    insert.start()
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    # A KILL while the producer is still connecting ends the INSERT before it publishes anything.
    while instance.query(f"SELECT count() FROM system.processes WHERE {producing_query} AND written_rows > 0").strip() == "0":
        assert time.monotonic() < deadline, "the INSERT did not start publishing"
        time.sleep(0.1)
    instance.query(f"KILL QUERY WHERE {producing_query} SYNC", timeout=30)
    insert.join(timeout=30)
    assert errors and "QUERY_WAS_CANCELLED" in errors[0], errors

    channel.queue_delete(queue=exchange)
    channel.exchange_delete(exchange=exchange)
    connection.close()


def test_rabbitmq_insert_reconnects(rabbitmq_cluster, db, unique):
    # The queue holds one message and rejects the rest, so the INSERT is still publishing when the broker closes its
    # connection. A lost connection is restored, it does not fail the INSERT.
    suffix = uuid.uuid4().hex
    queue = f"{unique}_{suffix}"
    table = f"rabbitmq_{suffix}"
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.confirm_delivery()
    channel.exchange_declare(exchange=queue, exchange_type="fanout")
    channel.queue_declare(queue=queue, arguments={"x-max-length": 1, "x-overflow": "reject-publish"})
    channel.queue_bind(exchange=queue, queue=queue)
    channel.basic_publish(exchange=queue, routing_key="", body="filler")
    connection.close()
    instance.query(
        f"""
        CREATE TABLE {db}.{table} (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                     rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                     rabbitmq_exchange_name = '{queue}',
                     rabbitmq_format = 'JSONEachRow',
                     rabbitmq_queue_base = '{unique}_unused',
                     rabbitmq_queue_consume = 1;
        """
    )

    errors = []

    def insert():
        try:
            instance.query(f"INSERT INTO {db}.{table} VALUES (1)", settings={"async_insert": 0}, timeout=120)
        except Exception as e:
            errors.append(e)

    thread = threading.Thread(target=insert, daemon=True)
    thread.start()
    instance.wait_for_log_line(f"\\({db}.{table}\\): Producer's channel .* is ready")
    requests.delete(
        f"http://{rabbitmq_cluster.rabbitmq_ip}:{rabbitmq_cluster.rabbitmq_management_port}/api/connections/username/root",
        auth=("root", "clickhouse"),
        headers={"X-Reason": "test"},
        timeout=30,
    ).raise_for_status()
    instance.wait_for_log_line(f"\\({db}.{table}\\): Producer's channel .* error")

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.queue_purge(queue=queue)
    thread.join(timeout=60)
    assert not thread.is_alive() and not errors, errors
    method, _, body = channel.basic_get(queue=queue, auto_ack=True)
    assert method is not None and json.loads(body) == {"key": 1}, body

    channel.queue_delete(queue=queue)
    channel.exchange_delete(exchange=queue)
    connection.close()


def test_rabbitmq_insert_racing_drop(rabbitmq_cluster, db, unique):
    # The queue rejects every message, so the producer republishes until the table is shut down.
    # 100000 messages do not fit in the producer's queue together with the unconfirmed ones (at most 50000).
    exchange = f"{unique}_full"
    credentials = pika.PlainCredentials("root", "clickhouse")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(rabbitmq_cluster.rabbitmq_ip, rabbitmq_cluster.rabbitmq_port, "/", credentials)
    )
    channel = connection.channel()
    channel.exchange_declare(exchange=exchange, exchange_type="fanout")
    channel.queue_declare(queue=exchange, arguments={"x-max-length": 0, "x-overflow": "reject-publish"})
    channel.queue_bind(exchange=exchange, queue=exchange)

    def insert_and_shut_down(ddl, rows):
        table = f"{ddl.lower()}_{rows}"
        instance.query(f"""
            CREATE TABLE {db}.{table} (key UInt64)
                ENGINE = RabbitMQ
                SETTINGS rabbitmq_host_port = 'rabbitmq1:5672',
                         rabbitmq_username = 'root', rabbitmq_password = 'clickhouse',
                         rabbitmq_exchange_name = '{exchange}',
                         rabbitmq_format = 'JSONEachRow',
                         rabbitmq_queue_base = '{unique}_unused',
                         rabbitmq_queue_consume = 1;
            """)
        query_id = f"{unique}_{uuid.uuid4().hex}"
        errors = []
        insert = threading.Thread(
            target=lambda: errors.append(
                instance.query_and_get_error(
                    f"INSERT INTO {db}.{table} SELECT number FROM numbers({rows})", query_id=query_id, timeout=120
                )
            ),
            daemon=True,
        )
        insert.start()
        # Wait until the sink has rows, so the INSERT already holds the table.
        deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
        written_rows = f"SELECT sum(written_rows) FROM system.processes WHERE query_id = '{query_id}'"
        while instance.query(written_rows).strip() == "0":
            assert time.monotonic() < deadline, "the INSERT did not start"
            time.sleep(0.1)
        instance.query(f"{ddl} TABLE {db}.{table}")
        insert.join(timeout=30)
        assert errors and "Table is detached" in errors[0] and "(ABORTED)" in errors[0], (ddl, rows, errors)

    for ddl in ["DROP", "DETACH"]:
        for rows in [1, 100000]:
            insert_and_shut_down(ddl, rows)

    channel.queue_delete(queue=exchange)
    channel.exchange_delete(exchange=exchange)
    connection.close()


def test_rabbitmq_address_is_not_percent_decoded(rabbitmq_cluster, db, unique):
    # The user, the password and the vhost of `rabbitmq_address` reach the broker as written: `%41` is not `A`.
    user = f"{unique}%41"
    password = "100%zz%41"
    vhost = f"{unique}%41"
    api = f"http://{rabbitmq_cluster.rabbitmq_ip}:{rabbitmq_cluster.rabbitmq_management_port}/api"
    auth = ("root", "clickhouse")
    quoted_user = urllib.parse.quote(user, safe="")
    quoted_vhost = urllib.parse.quote(vhost, safe="")
    tables = ["rabbit_in", "rabbit_out"]
    try:
        requests.put(f"{api}/vhosts/{quoted_vhost}", auth=auth, timeout=30).raise_for_status()
        requests.put(
            f"{api}/users/{quoted_user}", auth=auth, json={"password": password, "tags": ""}, timeout=30
        ).raise_for_status()
        requests.put(
            f"{api}/permissions/{quoted_vhost}/{quoted_user}",
            auth=auth,
            json={"configure": ".*", "write": ".*", "read": ".*"},
            timeout=30,
        ).raise_for_status()

        for table in tables:
            instance.query(
                f"""
                CREATE TABLE {db}.{table} (val String) ENGINE = RabbitMQ
                    SETTINGS rabbitmq_exchange_name = '{unique}',
                             rabbitmq_format = 'CSV',
                             rabbitmq_num_consumers = 1,
                             rabbitmq_flush_interval_ms = 1000,
                             rabbitmq_address = 'amqp://{user}:{password}@rabbitmq1:5672/{vhost}'
                """
            )
        instance.query(f"INSERT INTO {db}.rabbit_out SELECT 'kek'")

        result = ""
        deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
        while time.monotonic() < deadline:
            result = instance.query(
                f"SELECT * FROM {db}.rabbit_in", settings={"stream_like_engine_allow_direct_select": 1}
            )
            if result.strip() == "kek":
                break
            time.sleep(1)
        assert result.strip() == "kek", result
    finally:
        for table in tables:
            instance.query(f"DROP TABLE IF EXISTS {db}.{table} SYNC")
        requests.delete(f"{api}/users/{quoted_user}", auth=auth, timeout=30)
        requests.delete(f"{api}/vhosts/{quoted_vhost}", auth=auth, timeout=30)
