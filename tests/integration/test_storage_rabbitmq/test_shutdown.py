import pytest
import datetime
import json
import logging
import time

import pika
import requests
from helpers.cluster import ClickHouseCluster
from . import poll_direct_select_result

cluster = ClickHouseCluster(__file__)

instance = cluster.add_instance(
    "instance",
    with_rabbitmq=True,
    stay_alive=True,
)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def get_last_event_time(logger_name, message):
    instance.query("SYSTEM FLUSH LOGS")
    ts = instance.query(
        f"""SELECT
                event_time_microseconds
            FROM merge(system, '^text_log')
            WHERE
                logger_name  = '{logger_name}' AND
                message = '{ message}'
            ORDER BY event_time_microseconds DESC
            LIMIT 1"""
    ).strip()
    logging.info(
        f"logger_name='{logger_name}', message='{message}', last_event_time='{ts}'"
    )
    return datetime.datetime.fromisoformat(ts)


@pytest.mark.skip(
    reason=(
        "Flaky in CI: shutdown ordering on the RabbitMQ event loop is not "
        "reliably reproducible under integration-test load. See "
        "https://github.com/ClickHouse/ClickHouse/pull/104253 for the "
        "directive to disable, and https://github.com/ClickHouse/ClickHouse/pull/104273 "
        "for context."
    )
)
def test_shutdown_rabbitmq_with_materialized_view(started_cluster):
    """
    Test that restarting server during active RabbitMQ consumption
    doesn't cause "Table is shutting down" errors.
    """

    instance.query("DROP DATABASE IF EXISTS test SYNC")
    instance.query("CREATE DATABASE test ENGINE=Atomic")

    # Create destination table
    instance.query(
        """
        CREATE TABLE test.destination (
            key UInt64,
            value String,
            _timestamp DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY key
    """
    )

    # Create RabbitMQ queue table
    logging.info("Creating RabbitMQ table...")
    instance.query(
        """
        CREATE TABLE test.rabbitmq_queue (
            key UInt64,
            value String
        ) ENGINE = RabbitMQ
        SETTINGS
            rabbitmq_host_port = 'rabbitmq1:5672',
            rabbitmq_exchange_name = 'test_shutdown_exchange',
            rabbitmq_exchange_type = 'fanout',
            rabbitmq_format = 'JSONEachRow',
            rabbitmq_username = 'root',
            rabbitmq_password = 'clickhouse',
            rabbitmq_num_consumers = 3,
            rabbitmq_flush_interval_ms = 100,
            rabbitmq_max_block_size = 100
    """
    )

    # Wait for RabbitMQ connection
    time.sleep(10)

    # Create materialized view
    instance.query(
        """
        CREATE MATERIALIZED VIEW test.test_view TO test.destination AS
        SELECT key, value FROM test.rabbitmq_queue
    """
    )

    # Publish by inserting directly into RabbitMQ table
    logging.info("Publishing messages by inserting into RabbitMQ table")
    instance.query(
        """
        INSERT INTO test.rabbitmq_queue
        SELECT number AS key, toString(number) AS value
        FROM numbers(1000)
    """
    )

    # Wait for messages to be published and consumed back
    time.sleep(10)

    # Check messages
    count_before = int(instance.query("SELECT count() FROM test.destination").strip())
    logging.info(f"Messages in destination before restart: {count_before}")

    # Publish more messages
    for batch in range(5):
        instance.query(
            f"""
            INSERT INTO test.rabbitmq_queue
            SELECT number + {1000 + batch * 100} AS key,
                   concat('batch_', toString({batch}), '_', toString(number)) AS value
            FROM numbers(100)
        """
        )
        time.sleep(0.5)

    time.sleep(3)

    instance.restart_clickhouse()

    registry_shutdown_queue_time = get_last_event_time(
        "StreamingStorageRegistry", "Will shutdown 1 queue storages"
    )

    rabbit_shutdown_time = get_last_event_time(
        "StorageRabbitMQ (test.rabbitmq_queue)", "Shutdown finished"
    )

    registry_already_shutdown_queue_time = get_last_event_time(
        "StreamingStorageRegistry", "Already shutdown 1 queue storages"
    )
    assert registry_shutdown_queue_time < rabbit_shutdown_time
    assert rabbit_shutdown_time < registry_already_shutdown_queue_time


@pytest.mark.skip(reason="There is data race in Rabbit MQ storage when shutting down")
def test_attach_detach_rabbitmq_with_materialized_view(started_cluster):
    """
    Test that restarting server during active RabbitMQ consumption
    doesn't cause "Table is shutting down" errors.
    """

    instance.query("DROP DATABASE IF EXISTS test SYNC")
    instance.query("CREATE DATABASE test ENGINE=Atomic")

    # Create RabbitMQ queue table
    logging.info("Creating RabbitMQ table...")
    instance.query(
        """
        CREATE TABLE test.rabbitmq_queue (
            key UInt64,
            value String
        ) ENGINE = RabbitMQ
        SETTINGS
            rabbitmq_host_port = 'rabbitmq1:5672',
            rabbitmq_exchange_name = 'test_shutdown_exchange',
            rabbitmq_exchange_type = 'fanout',
            rabbitmq_format = 'JSONEachRow',
            rabbitmq_username = 'root',
            rabbitmq_password = 'clickhouse',
            rabbitmq_num_consumers = 3,
            rabbitmq_flush_interval_ms = 100,
            rabbitmq_max_block_size = 100
    """
    )

    # Wait for RabbitMQ connection
    time.sleep(10)

    instance.query_with_retry(
        "SELECT count() FROM system.tables WHERE name='rabbitmq_queue' AND database='test'",
        check_callback=lambda x: x.strip() == "1",
    )

    instance.query("DETACH TABLE test.rabbitmq_queue")

    instance.query_with_retry(
        "SELECT count() FROM system.tables WHERE name='rabbitmq_queue' AND database='test'",
        check_callback=lambda x: x.strip() == "0",
    )

    rabbit_shutdown_time_after_detach = get_last_event_time(
        "StorageRabbitMQ (test.rabbitmq_queue)", "Shutdown finished"
    )
    instance.restart_clickhouse()

    registry_no_queue_to_shutdown_time1 = get_last_event_time(
        "StreamingStorageRegistry", "There are no queue storages to shutdown"
    )

    assert registry_no_queue_to_shutdown_time1 > rabbit_shutdown_time_after_detach

    instance.query_with_retry(
        "SELECT count() FROM system.tables WHERE name='rabbitmq_queue' AND database='test'",
        check_callback=lambda x: x.strip() == "1",
    )

    instance.restart_clickhouse()

    registry_shutdown_queue_time = get_last_event_time(
        "StreamingStorageRegistry", "Will shutdown 1 queue storages"
    )

    rabbit_shutdown_time_after_restart = get_last_event_time(
        "StorageRabbitMQ (test.rabbitmq_queue)", "Shutdown finished"
    )

    registry_already_shutdown_queue_time = get_last_event_time(
        "StreamingStorageRegistry", "Already shutdown 1 queue storages"
    )

    assert registry_shutdown_queue_time > registry_no_queue_to_shutdown_time1
    assert rabbit_shutdown_time_after_restart != rabbit_shutdown_time_after_detach

    assert rabbit_shutdown_time_after_restart > registry_shutdown_queue_time
    assert registry_already_shutdown_queue_time > rabbit_shutdown_time_after_restart


def test_idle_loop_shutdown_completes_promptly(started_cluster):
    """
    Shutdown must complete promptly while a source waits for messages: one message is delivered and the block waits for
    more until the flush interval of a minute, so the restart happens while the source is in its wait.
    """

    queue = "test_idle_shutdown_queue"
    credentials = pika.PlainCredentials("root", "clickhouse")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(started_cluster.rabbitmq_ip, started_cluster.rabbitmq_port, "/", credentials)
    )
    channel = connection.channel()
    channel.queue_delete(queue=queue)
    channel.queue_declare(queue=queue, durable=True)

    instance.query("DROP DATABASE IF EXISTS test SYNC")
    instance.query("DROP DATABASE IF EXISTS test_idle SYNC")
    instance.query("CREATE DATABASE test_idle ENGINE=Atomic")

    instance.query(
        f"""
        CREATE TABLE test_idle.destination (key UInt64) ENGINE = MergeTree() ORDER BY key;
        CREATE TABLE test_idle.rabbitmq_queue (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS
                rabbitmq_host_port = 'rabbitmq1:5672',
                rabbitmq_queue_consume = 1,
                rabbitmq_queue_base = '{queue}',
                rabbitmq_format = 'JSONEachRow',
                rabbitmq_username = 'root',
                rabbitmq_password = 'clickhouse',
                rabbitmq_flush_interval_ms = 60000,
                rabbitmq_max_block_size = 1000;
        CREATE MATERIALIZED VIEW test_idle.consumer TO test_idle.destination AS
            SELECT key FROM test_idle.rabbitmq_queue;
        """
    )
    instance.wait_for_log_line("Started streaming to .* attached views")
    channel.basic_publish(exchange="", routing_key=queue, body='{"key": 1}')

    # The broker counts the message as delivered and not acknowledged: the source has it and waits for more.
    deadline = time.monotonic() + 60
    while True:
        info = requests.get(
            f"http://{started_cluster.rabbitmq_ip}:{started_cluster.rabbitmq_management_port}/api/queues/%2F/{queue}",
            auth=("root", "clickhouse"),
            timeout=30,
        ).json()
        if info.get("messages_unacknowledged") == 1:
            break
        assert time.monotonic() < deadline, f"the message was not delivered to the source: {info}"
        time.sleep(0.2)

    instance.restart_clickhouse()

    catalog_shutdown_time = get_last_event_time(
        "Context", "Shutting down database catalog"
    )

    rabbit_shutdown_time = get_last_event_time(
        "StorageRabbitMQ (test_idle.rabbitmq_queue)", "Shutdown finished"
    )

    # Verify correct ordering.
    assert catalog_shutdown_time < rabbit_shutdown_time

    # The waiting source must not hold back the shutdown until the flush interval of a minute.
    shutdown_duration = (
        rabbit_shutdown_time - catalog_shutdown_time
    ).total_seconds()
    logging.info(f"Shutdown with a waiting source took {shutdown_duration:.2f}s")
    assert shutdown_duration < 15, (
        f"Shutdown with a waiting source took {shutdown_duration:.2f}s, expected < 15s: "
        "a consumer waiting for messages may not have noticed the shutdown."
    )

    instance.query("DROP DATABASE test_idle SYNC")
    channel.queue_delete(queue=queue)
    connection.close()


def test_buffer_flush_into_rabbitmq_on_shutdown(started_cluster):
    """
    The rows that a `Buffer` table still holds at a graceful shutdown must be published by its `RabbitMQ` destination.
    """

    queue = "test_buffer_shutdown_queue"
    exchange = "test_buffer_shutdown_exchange"
    credentials = pika.PlainCredentials("root", "clickhouse")
    parameters = pika.ConnectionParameters(
        started_cluster.rabbitmq_ip, started_cluster.rabbitmq_port, "/", credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.queue_delete(queue=queue)
    channel.queue_declare(queue=queue, durable=True)

    instance.query("DROP DATABASE IF EXISTS test_buffer SYNC")
    instance.query("CREATE DATABASE test_buffer ENGINE=Atomic")

    instance.query(
        f"""
        CREATE TABLE test_buffer.sink (key UInt64)
            ENGINE = RabbitMQ
            SETTINGS
                rabbitmq_host_port = 'rabbitmq1:5672',
                rabbitmq_exchange_name = '{exchange}',
                rabbitmq_exchange_type = 'direct',
                rabbitmq_routing_key_list = 'buffer_shutdown',
                rabbitmq_format = 'JSONEachRow',
                rabbitmq_username = 'root',
                rabbitmq_password = 'clickhouse'
        """
    )
    channel.queue_bind(exchange=exchange, queue=queue, routing_key="buffer_shutdown")

    instance.query(
        """
        CREATE TABLE test_buffer.buf (key UInt64)
            ENGINE = Buffer(test_buffer, sink, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000)
        """
    )
    instance.query("INSERT INTO test_buffer.buf SELECT number FROM numbers(3)")
    # No threshold is reached, so the rows wait in the buffer until the shutdown flushes them.
    assert (
        instance.query(
            "SELECT total_rows FROM system.tables WHERE database = 'test_buffer' AND name = 'buf'"
        )
        == "3\n"
    )
    connection.close()

    instance.restart_clickhouse()

    consumer_connection = pika.BlockingConnection(parameters)
    consumer = consumer_connection.channel()
    keys = []
    deadline = time.monotonic() + 60
    while len(keys) < 3 and time.monotonic() < deadline:
        _, _, body = consumer.basic_get(queue=queue, auto_ack=True)
        if body is None:
            time.sleep(0.5)
            continue
        keys += [json.loads(line)["key"] for line in body.decode().splitlines() if line]
    assert sorted(keys) == [0, 1, 2]

    instance.query("DROP DATABASE test_buffer SYNC")
    consumer.queue_delete(queue=queue)
    consumer_connection.close()


@pytest.mark.skip(
    reason=(
        "Flaky in CI: depends on RabbitMQ message-delivery timing that is "
        "not reliable under integration-test load. See "
        "https://github.com/ClickHouse/ClickHouse/pull/104253 for the "
        "directive to disable, and https://github.com/ClickHouse/ClickHouse/pull/104273 "
        "for context."
    )
)
def test_rabbitmq_virtual_column_table(started_cluster):
    """
    Test that the `_table` virtual column returns the table name
    for the RabbitMQ engine.
    """

    instance.query("DROP DATABASE IF EXISTS test_virt SYNC")
    instance.query("CREATE DATABASE test_virt ENGINE=Atomic")

    exchange_name = "test_virtual_table_exchange"

    instance.query(
        f"""
        CREATE TABLE test_virt.rabbitmq_source (
            key UInt64,
            value String
        ) ENGINE = RabbitMQ
        SETTINGS
            rabbitmq_host_port = 'rabbitmq1:5672',
            rabbitmq_exchange_name = '{exchange_name}',
            rabbitmq_exchange_type = 'fanout',
            rabbitmq_format = 'JSONEachRow',
            rabbitmq_username = 'root',
            rabbitmq_password = 'clickhouse',
            rabbitmq_flush_interval_ms = 100,
            rabbitmq_max_block_size = 100,
            rabbitmq_commit_on_select = 1
    """
    )

    time.sleep(10)

    instance.query(
        """
        INSERT INTO test_virt.rabbitmq_source
        SELECT number AS key, toString(number) AS value
        FROM numbers(10)
        """
    )

    result = poll_direct_select_result(
        instance,
        """
        SELECT key, value, _exchange_name, _table
        FROM test_virt.rabbitmq_source
        SETTINGS stream_like_engine_allow_direct_select=1
        """,
        lambda current_result: len(
            [l for l in current_result.strip().split("\n") if l]
        ) == 10,
        timeout=50,
        ignore_error=False,
        sleep_time=0.5,
    )

    lines = [l for l in result.strip().split("\n") if l]
    assert len(lines) == 10, f"Expected 10 rows, got {len(lines)}"

    for line in lines:
        parts = line.split("\t")
        assert parts[2] == exchange_name, f"Expected exchange '{exchange_name}', got '{parts[2]}'"
        assert parts[3] == "rabbitmq_source", f"Expected table 'rabbitmq_source', got '{parts[3]}'"

    instance.query("DROP DATABASE test_virt SYNC")
