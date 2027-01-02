"""RabbitMQ engine tests: consumption, acknowledgements and error handling."""

import json
import logging
import subprocess
import threading
import time
import uuid

import pika
import pytest
import requests

from helpers.cluster import ClickHouseCluster
from . import DEFAULT_TIMEOUT_SEC, _prequeue, _rabbitmq_connection, _test_db_name, _test_unique, poll_expected_result, rabbitmq_check_result, select_until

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
    # pika logs every published message at DEBUG, which slows down the tests that publish 65535+ messages.
    logging.getLogger("pika").propagate = False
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


def _select_until(query, done, settings=None):
    select_until(instance, query, done, settings)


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

    # Messages published from here on must stay in the queue, so wait until the streaming task sees no view.
    no_views_line = f"StorageRabbitMQ ({db}.drop_mv): No attached views"
    no_views_count = int(instance.count_in_log(no_views_line))
    instance.query(f"DROP VIEW {db}.consumer SYNC")
    deadline = time.monotonic() + DEFAULT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        if int(instance.count_in_log(no_views_line)) > no_views_count:
            break
        time.sleep(0.5)
    else:
        pytest.fail(f"The streaming task did not see the dropped view within {DEFAULT_TIMEOUT_SEC} seconds.")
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


@pytest.mark.parametrize(
    "setting_name",
    ["message_queue_disable_insertion", "disable_insertion_and_mutation"],
)
def test_disable_message_queue_insertion(rabbitmq_cluster, db, unique, setting_name):
    assert (
        "false"
        == instance.query(f"SELECT getServerSetting('{setting_name}')").strip()
    )

    config_restored = False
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
        config_restored = True

        assert (
            "false"
            == instance.query(f"SELECT getServerSetting('{setting_name}')").strip()
        )

        # Rows should flow through now (10 original + 1 from direct INSERT)
        check_expected_result_polling(11, f"SELECT count() FROM {db}.view")

        connection.close()
    finally:
        if not config_restored:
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
    # A rejected message is settled. When rejections still counted as unacked, the prefetch window looked used up that
    # many messages too early. Each window ends with rejected messages, so the commit acks the good ones below them, and
    # they must stay settled after that ack. Without a flush interval a block ends only when the window is used up: two
    # windows of messages are two blocks, and with a wrong count the last messages are never inserted.
    # Only a few are broken: in an ASan build the parsing exception costs about 0.7 ms per message.
    num_rejected = 100
    window = [json.dumps({"key": i}) for i in range(65535 - num_rejected)] + ["not json"] * num_rejected
    bodies = 2 * window
    num_messages = len(bodies)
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
    # A consumer that forgets a rejection can ack that message. The broker then closes the channel, and after the
    # reconnect the second window is delivered again, which hides the wrong count.
    bad_acks = int(instance.count_in_log(f"({db}.rabbitmq).*unknown delivery tag"))
    assert bad_acks == 0, f"{bad_acks} acks of a rejected message"
    instance.query("SYSTEM FLUSH LOGS")
    inserts = int(instance.query(
        f"SELECT count() FROM system.part_log WHERE database = '{db}' AND table = 'view' AND event_type = 'NewPart'"))
    assert inserts == 2, f"{inserts} inserts for {num_messages} messages"
