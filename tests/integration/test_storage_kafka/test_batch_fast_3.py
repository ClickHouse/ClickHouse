"""Quick tests, faster than 30 seconds"""

import json
import logging
import random
import threading
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV
from google.protobuf.internal.encoder import _VarintBytes
from helpers.kafka import message_with_repeated_pb2
import helpers.kafka.common as k


# protoc --version
# libprotoc 3.0.0
# # to create kafka_pb2.py
# protoc --python_out=. kafka.proto


# TODO: add test for run-time offset update in CH, if we manually update it on Kafka side.
# TODO: add test for SELECT LIMIT is working.


cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=[
        "configs/kafka.xml",
        "configs/named_collection.xml",
        "configs/dead_letter_queue.xml",
        "configs/disable_insertion.xml"
    ],
    user_configs=["configs/users.xml"],
    with_kafka=True,
    with_zookeeper=True,  # For Replicated Table
    macros={
        "kafka_broker": "kafka1",
        "kafka_topic_old": k.KAFKA_TOPIC_OLD,
        "kafka_group_name_old": k.KAFKA_CONSUMER_GROUP_OLD,
        "kafka_topic_new": k.KAFKA_TOPIC_NEW,
        "kafka_group_name_new": k.KAFKA_CONSUMER_GROUP_NEW,
        "kafka_client_id": "instance",
        "kafka_format_json_each_row": "JSONEachRow",
    },
    clickhouse_path_dir="clickhouse_path",
    cpu_limit=5,
    stay_alive=True,
)


# Fixtures
@pytest.fixture(scope="module")
def kafka_cluster():
    try:
        cluster.start()
        kafka_id = instance.cluster.kafka_docker_id
        print(("kafka_id is {}".format(kafka_id)))
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def kafka_setup_teardown():
    k.clean_test_database_and_topics(instance, cluster)
    yield  # run test


# Tests
@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_flush_by_block_size(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "flush_by_block_size" + k.get_topic_postfix(create_query_generator)

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        # Pre-produce enough messages before consumer starts.
        # This ensures all messages are available immediately when the consumer starts polling,
        # avoiding the KAFKA_MAX_THREAD_WORK_DURATION_MS limit (60s) that could cause early flushing.
        messages = [json.dumps({"key": i, "value": i}) for i in range(200)]
        k.kafka_produce(kafka_cluster, topic_name, messages)

        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            settings={
                "kafka_max_block_size": 100,
                "kafka_poll_max_batch_size": 1,
                "kafka_flush_interval_ms": 120000,
            },
        )

        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table}_consumer;

            {create_query};

            CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64)
                ENGINE = MergeTree()
                ORDER BY key;

            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                SELECT * FROM test.{kafka_table};
        """)

        # Wait for Kafka engine to consume this data
        while 1 != int(
            instance.query(
                f"SELECT count() FROM system.parts WHERE database = 'test' AND table = '{kafka_table}_view' AND name = 'all_1_1_0'"
            )
        ):
            time.sleep(0.5)

        # more flushes can happens during test, we need to check only result of first flush (part named all_1_1_0).
        result = instance.query(f"SELECT count() FROM test.{kafka_table}_view WHERE _part='all_1_1_0'")
        # logging.debug(result)

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
        """)

        # 100 = first poll should return 100 messages (and rows)
        # not waiting for stream_flush_interval_ms
        assert (
            int(result) == 100
        ), "Messages from kafka should be flushed when block of size kafka_max_block_size is formed!"


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_lot_of_partitions_partial_commit_of_bulk(
    kafka_cluster, create_query_generator
):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)

    topic_name = "topic_with_multiple_partitions2" + k.get_topic_postfix(
        create_query_generator
    )
    with k.kafka_topic(admin_client, topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            settings={
                "kafka_max_block_size": 211,
                "kafka_flush_interval_ms": 500,
            },
        )
        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table}_consumer;
            {create_query};
            CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                SELECT * FROM test.{kafka_table};
        """)

        messages = []
        count = 0
        for dummy_msg in range(1000):
            rows = []
            for dummy_row in range(random.randrange(3, 10)):
                count = count + 1
                rows.append(json.dumps({"key": count, "value": count}))
            messages.append("\n".join(rows))
        k.kafka_produce(kafka_cluster, topic_name, messages)

        instance.wait_for_log_line(f"{kafka_table}.*Stalled", repetitions=5)

        result = instance.query(
            f"SELECT count(), uniqExact(key), max(key) FROM test.{kafka_table}_view"
        )
        logging.debug(result)
        assert TSV(result) == TSV("{0}\t{0}\t{0}".format(count))

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
        """)


@pytest.mark.parametrize(
    "create_query_generator, log_line",
    [
        (k.generate_new_create_table_query, "Saved offset 22"),
        (k.generate_old_create_table_query, "Committed offset 22"),
    ],
)
def test_kafka_no_holes_when_write_suffix_failed(
    kafka_cluster, create_query_generator, log_line
):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    definer = f"{kafka_table}_definer"

    admin_client = k.get_admin_client(kafka_cluster)
    topic_name = "no_holes_when_write_suffix_failed" + k.get_topic_postfix(
        create_query_generator
    )

    with k.kafka_topic(admin_client, topic_name):
        messages = [json.dumps({"key": j + 1, "value": "x" * 300}) for j in range(22)]
        k.kafka_produce(kafka_cluster, topic_name, messages)

        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value String",
            topic_list=topic_name,
            consumer_group=topic_name,
            settings={
                "kafka_max_block_size": 20,
                "kafka_flush_interval_ms": 2000,
            },
        )
        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view SYNC;
            DROP TABLE IF EXISTS test.{kafka_table}_consumer;

            {create_query};

            CREATE TABLE test.{kafka_table}_view (key UInt64, value String)
                ENGINE = ReplicatedMergeTree('/clickhouse/kafkatest/tables/{topic_name}', 'node1')
                ORDER BY key;

            CREATE USER {definer} SETTINGS insert_keeper_fault_injection_probability = 1;
            GRANT SELECT ON test.{kafka_table} TO {definer};
            GRANT INSERT ON test.{kafka_table}_view TO {definer};

            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view
                DEFINER = {definer} SQL SECURITY DEFINER
                AS SELECT * FROM test.{kafka_table};
        """)

        # The push runs as the definer, so it fails at its first Keeper request. No push can
        # succeed before the setting is switched off, so a written part proves that the failure
        # came after the write.
        instance.wait_for_log_line(
            f"Fault injection before operation.*while pushing to view test.{kafka_table}_consumer",
            timeout=60,
        )
        assert instance.contains_in_log(f"{kafka_table}_view.*Wrote block with")
        instance.query(
            f"ALTER USER {definer} SETTINGS insert_keeper_fault_injection_probability = 0"
        )

        instance.wait_for_log_line(f"{kafka_table}.*{log_line}")

        result = instance.query(
            f"SELECT count(), uniqExact(key), max(key) FROM test.{kafka_table}_view"
        )
        logging.debug(result)

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer SYNC;
            DROP TABLE test.{kafka_table}_view SYNC;
            DROP USER {definer};
        """)

        assert TSV(result) == TSV("22\t22\t22")


def test_exception_from_destructor(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value String)
            ENGINE = Kafka1
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'xyz',
                     kafka_group_name = '',
                     kafka_commit_on_select = 1,
                     kafka_format = 'JSONEachRow';
    """)
    instance.query_and_get_error(f"SELECT * FROM test.{kafka_table}")
    instance.query(f"DROP TABLE test.{kafka_table}")

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value String)
            ENGINE = Kafka1
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'xyz',
                     kafka_group_name = '',
                     kafka_format = 'JSONEachRow';
    """)
    instance.query(f"DROP TABLE test.{kafka_table}")

    assert TSV(instance.query("SELECT 1")) == TSV("1")


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_commits_of_unprocessed_messages_on_drop(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "commits_of_unprocessed_messages_on_drop" + k.get_topic_postfix(
        create_query_generator
    )
    messages = [json.dumps({"key": j + 1, "value": j + 1}) for j in range(1)]

    k.kafka_produce(kafka_cluster, topic_name, messages)

    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=f"{topic_name}_test_group",
        settings={
            "kafka_max_block_size": 1000,
            "kafka_flush_interval_ms": 1000,
        },
    )
    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table}_destination SYNC;
        CREATE TABLE test.{kafka_table}_destination (
            key UInt64,
            value UInt64,
            _topic String,
            _key String,
            _offset UInt64,
            _partition UInt64,
            _timestamp Nullable(DateTime('UTC')),
            _consumed_by LowCardinality(String)
        )
        ENGINE = MergeTree()
        ORDER BY key;

        {create_query};

        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_destination AS
            SELECT
            key,
            value,
            _topic,
            _key,
            _offset,
            _partition,
            _timestamp
        FROM test.{kafka_table};
    """
    )

    # Waiting for test.{kafka_table}_consumer to start consume
    instance.wait_for_log_line(f"{kafka_table}.*Committed offset [0-9]+")

    cancel = threading.Event()

    i = [2]

    def produce():
        while not cancel.is_set():
            messages = []
            for _ in range(113):
                messages.append(json.dumps({"key": i[0], "value": i[0]}))
                i[0] += 1
            k.kafka_produce(kafka_cluster, topic_name, messages)
            time.sleep(0.5)

    kafka_thread = threading.Thread(target=produce)
    kafka_thread.start()
    time.sleep(4)

    instance.query(f"DROP TABLE test.{kafka_table} SYNC")

    new_create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=f"{topic_name}_test_group",
        settings={
            "kafka_max_block_size": 10000,
            "kafka_flush_interval_ms": 1000,
        },
    )
    instance.query(new_create_query)

    cancel.set()

    result = instance.query_with_retry(
        f"SELECT count(), uniqExact(key), max(key) FROM test.{kafka_table}_destination",
        sleep_time=1,
        retry_count=30,
        check_callback=lambda result: TSV(result) == TSV("{0}\t{0}\t{0}".format(i[0] - 1)),
    )

    instance.query(f"""
        DROP TABLE test.{kafka_table}_consumer SYNC;
        DROP TABLE test.{kafka_table}_destination SYNC;
    """)

    kafka_thread.join()
    assert TSV(result) == TSV("{0}\t{0}\t{0}".format(i[0] - 1)), "Missing data!"


# if we came to partition end we will repeat polling until reaching kafka_max_block_size or flush_interval
# that behavior is a bit questionable - we can just take a bigger pauses between polls instead -
# to do more job in a single pass, and give more rest for a thread.
# But in cases of some peaky loads in kafka topic the current contract sounds more predictable and
# easier to understand, so let's keep it as is for now.
# also, with librdkafka, we could come to eof because we drained its internal queue too fast
@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_premature_flush_on_eof(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "premature_flush_on_eof" + k.get_topic_postfix(create_query_generator)
    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=topic_name,
        settings={
            # The block is flushed when both messages are in it; 10 empty polls of 5 s keep it open across EOF.
            "kafka_max_block_size": 2,
            "kafka_poll_max_batch_size": 1,
            "kafka_poll_timeout_ms": 5000,
            "kafka_flush_interval_ms": 120000,
        },
    )
    instance.query(
        f"""
        {create_query};
        CREATE TABLE test.{kafka_table}_destination (
            key UInt64,
            value UInt64,
            _topic String,
            _key String,
            _offset UInt64,
            _partition UInt64,
            _timestamp Nullable(DateTime('UTC')),
            _consumed_by LowCardinality(String)
        )
        ENGINE = MergeTree()
        ORDER BY key;
    """
    )

    # messages created here will be consumed immediately after MV creation
    # reaching topic EOF.
    # But we should not do flush immediately after reaching EOF, because
    # next poll can return more data, and we should respect kafka_flush_interval_ms
    # and try to form bigger block
    messages = [json.dumps({"key": 1, "value": 1})]
    k.kafka_produce(kafka_cluster, topic_name, messages)

    instance.query(f"""
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_destination AS
        SELECT
            key,
            value,
            _topic,
            _key,
            _offset,
            _partition,
            _timestamp
        FROM test.{kafka_table};
    """)

    # all subscriptions/assignments done during select, so it start sending data to test.{kafka_table}_destination
    # immediately after creation of MV

    instance.wait_for_log_line(f"{kafka_table}.*Polled batch of 1 messages")
    instance.wait_for_log_line(f"{kafka_table}.*Stalled")

    # reaching EOF must not flush the block
    assert int(instance.query(f"SELECT count() FROM test.{kafka_table}_destination")) == 0

    # produce more messages after delay
    k.kafka_produce(kafka_cluster, topic_name, messages)

    instance.wait_for_log_line(f"{kafka_table}.*Committed offset 2")

    # it should be single part, i.e. single insert
    result = instance.query(
        f"SELECT _part, count() FROM test.{kafka_table}_destination group by _part"
    )
    assert TSV(result) == TSV("all_1_1_0\t2")

    instance.query(f"""
        DROP TABLE test.{kafka_table}_consumer;
        DROP TABLE test.{kafka_table}_destination;
    """)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_issue14202(kafka_cluster, create_query_generator):
    """
    INSERT INTO Kafka Engine from an empty SELECT sub query was leading to failure
    """

    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "issue14202" + k.get_topic_postfix(create_query_generator)
    create_query = create_query_generator(
        f"{kafka_table}_q",
        "t UInt64, some_string String",
        topic_list=topic_name,
        consumer_group=topic_name,
    )
    instance.query(
        f"""
        CREATE TABLE test.{kafka_table}_empty_table (
            dt Date,
            some_string String
        )
        ENGINE = MergeTree()
        PARTITION BY toYYYYMM(dt)
        ORDER BY some_string;

        {create_query};
    """)

    instance.query(f"INSERT INTO test.{kafka_table}_q SELECT t, some_string FROM (SELECT dt AS t, some_string FROM test.{kafka_table}_empty_table)")
    # check instance is alive
    assert TSV(instance.query("SELECT 1")) == TSV("1")
    instance.query(f"""
        DROP TABLE test.{kafka_table}_empty_table;
        DROP TABLE test.{kafka_table}_q;
    """)


def test_kafka_csv_with_thread_per_consumer(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka1
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'csv_with_thread_per_consumer',
                     kafka_group_name = 'csv_with_thread_per_consumer',
                     kafka_format = 'CSV',
                     kafka_row_delimiter = '\\n',
                     kafka_num_consumers = 4,
                     kafka_commit_on_select = 1,
                     kafka_thread_per_consumer = 1;
    """)

    messages = []
    for i in range(50):
        messages.append("{i}, {i}".format(i=i))
    k.kafka_produce(kafka_cluster, "csv_with_thread_per_consumer", messages)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_engine_put_errors_to_stream(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "kafka_engine_put_errors_to_stream" + k.get_topic_postfix(
        create_query_generator
    )
    create_query = create_query_generator(
        kafka_table,
        "i Int64, s String",
        topic_list=topic_name,
        consumer_group=topic_name,
        settings={
            "kafka_max_block_size": 128,
            "kafka_handle_error_mode": "stream",
        },
    )
    # Because we want to make sure the kafka table is streaming to both tables, let's detach and re-attach it before starting sending messages,
    # otherwise it might happen that a streaming loop is started before the second materialized view is created.
    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}_data;
        DROP TABLE IF EXISTS test.{kafka_table}_errors;
        {create_query};
        CREATE MATERIALIZED VIEW test.{kafka_table}_data (i Int64, s String)
            ENGINE = MergeTree
            ORDER BY i
            AS SELECT i, s FROM test.{kafka_table} WHERE length(_error) == 0;
        CREATE MATERIALIZED VIEW test.{kafka_table}_errors (topic String, partition Int64, offset Int64, raw String, error String)
            ENGINE = MergeTree
            ORDER BY (topic, offset)
            AS SELECT
               _topic AS topic,
               _partition AS partition,
               _offset AS offset,
               _raw_message AS raw,
               _error AS error
               FROM test.{kafka_table} WHERE length(_error) > 0;

        DETACH TABLE test.{kafka_table} SYNC;
        ATTACH TABLE test.{kafka_table};
        """
    )

    messages = []
    for i in range(128):
        if i % 2 == 0:
            messages.append(json.dumps({"i": i, "s": k.random_string(8)}))
        else:
            # Unexpected json content for table test.{kafka_table}.
            messages.append(
                json.dumps({"i": "n_" + k.random_string(4), "s": k.random_string(8)})
            )

    k.kafka_produce(kafka_cluster, topic_name, messages)
    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        instance.wait_for_log_line(f"{kafka_table}.*Committed offset 128")

        # `Committed offset 128` only tells us the Kafka consumer side committed
        # the offset; the materialized-view INSERT into the destination
        # `MergeTree` runs in a separate path and may not have flushed yet.
        # Poll the destination row counts until they reach the expected values
        # instead of asserting them once immediately.
        assert int(instance.query_with_retry(
            f"SELECT count() FROM test.{kafka_table}_data",
            check_callback=lambda x: int(x) == 64,
        )) == 64
        assert int(instance.query_with_retry(
            f"SELECT count() FROM test.{kafka_table}_errors",
            check_callback=lambda x: int(x) == 64,
        )) == 64

        instance.query(f"""
            DROP TABLE test.{kafka_table};
            DROP TABLE test.{kafka_table}_data;
            DROP TABLE test.{kafka_table}_errors;
        """)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_values_format_does_not_interpret_expressions(
    kafka_cluster, create_query_generator
):
    # The `Values` format can interpret SQL expressions found in the data. The table consumes the messages in the
    # background without a user, so an expression in a message would run with unrestricted access on behalf of
    # whoever produced the message. Only literals are accepted there, whatever the format settings of the table say.
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "kafka_values_format_no_expressions" + k.get_topic_postfix(
        create_query_generator
    )
    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value String",
        topic_list=topic_name,
        consumer_group=topic_name,
        format="Values",
        settings={
            "kafka_handle_error_mode": "stream",
            "input_format_values_interpret_expressions": 1,
            "input_format_values_deduce_templates_of_expressions": 1,
        },
    )
    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}_data;
        DROP TABLE IF EXISTS test.{kafka_table}_secret;
        CREATE TABLE test.{kafka_table}_secret (s String) ENGINE = Memory;
        INSERT INTO test.{kafka_table}_secret VALUES ('top secret');
        {create_query};
        CREATE MATERIALIZED VIEW test.{kafka_table}_data (key UInt64, value String, message String, refused UInt8)
            ENGINE = MergeTree
            ORDER BY (key, message)
            AS SELECT key, value, _raw_message AS message, _error LIKE '%Only literals are accepted%' AS refused
            FROM test.{kafka_table};
        """
    )

    # The value `1e1` is a literal which the streaming parser of `UInt64` does not take,
    # so it goes through the SQL parser as the expressions do.
    messages = [
        "(1, 'a literal')",
        f"(2, (SELECT s FROM test.{kafka_table}_secret))",
        "(3, concat('a ', 'function'))",
        "(1e1, 'a literal for the SQL parser')",
    ]
    k.kafka_produce(kafka_cluster, topic_name, messages)
    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        instance.query_with_retry(
            f"SELECT count() FROM test.{kafka_table}_data",
            retry_count=120,
            sleep_time=1,
            check_callback=lambda x: int(x) == len(messages),
        )
        assert instance.query(
            f"SELECT key, value, refused FROM test.{kafka_table}_data ORDER BY key, message"
        ) == TSV(
            [
                [0, "", 1],
                [0, "", 1],
                [1, "a literal", 0],
                [10, "a literal for the SQL parser", 0],
            ]
        )

        instance.query(f"""
            DROP TABLE test.{kafka_table};
            DROP TABLE test.{kafka_table}_data;
            DROP TABLE test.{kafka_table}_secret;
        """)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_engine_put_errors_to_stream_with_random_malformed_json(
    kafka_cluster, create_query_generator
):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = (
        "kafka_engine_put_errors_to_stream_with_random_malformed_json"
        + k.get_topic_postfix(create_query_generator)
    )
    create_query = create_query_generator(
        kafka_table,
        "i Int64, s String",
        topic_list=topic_name,
        consumer_group=topic_name,
        settings={
            "kafka_max_block_size": 100,
            "kafka_poll_max_batch_size": 1,
            "kafka_handle_error_mode": "stream",
        },
    )

    # Because we want to make sure the kafka table is streaming to both tables, let's detach and re-attach it before starting sending messages,
    # otherwise it might happen that a streaming loop is started before the second materialized view is created.
    instance.query(f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}_data;
        DROP TABLE IF EXISTS test.{kafka_table}_errors;
        {create_query};
        CREATE MATERIALIZED VIEW test.{kafka_table}_data (i Int64, s String)
            ENGINE = MergeTree
            ORDER BY i
            AS SELECT i, s FROM test.{kafka_table} WHERE length(_error) == 0;
        CREATE MATERIALIZED VIEW test.{kafka_table}_errors (topic String, partition Int64, offset Int64, raw String, error String)
            ENGINE = MergeTree
            ORDER BY (topic, offset)
            AS SELECT
               _topic AS topic,
               _partition AS partition,
               _offset AS offset,
               _raw_message AS raw,
               _error AS error
               FROM test.{kafka_table} WHERE length(_error) > 0;

        DETACH TABLE test.{kafka_table} SYNC;
        ATTACH TABLE test.{kafka_table};
    """)

    messages = []
    for i in range(128):
        if i % 2 == 0:
            messages.append(k.gen_message_with_jsons(10, 1))
        else:
            messages.append(k.gen_message_with_jsons(10, 0))

    k.kafka_produce(kafka_cluster, topic_name, messages)
    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        instance.wait_for_log_line(f"{kafka_table}.*Committed offset 128")
        # `Committed offset 128` only tells us the Kafka consumer side committed
        # the offset; the materialized-view INSERT into the destination
        # `MergeTree` runs in a separate path and may not have flushed yet.
        # Poll the destination row counts until they reach the expected values
        # instead of asserting them once immediately.
        # 64 good messages, each containing 10 rows
        assert int(instance.query_with_retry(
            f"SELECT count() FROM test.{kafka_table}_data",
            check_callback=lambda x: int(x) == 640,
        )) == 640
        # 64 bad messages, each containing some broken row
        assert int(instance.query_with_retry(
            f"SELECT count() FROM test.{kafka_table}_errors",
            check_callback=lambda x: int(x) == 64,
        )) == 64

        instance.query(f"""
            DROP TABLE test.{kafka_table};
            DROP TABLE test.{kafka_table}_data;
            DROP TABLE test.{kafka_table}_errors;
        """
        )


def test_kafka_predefined_configuration(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)
    topic_name = "conf"
    k.kafka_create_topic(admin_client, topic_name)

    messages = []
    for i in range(50):
        messages.append("{i}, {i}".format(i=i))
    k.kafka_produce(kafka_cluster, topic_name, messages)

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64) ENGINE = Kafka(kafka1, kafka_format='CSV');
    """)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break
    k.kafka_check_result(result, True)


# https://github.com/ClickHouse/ClickHouse/issues/26643
@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_issue26643(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    producer = k.get_kafka_producer(kafka_cluster.kafka_port, k.producer_serializer)
    topic_name = "test_issue26643" + k.get_topic_postfix(create_query_generator)
    thread_per_consumer = k.must_use_thread_per_consumer(create_query_generator)

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        msg = message_with_repeated_pb2.Message(
            tnow=1629000000,
            server="server1",
            clien="host1",
            sPort=443,
            cPort=50000,
            r=[
                message_with_repeated_pb2.dd(
                    name="1", type=444, ttl=123123, data=b"adsfasd"
                ),
                message_with_repeated_pb2.dd(name="2"),
            ],
            method="GET",
        )

        data = b""
        serialized_msg = msg.SerializeToString()
        data = data + _VarintBytes(len(serialized_msg)) + serialized_msg

        msg = message_with_repeated_pb2.Message(tnow=1629000002)

        serialized_msg = msg.SerializeToString()
        data = data + _VarintBytes(len(serialized_msg)) + serialized_msg

        producer.send(topic_name, value=data)

        data = _VarintBytes(len(serialized_msg)) + serialized_msg
        producer.send(topic_name, value=data)
        producer.flush()

        create_query = create_query_generator(
            kafka_table,
            """`tnow` UInt32,
               `server` String,
               `client` String,
               `sPort` UInt16,
               `cPort` UInt16,
               `r.name` Array(String),
               `r.class` Array(UInt16),
               `r.type` Array(UInt16),
               `r.ttl` Array(UInt32),
               `r.data` Array(String),
               `method` String""",
            topic_list=topic_name,
            consumer_group=f"{topic_name}_group",
            format="Protobuf",
            settings={
                "kafka_schema": "message_with_repeated.proto:Message",
                "kafka_skip_broken_messages": 10000,
                "kafka_thread_per_consumer": thread_per_consumer,
            },
        )

        instance.query(f"""
            {create_query};

            SET allow_suspicious_low_cardinality_types=1;

            CREATE TABLE test.{kafka_table}_log
            (
                `tnow` DateTime('Asia/Istanbul') CODEC(DoubleDelta, LZ4),
                `server` LowCardinality(String),
                `client` LowCardinality(String),
                `sPort` LowCardinality(UInt16),
                `cPort` UInt16 CODEC(T64, LZ4),
                `r.name` Array(String),
                `r.class` Array(LowCardinality(UInt16)),
                `r.type` Array(LowCardinality(UInt16)),
                `r.ttl` Array(LowCardinality(UInt32)),
                `r.data` Array(String),
                `method` LowCardinality(String)
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMMDD(tnow)
            ORDER BY (tnow, server)
            TTL toDate(tnow) + toIntervalMonth(1000)
            SETTINGS index_granularity = 16384, merge_with_ttl_timeout = 7200;

            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_log AS
            SELECT
                toDateTime(a.tnow) AS tnow,
                a.server AS server,
                a.client AS client,
                a.sPort AS sPort,
                a.cPort AS cPort,
                a.`r.name` AS `r.name`,
                a.`r.class` AS `r.class`,
                a.`r.type` AS `r.type`,
                a.`r.ttl` AS `r.ttl`,
                a.`r.data` AS `r.data`,
                a.method AS method
            FROM test.{kafka_table} AS a;
        """)

        instance.wait_for_log_line(f"{kafka_table}.*Committed offset")
        result = instance.query(f"SELECT * FROM test.{kafka_table}_log")

        expected = """\
    2021-08-15 07:00:00	server1		443	50000	['1','2']	[0,0]	[444,0]	[123123,0]	['adsfasd','']	GET
    2021-08-15 07:00:02			0	0	[]	[]	[]	[]	[]
    2021-08-15 07:00:02			0	0	[]	[]	[]	[]	[]
    """
        assert TSV(result) == TSV(expected)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_num_consumers_limit(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.query(f"DROP TABLE IF EXISTS test.{kafka_table}")

    thread_per_consumer = k.must_use_thread_per_consumer(create_query_generator)

    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        settings={
            "kafka_num_consumers": 100,
            "kafka_thread_per_consumer": thread_per_consumer,
        },
    )
    error = instance.query_and_get_error(create_query)

    assert (
        "BAD_ARGUMENTS" in error
        and "The number of consumers can not be bigger than" in error
    )

    instance.query(
        f"""
        SET kafka_disable_num_consumers_limit = 1;
        {create_query};
        """
    )

    instance.query(f"DROP TABLE test.{kafka_table}")


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_format_with_prefix_and_suffix(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "custom" + k.get_topic_postfix(create_query_generator)

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="CustomSeparated",
        )
        instance.query(
            f"""
            DROP TABLE IF EXISTS test.{kafka_table};
            {create_query};
            """
        )

        instance.query(
            f"INSERT INTO test.{kafka_table} select number*10 as key, number*100 as value from numbers(2) settings format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>\n'"
        )

        message_count = 2
        messages = k.kafka_consume_with_retry(kafka_cluster, topic_name, message_count)

        assert len(messages) == 2

        assert (
            "".join(messages)
            == "<prefix>\n0\t0\n<suffix>\n<prefix>\n10\t100\n<suffix>\n"
        )


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_max_rows_per_message(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "custom_max_rows_per_message" + k.get_topic_postfix(
        create_query_generator
    )

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        num_rows = 5

        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="CustomSeparated",
            settings={
                "format_custom_result_before_delimiter": "<prefix>\n",
                "format_custom_result_after_delimiter": "<suffix>\n",
                "kafka_max_rows_per_message": 3,
            },
        )
        instance.query(
            f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table};
            {create_query};

            CREATE MATERIALIZED VIEW test.{kafka_table}_view ENGINE=MergeTree ORDER BY (key, value) AS
                SELECT key, value FROM test.{kafka_table};
        """
        )

        instance.query(
            f"INSERT INTO test.{kafka_table} select number*10 as key, number*100 as value from numbers({num_rows}) settings format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>\n'"
        )

        message_count = 2
        messages = k.kafka_consume_with_retry(kafka_cluster, topic_name, message_count)

        assert len(messages) == message_count

        assert (
            "".join(messages)
            == "<prefix>\n0\t0\n10\t100\n20\t200\n<suffix>\n<prefix>\n30\t300\n40\t400\n<suffix>\n"
        )

        instance.query_with_retry(
            f"SELECT count() FROM test.{kafka_table}_view",
            check_callback=lambda res: int(res) == num_rows,
        )

        result = instance.query(f"SELECT * FROM test.{kafka_table}_view")
        assert result == "0\t0\n10\t100\n20\t200\n30\t300\n40\t400\n"
