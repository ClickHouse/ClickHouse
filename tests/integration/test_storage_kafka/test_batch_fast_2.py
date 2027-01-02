"""Quick tests, faster than 30 seconds"""

import json
import math
import random
import struct
import threading
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV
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
def test_kafka_virtual_columns_with_materialized_view(
    kafka_cluster, create_query_generator
):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_config = {
        # default retention, since predefined timestamp_ms is used.
        "retention.ms": "-1",
    }
    # the topic name is hardcoded in reference, it doesn't worth to create two reference files to have separate topics,
    # as the context manager will always clean up the topic
    topic_name = "virt2"
    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=f"{topic_name}-group",
    )
    with k.kafka_topic(
        k.get_admin_client(kafka_cluster), topic_name, config=topic_config
    ):
        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table}_consumer;
            {create_query};
            CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64, kafka_key String, topic String, offset UInt64, partition UInt64, timestamp Nullable(DateTime('UTC')), table_name String)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                SELECT *, _key as kafka_key, _topic as topic, _offset as offset, _partition as partition, _timestamp = 0 ? '1970-01-01 00:00:00' : toString(_timestamp) as timestamp, _table as table_name FROM test.{kafka_table};
        """)

        messages = []
        for i in range(50):
            messages.append(json.dumps({"key": i, "value": i}))
        k.kafka_produce(kafka_cluster, topic_name, messages, 0)

        def check_callback(result):
            return k.kafka_check_result(result, False, "test_kafka_virtual2.reference")

        result = instance.query_with_retry(
            f"SELECT kafka_key, key, topic, value, offset, partition, timestamp FROM test.{kafka_table}_view ORDER BY kafka_key, key",
            check_callback=check_callback,
        )

        k.kafka_check_result(result, True, "test_kafka_virtual2.reference")
        assert (
            instance.query(f"SELECT table_name, count() FROM test.{kafka_table}_view GROUP BY table_name")
            == f"{kafka_table}\t50\n"
        )

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
        """)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_produce_consume(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "insert2" + k.get_topic_postfix(create_query_generator)

    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=topic_name,
        format="TSV",
    )
    instance.query(f"""
        DROP TABLE IF EXISTS test.{kafka_table}_view;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer;
        {create_query};
        CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64)
            ENGINE = MergeTree
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
            SELECT * FROM test.{kafka_table};
    """)

    messages_num = 10000

    def insert():
        values = []
        for i in range(messages_num):
            values.append("({i}, {i})".format(i=i))
        values = ",".join(values)

        k.insert_with_retry(instance, values, table_name=kafka_table)

    threads = []
    threads_num = 16
    for _ in range(threads_num):
        threads.append(threading.Thread(target=insert))
    for thread in threads:
        time.sleep(random.uniform(0, 1))
        thread.start()

    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        expected_row_count = messages_num * threads_num
        result = instance.query_with_retry(
            f"SELECT count() FROM test.{kafka_table}_view",
            sleep_time=1,
            retry_count=20,
            check_callback=lambda result: int(result) == expected_row_count,
        )

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
        """)

        for thread in threads:
            thread.join()

        assert (
            int(result) == expected_row_count
        ), "ClickHouse lost some messages: {}".format(result)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_commit_on_block_write(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "block" + k.get_topic_postfix(create_query_generator)
    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=topic_name,
        settings={"kafka_max_block_size": 100},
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

    cancel = threading.Event()

    # We need to pass i as a reference. Simple integers are passed by value.
    # Making an array is probably the easiest way to "force pass by reference".
    i = [0]

    def produce(i):
        while not cancel.is_set():
            messages = []
            for _ in range(101):
                messages.append(json.dumps({"key": i[0], "value": i[0]}))
                i[0] += 1
            k.kafka_produce(kafka_cluster, topic_name, messages)

    kafka_thread = threading.Thread(target=produce, args=[i])
    kafka_thread.start()

    instance.query_with_retry(
        f"SELECT count() FROM test.{kafka_table}_view",
        sleep_time=1,
        check_callback=lambda res: int(res) >= 100,
    )

    # Stop the producer and join it first, so i[0] is the final message count
    # and no new messages arrive during the drop/recreate below.
    cancel.set()
    kafka_thread.join()

    # Wait until every produced message has reached the view.
    instance.query_with_retry(
        f"SELECT uniqExact(key) FROM test.{kafka_table}_view",
        sleep_time=1,
        retry_count=60,
        check_callback=lambda res: int(res) >= i[0],
    )

    # Wait for one full streaming cycle to finish after consumption. The
    # "stalled. Rescheduling" line is logged by threadFunc only after
    # streamToViews() returns, i.e. after offsets have been committed.
    stalled_count = int(
        instance.count_in_log(f"{kafka_table}.*stalled.*Rescheduling").strip()
    )
    instance.wait_for_log_line(
        f"{kafka_table}.*stalled.*Rescheduling",
        timeout=60,
        repetitions=stalled_count + 1,
    )

    # Offsets are now committed: dropping and recreating must not re-consume.
    instance.query(f"DROP TABLE test.{kafka_table} SYNC")
    instance.query(create_query)

    # Let the recreated consumer poll and stall, so any wrong offset would
    # show up as re-consumed duplicates in the view.
    stalled_count = int(
        instance.count_in_log(f"{kafka_table}.*stalled.*Rescheduling").strip()
    )
    instance.wait_for_log_line(
        f"{kafka_table}.*stalled.*Rescheduling",
        timeout=60,
        repetitions=stalled_count + 1,
    )

    result = int(instance.query(f"SELECT count() == uniqExact(key) FROM test.{kafka_table}_view"))

    instance.query(f"""
        DROP TABLE test.{kafka_table}_consumer;
        DROP TABLE test.{kafka_table}_view;
    """)

    assert result == 1, "Messages from kafka get duplicated!"


@pytest.mark.parametrize(
    "create_query_generator, log_line",
    [
        (k.generate_old_create_table_query, "Committed offset 2.*virt2_[01]"),
        (
            k.generate_new_create_table_query,
            r"Saved offset 2 for topic-partition \[virt2_[01]:[0-9]+",
        ),
    ],
)
def test_kafka_virtual_columns2(kafka_cluster, create_query_generator, log_line):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    log_line = f"{kafka_table}.*{log_line}"

    admin_client = k.get_admin_client(kafka_cluster)

    topic_config = {
        # default retention, since predefined timestamp_ms is used.
        "retention.ms": "-1",
    }
    thread_per_consumer = k.must_use_thread_per_consumer(create_query_generator)
    topic_name_0 = "virt2_0"
    topic_name_1 = "virt2_1"
    consumer_group = "virt2" + k.get_topic_postfix(create_query_generator)
    with k.kafka_topic(
        admin_client, topic_name_0, num_partitions=2, config=topic_config
    ):
        with k.kafka_topic(
            admin_client, topic_name_1, num_partitions=2, config=topic_config
        ):
            create_query = create_query_generator(
                kafka_table,
                "value UInt64",
                topic_list=f"{topic_name_0},{topic_name_1}",
                consumer_group=consumer_group,
                settings={
                    "kafka_num_consumers": 2,
                    "kafka_thread_per_consumer": thread_per_consumer,
                },
            )

            instance.query(
                f"""
                {create_query};

                CREATE MATERIALIZED VIEW test.{kafka_table}_view ENGINE=MergeTree ORDER BY tuple() AS
                SELECT value, _key, _topic, _partition, _offset, toUnixTimestamp(_timestamp), toUnixTimestamp64Milli(_timestamp_ms), _headers.name, _headers.value FROM test.{kafka_table};
                """
            )

            producer = k.get_kafka_producer(
                cluster.kafka_port,
                k.producer_serializer,
                key_serializer=k.producer_serializer,
            )

            producer.send(
                topic=topic_name_0,
                value=json.dumps({"value": 1}),
                partition=0,
                key="k1",
                timestamp_ms=1577836801001,
                headers=[("content-encoding", b"base64")],
            )
            producer.send(
                topic=topic_name_0,
                value=json.dumps({"value": 2}),
                partition=0,
                key="k2",
                timestamp_ms=1577836802002,
                headers=[
                    ("empty_value", b""),
                    ("", b"empty name"),
                    ("", b""),
                    ("repetition", b"1"),
                    ("repetition", b"2"),
                ],
            )
            producer.flush()

            producer.send(
                topic=topic_name_0,
                value=json.dumps({"value": 3}),
                partition=1,
                key="k3",
                timestamp_ms=1577836803003,
                headers=[("b", b"b"), ("a", b"a")],
            )
            producer.send(
                topic=topic_name_0,
                value=json.dumps({"value": 4}),
                partition=1,
                key="k4",
                timestamp_ms=1577836804004,
                headers=[("a", b"a"), ("b", b"b")],
            )
            producer.flush()

            producer.send(
                topic=topic_name_1,
                value=json.dumps({"value": 5}),
                partition=0,
                key="k5",
                timestamp_ms=1577836805005,
            )
            producer.send(
                topic=topic_name_1,
                value=json.dumps({"value": 6}),
                partition=0,
                key="k6",
                timestamp_ms=1577836806006,
            )
            producer.flush()

            producer.send(
                topic=topic_name_1,
                value=json.dumps({"value": 7}),
                partition=1,
                key="k7",
                timestamp_ms=1577836807007,
            )
            producer.send(
                topic=topic_name_1,
                value=json.dumps({"value": 8}),
                partition=1,
                key="k8",
                timestamp_ms=1577836808008,
            )
            producer.flush()

            instance.wait_for_log_line(log_line, repetitions=4)

            k.describe_consumer_group(kafka_cluster, consumer_group)

            result = instance.query(
                f"SELECT * FROM test.{kafka_table}_view ORDER BY value", ignore_error=True
            )

            expected = f"""\
        1	k1	{topic_name_0}	0	0	1577836801	1577836801001	['content-encoding']	['base64']
        2	k2	{topic_name_0}	0	1	1577836802	1577836802002	['empty_value','','','repetition','repetition']	['','empty name','','1','2']
        3	k3	{topic_name_0}	1	0	1577836803	1577836803003	['b','a']	['b','a']
        4	k4	{topic_name_0}	1	1	1577836804	1577836804004	['a','b']	['a','b']
        5	k5	{topic_name_1}	0	0	1577836805	1577836805005	[]	[]
        6	k6	{topic_name_1}	0	1	1577836806	1577836806006	[]	[]
        7	k7	{topic_name_1}	1	0	1577836807	1577836807007	[]	[]
        8	k8	{topic_name_1}	1	1	1577836808	1577836808008	[]	[]
        """

            assert TSV(result) == TSV(expected)

            instance.query(f"""
                DROP TABLE test.{kafka_table};
                DROP TABLE test.{kafka_table}_view;
            """)
            instance.rotate_logs()


@pytest.mark.parametrize("topic, interval", [("topic", 600), ("topic_logs", 701)])
def test_kafka_topic_section_names(kafka_cluster, topic, interval):
    # The named kafka_topic section selects consumer_hang, not the literal topic.
    # kafka_topic_logs is a legacy section for topic_logs only.
    table = f"kafka_{k.random_string(6)}"
    instance.query(
        k.generate_old_create_table_query(
            table, "key UInt64", topic_list=topic, consumer_group="test"
        )
    )
    instance.query(f"INSERT INTO test.{table} VALUES (1)")
    properties = instance.grep_in_log(f"{table}.*Producer set property")
    assert f"statistics.interval.ms:{interval}" in properties


@pytest.mark.parametrize(
    "create_query_generator",
    [
        k.generate_old_create_table_query,
        k.generate_new_create_table_query,
    ],
)
def test_kafka_producer_consumer_separate_settings(
    kafka_cluster, create_query_generator
):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.rotate_logs()
    instance.query(
        create_query_generator(
            kafka_table,
            "key UInt64",
            topic_list="separate_settings",
            consumer_group="test",
        )
    )

    # Let's create an mv to initialize the consumers
    instance.query(f"CREATE MATERIALIZED VIEW test.{kafka_table}_view ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM test.{kafka_table}")
    instance.wait_for_log_line(f"{kafka_table}.*Created #0 consumer")
    instance.query(f"DROP TABLE test.{kafka_table}_view")
    instance.query(f"INSERT INTO test.{kafka_table} VALUES (1)")

    assert instance.contains_in_log(f"{kafka_table}.*Kafka producer created")
    assert instance.contains_in_log(f"{kafka_table}.*Created #0 consumer")

    kafka_conf_warnings = instance.grep_in_log(f"{kafka_table}.*skips property")

    assert kafka_conf_warnings.strip() != ''

    for warn in kafka_conf_warnings.strip().split("\n"):
        # this setting was applied via old syntax and applied on both consumer
        # and producer configurations
        assert "heartbeat.interval.ms" in warn

    kafka_consumer_applied_properties = instance.grep_in_log(f"{kafka_table}.*Consumer set property")
    kafka_producer_applied_properties = instance.grep_in_log(f"{kafka_table}.*Producer set property")

    assert kafka_consumer_applied_properties is not None
    assert kafka_producer_applied_properties is not None

    # global settings should be applied for consumer and producer
    global_settings = {
        "debug": "topic,protocol,cgrp,consumer",
        "statistics.interval.ms": "600",
    }

    for name, value in global_settings.items():
        property_in_log = f"{name}:{value}"
        assert property_in_log in kafka_consumer_applied_properties
        assert property_in_log in kafka_producer_applied_properties

    settings_topic__separate_settings__consumer = {"session.timeout.ms": "6001"}

    for name, value in settings_topic__separate_settings__consumer.items():
        property_in_log = f"{name}:{value}"
        assert property_in_log in kafka_consumer_applied_properties
        assert property_in_log not in kafka_producer_applied_properties

    producer_settings = {"transaction.timeout.ms": "60001"}

    for name, value in producer_settings.items():
        property_in_log = f"{name}:{value}"
        assert property_in_log not in kafka_consumer_applied_properties
        assert property_in_log in kafka_producer_applied_properties

    # Should be ignored, because it is inside producer tag
    producer_legacy_syntax__topic_separate_settings = {"message.timeout.ms": "300001"}

    for name, value in producer_legacy_syntax__topic_separate_settings.items():
        property_in_log = f"{name}:{value}"
        assert property_in_log not in kafka_consumer_applied_properties
        assert property_in_log not in kafka_producer_applied_properties

    # Old syntax, applied on consumer and producer
    legacy_syntax__topic_separated_settings = {"heartbeat.interval.ms": "302"}

    for name, value in legacy_syntax__topic_separated_settings.items():
        property_in_log = f"{name}:{value}"
        assert property_in_log in kafka_consumer_applied_properties
        assert property_in_log in kafka_producer_applied_properties


@pytest.mark.parametrize(
    "create_query_generator",
    [
        k.generate_old_create_table_query,
        k.generate_new_create_table_query,
    ],
)
def test_kafka_password_not_logged(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    username = f"kafka_user_{suffix}"
    password = f"secret_kafka_password_{suffix}"

    instance.rotate_logs()
    instance.query(
        create_query_generator(
            kafka_table,
            "key UInt64",
            topic_list="password_not_logged",
            consumer_group="test",
            settings={
                "kafka_sasl_username": username,
                "kafka_sasl_password": password,
            },
        )
    )

    # Create an mv to initialize the consumers
    instance.query(f"CREATE MATERIALIZED VIEW test.{kafka_table}_view ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM test.{kafka_table}")
    instance.wait_for_log_line(f"{kafka_table}.*Created #0 consumer")
    instance.query(f"DROP TABLE test.{kafka_table}_view")
    instance.query(f"INSERT INTO test.{kafka_table} VALUES (1)")

    assert instance.contains_in_log(f"{kafka_table}.*Kafka producer created")

    # The property-logging loops ran for both the consumer and the producer,
    # but they hid the values of the sensitive properties. `sasl.username` is
    # hidden because it is in the list of the sensitive properties, not
    # because of the name.
    for client_type in ["Consumer", "Producer"]:
        for property_name in ["sasl.username", "sasl.password"]:
            assert instance.contains_in_log(
                f"{kafka_table}.*{client_type} set property {property_name}:\\[HIDDEN\\]"
            )
    # The username still appears in the logged CREATE TABLE text (only
    # kafka_sasl_password is masked there), so check only the password value.
    assert not instance.contains_in_log(password)

    instance.query(f"DROP TABLE test.{kafka_table}")


@pytest.mark.parametrize(
    "create_query_generator, log_line",
    [
        (k.generate_new_create_table_query, "Saved offset 5"),
        (k.generate_old_create_table_query, "Committed offset 5"),
    ],
)
def test_kafka_produce_key_timestamp(kafka_cluster, create_query_generator, log_line):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    log_line = f"{kafka_table}.*{log_line}"

    topic_name = "insert3"
    topic_config = {
        # default retention, since predefined timestamp_ms is used.
        "retention.ms": "-1",
    }

    with k.kafka_topic(
        k.get_admin_client(kafka_cluster), topic_name, config=topic_config
    ):
        writer_create_query = create_query_generator(
            f"{kafka_table}_writer",
            "key UInt64, value UInt64, _key String, _timestamp DateTime('UTC')",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="TSV",
        )
        reader_create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64, inserted_key String, inserted_timestamp DateTime('UTC')",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="TSV",
        )

        instance.query(
            f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table}_consumer;
            {writer_create_query};
            {reader_create_query};
            CREATE MATERIALIZED VIEW test.{kafka_table}_view ENGINE=MergeTree ORDER BY tuple() AS
                SELECT key, value, inserted_key, toUnixTimestamp(inserted_timestamp), _key, _topic, _partition, _offset, toUnixTimestamp(_timestamp) FROM test.{kafka_table};
        """
        )

        instance.query(f"INSERT INTO test.{kafka_table}_writer VALUES (1,1,'k1',toDateTime(1577836801))")
        instance.query(f"INSERT INTO test.{kafka_table}_writer VALUES (2,2,'k2',toDateTime(1577836802))")
        instance.query(f"INSERT INTO test.{kafka_table}_writer VALUES (3,3,'k3',toDateTime(1577836803)),(4,4,'k4',toDateTime(1577836804))")
        instance.query(f"INSERT INTO test.{kafka_table}_writer VALUES (5,5,'k5',toDateTime(1577836805))")

        instance.wait_for_log_line(log_line)

        expected = """\
    1	1	k1	1577836801	k1	insert3	0	0	1577836801
    2	2	k2	1577836802	k2	insert3	0	1	1577836802
    3	3	k3	1577836803	k3	insert3	0	2	1577836803
    4	4	k4	1577836804	k4	insert3	0	3	1577836804
    5	5	k5	1577836805	k5	insert3	0	4	1577836805
    """

        result = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_view ORDER BY value",
            ignore_error=True,
            retry_count=5,
            sleep_time=1,
            check_callback=lambda res: TSV(res) == TSV(expected),
        )

        assert TSV(result) == TSV(expected)


@pytest.mark.parametrize(
    "create_query_generator, log_line",
    [
        (k.generate_new_create_table_query, "Saved offset 2"),
        (k.generate_old_create_table_query, "Committed offset 2"),
    ],
)
def test_kafka_produce_virtual_columns_mapping(
    kafka_cluster, create_query_generator, log_line
):
    """
    With kafka_map_virtual_columns_on_write=1, columns named `_key`, `_timestamp`,
    `_headers.name` and `_headers.value` are mapped to the corresponding Kafka
    message fields and are not included in the message payload.
    """
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    log_line = f"{kafka_table}.*{log_line}"

    topic_name = f"insert_virtual_{suffix}"
    topic_config = {"retention.ms": "-1"}

    with k.kafka_topic(
        k.get_admin_client(kafka_cluster), topic_name, config=topic_config
    ):
        writer_create_query = create_query_generator(
            f"{kafka_table}_writer",
            "msg_value String, _key String, _timestamp DateTime('UTC'), `_headers.name` Array(String), `_headers.value` Array(String)",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="JSONEachRow",
            settings={"kafka_map_virtual_columns_on_write": 1},
        )
        reader_create_query = create_query_generator(
            kafka_table,
            "msg_value String",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="JSONEachRow",
        )

        instance.query(
            f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            {writer_create_query};
            {reader_create_query};
            CREATE MATERIALIZED VIEW test.{kafka_table}_view ENGINE=MergeTree ORDER BY tuple() AS
                SELECT
                    msg_value,
                    _key AS kafka_key,
                    toUnixTimestamp(_timestamp) AS kafka_timestamp,
                    _headers.name AS kafka_header_names,
                    _headers.value AS kafka_header_values
                FROM test.{kafka_table};
            """
        )

        # Row 1: full set of headers.
        instance.query(
            f"""INSERT INTO test.{kafka_table}_writer VALUES
                ('{{"a": 1}}', 'k1', toDateTime(1577836801), ['h1', 'h2'], ['v1', 'v2'])"""
        )
        # Row 2: empty headers.
        instance.query(
            f"""INSERT INTO test.{kafka_table}_writer VALUES
                ('{{"a": 2}}', 'k2', toDateTime(1577836802), [], [])"""
        )

        instance.wait_for_log_line(log_line)

        expected = """\
{"a": 1}	k1	1577836801	['h1','h2']	['v1','v2']
{"a": 2}	k2	1577836802	[]	[]
"""

        result = instance.query_with_retry(
            f"SELECT msg_value, kafka_key, kafka_timestamp, kafka_header_names, kafka_header_values FROM test.{kafka_table}_view ORDER BY kafka_key",
            ignore_error=True,
            retry_count=5,
            sleep_time=1,
            check_callback=lambda res: TSV(res) == TSV(expected),
        )

        assert TSV(result) == TSV(expected)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_new_create_table_query, k.generate_old_create_table_query],
)
def test_kafka_produce_virtual_columns_mapping_one_sided_headers(
    kafka_cluster, create_query_generator
):
    """
    With kafka_map_virtual_columns_on_write=1, headers are mapped to Kafka
    metadata only when both `_headers.name` and `_headers.value` are present.
    A schema that has only one of them must keep that column in the message
    payload instead of silently dropping it.
    """
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = f"insert_virtual_one_sided_{suffix}"
    topic_config = {"retention.ms": "-1"}

    with k.kafka_topic(
        k.get_admin_client(kafka_cluster), topic_name, config=topic_config
    ):
        writer_create_query = create_query_generator(
            f"{kafka_table}_writer",
            "msg_value String, `_headers.name` Array(String)",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="JSONEachRow",
            settings={"kafka_map_virtual_columns_on_write": 1},
        )

        instance.query(
            f"""
            {writer_create_query};
            INSERT INTO test.{kafka_table}_writer VALUES
                ('{{"a": 1}}', ['only_name']);
            """
        )

        messages = k.kafka_consume_with_retry(kafka_cluster, topic_name, 1)
        assert len(messages) == 1

        # `_headers.name` must remain in the JSON payload because there is no
        # corresponding `_headers.value` column to pair with for Kafka headers.
        payload = json.loads(messages[0])
        assert payload == {"msg_value": '{"a": 1}', "_headers.name": ["only_name"]}


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_insert_avro(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)
    topic_config = {
        # default retention, since predefined timestamp_ms is used.
        "retention.ms": "-1",
    }
    topic_name = "avro1" + k.get_topic_postfix(create_query_generator)
    with k.kafka_topic(admin_client, topic_name, config=topic_config):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64, _timestamp DateTime('UTC')",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="Avro",
        )
        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table};
            {create_query}
        """)

        instance.query(
            f"INSERT INTO test.{kafka_table} select number*10 as key, number*100 as value, 1636505534 as _timestamp from numbers(4) SETTINGS output_format_avro_rows_in_file = 2, output_format_avro_codec = 'deflate'"
        )

        message_count = 2
        messages = k.kafka_consume_with_retry(
            kafka_cluster,
            topic_name,
            message_count,
            need_decode=False,
            timestamp=1636505534,
        )

        result = ""
        for a_message in messages:
            result += k.decode_avro(a_message) + "\n"

        expected_result = """{'key': 0, 'value': 0, '_timestamp': 1636505534}
{'key': 10, 'value': 100, '_timestamp': 1636505534}

{'key': 20, 'value': 200, '_timestamp': 1636505534}
{'key': 30, 'value': 300, '_timestamp': 1636505534}

"""
        assert result == expected_result


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_insert_avro_table_rows_in_file(kafka_cluster, create_query_generator):
    # `output_format_avro_rows_in_file` in the table's `SETTINGS` overrides
    # `kafka_max_rows_per_message` on `INSERT`, like the same query setting.
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)
    topic_name = f"avro_table_rows_in_file_{suffix}" + k.get_topic_postfix(
        create_query_generator
    )
    with k.kafka_topic(admin_client, topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="Avro",
            settings={
                "kafka_max_rows_per_message": 4,
                "output_format_avro_rows_in_file": 2,
            },
        )
        instance.query(create_query)

        instance.query(
            f"INSERT INTO test.{kafka_table} SELECT number * 10, number * 100 FROM numbers(4)"
        )

        messages = k.kafka_consume_with_retry(
            kafka_cluster, topic_name, 2, need_decode=False
        )
        assert [k.decode_avro(message) for message in messages] == [
            "{'key': 0, 'value': 0}\n{'key': 10, 'value': 100}\n",
            "{'key': 20, 'value': 200}\n{'key': 30, 'value': 300}\n",
        ]

        instance.query(f"DROP TABLE test.{kafka_table}")


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_produce_consume_avro(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "insert_avro" + k.get_topic_postfix(create_query_generator)
    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        num_rows = 75

        writer_create_query = create_query_generator(
            f"{kafka_table}_writer",
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="Avro",
        )

        reader_create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="Avro",
        )

        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table};
            DROP TABLE IF EXISTS test.{kafka_table}_writer;

            {writer_create_query};
            {reader_create_query};

            CREATE MATERIALIZED VIEW test.{kafka_table}_view ENGINE=MergeTree ORDER BY tuple() AS
                SELECT key, value FROM test.{kafka_table};
        """)

        instance.query(
            f"INSERT INTO test.{kafka_table}_writer select number*10 as key, number*100 as value from numbers({num_rows}) SETTINGS output_format_avro_rows_in_file = 7".format(
                num_rows=num_rows
            )
        )

        instance.wait_for_log_line(
            f"{kafka_table}.*Committed offset {{offset}}".format(offset=math.ceil(num_rows / 7))
        )

        expected_num_rows = instance.query(
            f"SELECT COUNT(1) FROM test.{kafka_table}_view", ignore_error=True
        )
        assert int(expected_num_rows) == num_rows

        expected_max_key = instance.query(
            f"SELECT max(key) FROM test.{kafka_table}_view", ignore_error=True
        )
        assert int(expected_max_key) == (num_rows - 1) * 10


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_flush_by_time(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)
    topic_name = "flush_by_time" + k.get_topic_postfix(create_query_generator)

    with k.kafka_topic(admin_client, topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            settings={
                "kafka_max_block_size": 100,
            },
        )
        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table}_consumer;

            {create_query};

            CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64, ts DateTime64(3) MATERIALIZED now64(3))
                ENGINE = MergeTree()
                ORDER BY key;
        """)

        cancel = threading.Event()

        # Reuse one producer: `k.kafka_produce` opens a new connection per call,
        # and a single broker-version probe there can cost seconds, which is
        # enough to miss the row count asserted below.
        producer = k.get_kafka_producer(
            kafka_cluster.kafka_port, k.producer_serializer, retries=15
        )

        def produce():
            while not cancel.is_set():
                producer.send(
                    topic=topic_name, value=json.dumps({"key": 0, "value": 0})
                )
                producer.flush()
                time.sleep(0.8)

        kafka_thread = threading.Thread(target=produce)
        kafka_thread.start()

        instance.query(f"""
            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                SELECT * FROM test.{kafka_table};
        """)

        # By default the flush timeout should be 7.5 seconds => 18 seconds should be enough for 2 flushes, but not for 3
        time.sleep(18)

        result = instance.query(f"SELECT uniqExact(ts), count() >= 15 FROM test.{kafka_table}_view")

        cancel.set()
        kafka_thread.join()
        producer.close()

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
        """)

        assert TSV(result) == TSV("2	1")


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_large_header_of_many_rows(kafka_cluster, create_query_generator):
    # With a copy for each row, `_headers.name` alone takes 15 GB, and `_headers.value` too. The limit of the container is 12 GB.
    rows = 150000
    header_size = 100000
    kafka_table = f"kafka_{k.random_string(6)}"
    topic_name = "large_header" + k.get_topic_postfix(create_query_generator)

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        producer = k.get_kafka_producer(kafka_cluster.kafka_port)
        for _ in range(100):
            producer.send(topic_name, struct.pack("<I", 0))
        producer.send(
            topic_name,
            struct.pack(f"<{rows}I", *range(rows)),
            headers=[("n" * header_size, b"1"), ("large", b"x" * header_size)],
        )
        producer.flush()
        producer.close()

        create_query = create_query_generator(
            kafka_table,
            "key UInt32",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="RowBinary",
            settings={"kafka_max_block_size": 1000000, "kafka_flush_interval_ms": 3000},
        )
        instance.query(f"""
            {create_query};
            CREATE TABLE test.{kafka_table}_destination (key UInt32, name UInt64, value UInt64, value_from_map UInt64)
                ENGINE = MergeTree ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_view TO test.{kafka_table}_destination AS
                SELECT
                    key,
                    length(_headers.name[1]) AS name,
                    length(_headers.value[indexOf(_headers.name, 'large')]) AS value,
                    length(mapFromArrays(_headers.name, _headers.value)['large']) AS value_from_map
                FROM test.{kafka_table};
        """)

        expected = f"0\t0\t0\t100\n{header_size}\t{header_size}\t{header_size}\t{rows}\n"
        result = instance.query_with_retry(
            f"SELECT name, value, value_from_map, count() FROM test.{kafka_table}_destination GROUP BY ALL ORDER BY ALL",
            check_callback=lambda current: current == expected,
            retry_count=60,
            sleep_time=1,
        )
        assert result == expected

        instance.query(f"""
            DROP TABLE test.{kafka_table}_view;
            DROP TABLE test.{kafka_table} SYNC;
            DROP TABLE test.{kafka_table}_destination;
        """)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_headers_of_many_rows_in_union(kafka_cluster, create_query_generator):
    kafka_table = f"kafka_{k.random_string(6)}"
    topic_name = "headers_union" + k.get_topic_postfix(create_query_generator)

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            settings={"kafka_flush_interval_ms": 1000},
        )
        instance.query(f"""
            {create_query};
            CREATE TABLE test.{kafka_table}_destination (key UInt64, names Array(String), values Array(String))
                ENGINE = MergeTree ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_view TO test.{kafka_table}_destination AS
                SELECT key, names, values
                FROM
                (
                    SELECT key, _headers.name AS names, _headers.value AS values FROM test.{kafka_table}
                    UNION ALL
                    SELECT key, ['no'] AS names, ['no'] AS values FROM test.{kafka_table} WHERE key > 4
                );
        """)

        producer = k.get_kafka_producer(kafka_cluster.kafka_port, k.producer_serializer)
        producer.send(
            topic_name,
            "\n".join(json.dumps({"key": key}) for key in (1, 2, 3)),
            headers=[("a", b"1"), ("b", b"2")],
        )
        producer.send(topic_name, json.dumps({"key": 4}))
        producer.flush()
        producer.close()

        with_headers = "['a','b']\t['1','2']"
        expected = f"1\t{with_headers}\n2\t{with_headers}\n3\t{with_headers}\n4\t[]\t[]\n"
        result = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_destination ORDER BY key",
            check_callback=lambda current: current == expected,
            retry_count=60,
            sleep_time=0.5,
        )
        assert result == expected

        instance.query(f"""
            DROP TABLE test.{kafka_table}_view;
            DROP TABLE test.{kafka_table} SYNC;
            DROP TABLE test.{kafka_table}_destination;
        """)
