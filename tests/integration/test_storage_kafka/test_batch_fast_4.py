"""Quick tests, faster than 30 seconds"""

import json
import logging
import time

import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV, assert_eq_with_retry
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
def test_block_based_formats_1(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "pretty_space" + k.get_topic_postfix(create_query_generator)

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="PrettySpace",
        )
        instance.query(
            f"""
            DROP TABLE IF EXISTS test.{kafka_table};

            {create_query};

            INSERT INTO test.{kafka_table} SELECT number * 10 as key, number * 100 as value FROM numbers(5) settings max_block_size=2, optimize_trivial_insert_select=0, output_format_pretty_color=1, output_format_pretty_row_numbers=0;
        """
        )

        message_count = 3
        messages = k.kafka_consume_with_retry(kafka_cluster, topic_name, message_count)
        assert len(messages) == 3

        data = []
        for message in messages:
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


def test_system_kafka_consumers_rebalance(kafka_cluster, max_retries=15):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    # based on test_kafka_consumer_hang2
    admin_client = k.get_admin_client(kafka_cluster)

    producer = k.get_kafka_producer(
        cluster.kafka_port,
        k.producer_serializer,
        key_serializer=k.producer_serializer,
    )

    topic = "system_kafka_cons2"
    k.kafka_create_topic(admin_client, topic, num_partitions=2)

    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}2;

        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = '{topic}',
                     kafka_group_name = '{topic}',
                     kafka_commit_on_select = 1,
                     kafka_format = 'JSONEachRow';

        CREATE TABLE test.{kafka_table}2 (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = '{topic}',
                     kafka_commit_on_select = 1,
                     kafka_group_name = '{topic}',
                     kafka_format = 'JSONEachRow';
        """
    )

    producer.send(topic=topic, value=json.dumps({"key": 1, "value": 1}), partition=0)
    producer.send(topic=topic, value=json.dumps({"key": 11, "value": 11}), partition=1)
    producer.flush()

    # first consumer subscribe the topic, try to poll some data, and go to rest
    instance.query(f"SELECT * FROM test.{kafka_table}")

    # second consumer do the same leading to rebalance in the first
    # consumer, try to poll some data
    instance.query(f"SELECT * FROM test.{kafka_table}2")

    producer.send(topic=topic, value=json.dumps({"key": 1, "value": 1}), partition=0)
    producer.send(topic=topic, value=json.dumps({"key": 10, "value": 10}), partition=1)
    producer.flush()

    instance.query(f"SELECT * FROM test.{kafka_table}")
    instance.query(f"SELECT * FROM test.{kafka_table}2")
    instance.query(f"SELECT * FROM test.{kafka_table}")
    instance.query(f"SELECT * FROM test.{kafka_table}2")

    result_system_kafka_consumers = instance.query(
        f"""
        create or replace function stable_timestamp as
          (d)->multiIf(d==toDateTime('1970-01-01 00:00:00'), 'never', abs(dateDiff('second', d, now())) < 30, 'now', toString(d));
        SELECT database, table, length(consumer_id), assignments.topic, assignments.partition_id,
          assignments.current_offset,
          if(length(exceptions.time)>0, exceptions.time[1]::String, 'never') as last_exception_time_,
          if(length(exceptions.text)>0, exceptions.text[1], 'no exception') as last_exception_,
          stable_timestamp(last_poll_time) as last_poll_time_, stable_timestamp(last_commit_time) as last_commit_time_,
          num_commits, stable_timestamp(last_rebalance_time) as last_rebalance_time_,
          num_rebalance_revocations, num_rebalance_assignments, is_currently_used
          FROM system.kafka_consumers WHERE database='test' and table IN ('{kafka_table}', '{kafka_table}2') format Vertical;
        """
    )
    logging.debug(f"result_system_kafka_consumers: {result_system_kafka_consumers}")
    assert (
        result_system_kafka_consumers
        == f"""Row 1:
──────
database:                   test
table:                      {kafka_table}
length(consumer_id):        74
assignments.topic:          ['system_kafka_cons2']
assignments.partition_id:   [0]
assignments.current_offset: [2]
last_exception_time_:       never
last_exception_:            no exception
last_poll_time_:            now
last_commit_time_:          now
num_commits:                2
last_rebalance_time_:       now
num_rebalance_revocations:  1
num_rebalance_assignments:  2
is_currently_used:          0

Row 2:
──────
database:                   test
table:                      {kafka_table}2
length(consumer_id):        75
assignments.topic:          ['system_kafka_cons2']
assignments.partition_id:   [1]
assignments.current_offset: [2]
last_exception_time_:       never
last_exception_:            no exception
last_poll_time_:            now
last_commit_time_:          now
num_commits:                1
last_rebalance_time_:       never
num_rebalance_revocations:  0
num_rebalance_assignments:  1
is_currently_used:          0
"""
    )

    instance.query(f"DROP TABLE test.{kafka_table}")
    instance.query(f"DROP TABLE test.{kafka_table}2")

    k.kafka_delete_topic(admin_client, topic)


def test_system_kafka_consumers_rebalance_mv(kafka_cluster, max_retries=15):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)

    producer = k.get_kafka_producer(
        cluster.kafka_port,
        k.producer_serializer,
        key_serializer=k.producer_serializer,
    )

    topic = "system_kafka_cons_mv"
    k.kafka_create_topic(admin_client, topic, num_partitions=2)

    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}2;
        DROP TABLE IF EXISTS test.{kafka_table}_persistent;
        DROP TABLE IF EXISTS test.{kafka_table}_persistent2;

        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = '{topic}',
                     kafka_group_name = '{topic}',
                     kafka_commit_on_select = 1,
                     kafka_format = 'JSONEachRow';

        CREATE TABLE test.{kafka_table}2 (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = '{topic}',
                     kafka_commit_on_select = 1,
                     kafka_group_name = '{topic}',
                     kafka_format = 'JSONEachRow';

        CREATE TABLE test.{kafka_table}_persistent (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE TABLE test.{kafka_table}_persistent2 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;

        CREATE MATERIALIZED VIEW test.persistent_{kafka_table}_mv TO test.{kafka_table}_persistent AS
        SELECT key, value
        FROM test.{kafka_table};

        CREATE MATERIALIZED VIEW test.persistent_{kafka_table}_mv2 TO test.{kafka_table}_persistent2 AS
        SELECT key, value
        FROM test.{kafka_table}2;
        """
    )

    producer.send(topic=topic, value=json.dumps({"key": 1, "value": 1}), partition=0)
    producer.send(topic=topic, value=json.dumps({"key": 11, "value": 11}), partition=1)

    expected = f"""Row 1:
──────
table: {kafka_table}
value: consumer
"""
    result_rdkafka_stat = instance.query_with_retry(
        f"""
        SELECT table, JSONExtractString(rdkafka_stat, 'type') AS value
        FROM system.kafka_consumers WHERE database='test' and table = '{kafka_table}' format Vertical;
        """,
        check_callback=lambda result: result == expected,
        retry_count=60,
        sleep_time=0.5,
    )
    assert result_rdkafka_stat == expected

    instance.query(f"DROP TABLE test.{kafka_table}")
    instance.query(f"DROP TABLE test.{kafka_table}2")
    instance.query(f"DROP TABLE test.{kafka_table}_persistent")
    instance.query(f"DROP TABLE test.{kafka_table}_persistent2")
    instance.query(f"DROP TABLE test.persistent_{kafka_table}_mv")
    instance.query(f"DROP TABLE test.persistent_{kafka_table}_mv2")

    k.kafka_delete_topic(admin_client, topic)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_multiple_read_in_materialized_views(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "multiple_read_from_mv" + k.get_topic_postfix(create_query_generator)

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        create_query = create_query_generator(
            f"{kafka_table}_multiple_read_input",
            "id Int64",
            topic_list=topic_name,
            consumer_group=topic_name,
        )
        instance.query(
            f"""
            DROP TABLE IF EXISTS test.{kafka_table}_multiple_read_input SYNC;
            DROP TABLE IF EXISTS test.{kafka_table}_multiple_read_table;
            DROP TABLE IF EXISTS test.{kafka_table}_multiple_read_mv;

            {create_query};

            CREATE TABLE test.{kafka_table}_multiple_read_table (id Int64)
            ENGINE = MergeTree
            ORDER BY id;


            CREATE MATERIALIZED VIEW test.{kafka_table}_multiple_read_mv TO test.{kafka_table}_multiple_read_table AS
            SELECT id
            FROM test.{kafka_table}_multiple_read_input
            WHERE id NOT IN (
                SELECT id
                FROM test.{kafka_table}_multiple_read_table
                WHERE id IN (
                    SELECT id
                    FROM test.{kafka_table}_multiple_read_input
                )
            );
            """
        )

        k.kafka_produce(
            kafka_cluster, topic_name, [json.dumps({"id": 42}), json.dumps({"id": 43})]
        )

        expected_result = "42\n43\n"
        res = instance.query_with_retry(
            f"SELECT id FROM test.{kafka_table}_multiple_read_table ORDER BY id",
            check_callback=lambda res: res == expected_result,
        )
        assert res == expected_result

        # Verify that the query deduplicates the records as it meant to be
        messages = []
        for _ in range(0, 10):
            messages.append(json.dumps({"id": 42}))
            messages.append(json.dumps({"id": 43}))

        messages.append(json.dumps({"id": 44}))

        k.kafka_produce(kafka_cluster, topic_name, messages)

        expected_result = "42\n43\n44\n"
        res = instance.query_with_retry(
            f"SELECT id FROM test.{kafka_table}_multiple_read_table ORDER BY id",
            check_callback=lambda res: res == expected_result,
        )
        assert res == expected_result

        instance.query(
            f"""
            DROP TABLE test.{kafka_table}_multiple_read_input;
            DROP TABLE test.{kafka_table}_multiple_read_table;
            DROP TABLE test.{kafka_table}_multiple_read_mv;
            """
        )


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_null_message(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "null_message"

    instance.query(
        f"""
        DROP TABLE IF EXISTS test.null_message_{kafka_table}_view;
        DROP TABLE IF EXISTS test.null_message_{kafka_table}_consumer;
        DROP TABLE IF EXISTS test.null_message_{kafka_table};

        {create_query_generator(f"null_message_{kafka_table}", "value UInt64", topic_list=topic_name, consumer_group="mv")};
        CREATE TABLE test.null_message_{kafka_table}_view (value UInt64)
            ENGINE = MergeTree()
            ORDER BY value;
        CREATE MATERIALIZED VIEW test.null_message_{kafka_table}_consumer TO test.null_message_{kafka_table}_view AS
            SELECT * FROM test.null_message_{kafka_table};
    """
    )

    message_key_values = []
    for i in range(5):
        # Here the key is key for Kafka message
        message = json.dumps({"value": i}) if i != 3 else None
        message_key_values.append({"key": f"{i}".encode(), "message": message})

    producer = k.get_kafka_producer(kafka_cluster.kafka_port, k.producer_serializer, 15)
    for message_kv in message_key_values:
        producer.send(
            topic=topic_name, key=message_kv["key"], value=message_kv["message"]
        )
        producer.flush()

    expected = TSV(
        """
0
1
2
4
"""
    )
    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        result = instance.query_with_retry(
            f"SELECT * FROM test.null_message_{kafka_table}_view",
            check_callback=lambda res: TSV(res) == expected,
        )

        assert expected == TSV(result)

        instance.query(f"""
            DROP TABLE test.null_message_{kafka_table}_consumer SYNC;
            DROP TABLE test.null_message_{kafka_table}_view;
            DROP TABLE test.null_message_{kafka_table} SYNC;
        """)


def test_kafka_json_type(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    # Check that matview does respect Kafka SETTINGS
    k.kafka_produce(
        kafka_cluster,
        "test_json_type",
        [
            '{"a" : 1}',
            '{"a" : 2}',
        ],
    )

    instance.query(
        f"""
        CREATE TABLE test.dst (
            a Int64,
        )
        ENGINE = MergeTree()
        ORDER BY tuple();

        CREATE TABLE test.{kafka_table} (data JSON)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'test_json_type',
                     kafka_group_name = 'test_json_type',
                     kafka_format = 'JSONAsObject',
                     kafka_row_delimiter = '\\n',
                     kafka_flush_interval_ms=1000;

        CREATE MATERIALIZED VIEW test.{kafka_table}_mv TO test.dst AS
        SELECT
            data.a::Int64 as a
        FROM test.{kafka_table};
        """
    )

    while int(instance.query("SELECT count() FROM test.dst")) < 2:
        time.sleep(1)

    result = instance.query("SELECT * FROM test.dst ORDER BY a;")

    instance.query(
        f"""
        DROP TABLE test.dst;
        DROP TABLE test.{kafka_table}_mv;
        DROP TABLE test.{kafka_table};
    """
    )

    expected = """\
1
2
"""
    assert TSV(result) == TSV(expected)


def test_kafka_assigned_partitions(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)
    topic_name = "assigned_partitions"
    num_partitions = 4
    k.kafka_create_topic(admin_client, topic_name, num_partitions=num_partitions)

    metrics_before = instance.query(
            """
            SELECT
                anyIf(value, metric = 'KafkaAssignedPartitions') AS KafkaAssignedPartitions,
                anyIf(value, metric = 'KafkaConsumersWithAssignment') AS KafkaConsumersWithAssignment
            FROM system.metrics;
            """
        )
    metrics_before_numeric = [int(x) for x in metrics_before.strip().split('\t')]

    instance.query(
        f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = '{topic_name}',
                     kafka_group_name = '{topic_name}',
                     kafka_format = 'JSONEachRow',
                     kafka_num_consumers = 8;
        CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64) ENGINE = Memory();
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS SELECT * FROM test.{kafka_table};
        """
    )

    assert_eq_with_retry(
        instance,
        "SELECT value FROM system.metrics WHERE metric = 'KafkaAssignedPartitions'",
        str(metrics_before_numeric[0] + num_partitions),
    )

    instance.query(f"DROP TABLE test.{kafka_table}_consumer SYNC")
    instance.query(f"DROP TABLE test.{kafka_table}_view SYNC")
    instance.query(f"DROP TABLE test.{kafka_table} SYNC")

    assert_eq_with_retry(
        instance,
        """
            SELECT
                anyIf(value, metric = 'KafkaAssignedPartitions') AS KafkaAssignedPartitions,
                anyIf(value, metric = 'KafkaConsumersWithAssignment') AS KafkaConsumersWithAssignment
            FROM system.metrics
        """,
        metrics_before,
    )

@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_consumer_reschedule_validation(kafka_cluster, create_query_generator):
    """
    Test that kafka_consumer_reschedule_ms is properly validated against
    kafka_consumers_pool_ttl_ms (reschedule_ms < pool_ttl_ms).
    """
    suffix = k.random_string(6)
    kafka_table = f"kafka_reschedule_invalid_{suffix}"
    topic_name = f"test_reschedule_validation_{suffix}"

    # Should fail: reschedule_ms > pool_ttl_ms
    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=topic_name,
        settings={
            "kafka_consumers_pool_ttl_ms": 1000,
            "kafka_consumer_reschedule_ms": 2000,  # Invalid: greater than TTL
        },
    )
    with pytest.raises(
        QueryRuntimeException,
        match=r".*kafka_consumers_pool_ttl_ms.*cannot be less than.*kafka_consumer_reschedule_ms.*"
    ):
        instance.query(create_query)

    # Should succeed: reschedule_ms < pool_ttl_ms
    kafka_table_valid = f"kafka_reschedule_valid_{suffix}"
    create_query = create_query_generator(
        kafka_table_valid,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=f"{topic_name}_valid",
        settings={
            "kafka_consumers_pool_ttl_ms": 10000,
            "kafka_consumer_reschedule_ms": 100,  # Valid
        },
    )
    instance.query(create_query)


def test_message_queue_disable_insertion(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"message_queue_disable_insertion_{suffix}"
    topic_name = f"disable_insertion_{suffix}"

    # Verify the setting defaults to false
    assert (
        "false"
        == instance.query(
            "SELECT getServerSetting('message_queue_disable_insertion')"
        ).strip()
    )

    config_changed = False
    try:
        # Enable message_queue_disable_insertion via config replacement + restart
        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<message_queue_disable_insertion>0</message_queue_disable_insertion>",
            "<message_queue_disable_insertion>1</message_queue_disable_insertion>",
        )
        config_changed = True
        instance.restart_clickhouse()

        assert (
            "true"
            == instance.query(
                "SELECT getServerSetting('message_queue_disable_insertion')"
            ).strip()
        )

        # Create Kafka table, destination MergeTree table, and MV
        instance.query(
            f"""
            CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                         kafka_topic_list = '{topic_name}',
                         kafka_group_name = '{topic_name}',
                         kafka_format = 'JSONEachRow',
                         kafka_flush_interval_ms = 1000;
            CREATE TABLE test.{kafka_table}_dst (key UInt64, value UInt64)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_mv TO test.{kafka_table}_dst AS
                SELECT * FROM test.{kafka_table};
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

        # Produce messages while insertion is disabled
        messages = [json.dumps({"key": i, "value": i}) for i in range(10)]
        k.kafka_produce(kafka_cluster, topic_name, messages)

        # Wait a bit — no rows should appear because insertion is disabled
        time.sleep(10)
        assert 0 == int(
            instance.query(f"SELECT count() FROM test.{kafka_table}_dst")
        )

        for pattern, count in error_counts.items():
            assert count == int(instance.count_in_log(pattern))
        assert 0 == int(
            instance.query(
                f"SELECT coalesce(sum(length(exceptions.text)), 0) "
                f"FROM system.kafka_consumers WHERE database = 'test' AND table = '{kafka_table}'"
            )
        )
        assert 0 == int(
            instance.query(
                f"SELECT coalesce(sum(num_rebalance_assignments), 0) "
                f"FROM system.kafka_consumers WHERE database = 'test' AND table = '{kafka_table}'"
            )
        )

        # Direct INSERT INTO the Kafka table (producer write) must still work
        instance.query(
            f"INSERT INTO test.{kafka_table} FORMAT JSONEachRow"
            ' {"key": 999, "value": 999}'
        )

        # Re-enable insertion
        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<message_queue_disable_insertion>1</message_queue_disable_insertion>",
            "<message_queue_disable_insertion>0</message_queue_disable_insertion>",
        )
        instance.restart_clickhouse()
        config_changed = False

        assert (
            "false"
            == instance.query(
                "SELECT getServerSetting('message_queue_disable_insertion')"
            ).strip()
        )

        # Rows should now flow through (10 original + 1 from direct INSERT)
        expected_rows = 11
        for _ in range(100):
            count = int(
                instance.query(f"SELECT count() FROM test.{kafka_table}_dst")
            )
            if count == expected_rows:
                break
            time.sleep(1)

        assert expected_rows == int(
            instance.query(f"SELECT count() FROM test.{kafka_table}_dst")
        )
    finally:
        if config_changed:
            instance.replace_in_config(
                "/etc/clickhouse-server/config.d/disable_insertion.xml",
                "<message_queue_disable_insertion>1</message_queue_disable_insertion>",
                "<message_queue_disable_insertion>0</message_queue_disable_insertion>",
            )
            instance.restart_clickhouse()
        instance.query(
            f"""
            DROP TABLE IF EXISTS test.{kafka_table}_mv;
            DROP TABLE IF EXISTS test.{kafka_table}_dst;
            DROP TABLE IF EXISTS test.{kafka_table};
        """
        )


@pytest.mark.parametrize("keeper", [False, True])
def test_disable_insertion_and_mutation_disables_message_queue_insertion(
    kafka_cluster, keeper
):
    suffix = k.random_string(6)
    engine = "kafka2" if keeper else "kafka"
    kafka_table = f"disable_insertion_and_mutation_{engine}_{suffix}"
    topic_name = f"disable_insertion_and_mutation_{suffix}"
    keeper_settings = (
        f", kafka_keeper_path = '/clickhouse/kafka2/{kafka_table}', kafka_replica_name = 'r1'"
        if keeper
        else ""
    )

    config_changed = False
    try:
        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<disable_insertion_and_mutation>0</disable_insertion_and_mutation>",
            "<disable_insertion_and_mutation>1</disable_insertion_and_mutation>",
        )
        config_changed = True
        # `disable_insertion_and_mutation` is a startup-only server setting.
        instance.restart_clickhouse()

        assert (
            "true"
            == instance.query(
                "SELECT getServerSetting('disable_insertion_and_mutation')"
            ).strip()
        )
        assert (
            "true"
            == instance.query(
                "SELECT getServerSetting('message_queue_disable_insertion')"
            ).strip()
        )

        instance.query(
            f"""
            CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                         kafka_topic_list = '{topic_name}',
                         kafka_group_name = '{topic_name}',
                         kafka_format = 'JSONEachRow',
                         kafka_flush_interval_ms = 1000{keeper_settings};
            CREATE TABLE test.{kafka_table}_dst (key UInt64, value UInt64)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_mv TO test.{kafka_table}_dst AS
                SELECT * FROM test.{kafka_table};
            """,
            settings=(
                {"allow_kafka_offsets_storage_in_keeper": 1}
                if keeper
                else {}
            ),
        )

        if keeper:
            zk = kafka_cluster.get_kazoo_client("zoo1")
            assert (
                zk.exists(f"/clickhouse/kafka2/{kafka_table}/replicas/r1") is None
            )
        else:
            # Disabled streaming storages must remain registered so they can be renamed.
            instance.query(
                f"RENAME TABLE test.{kafka_table} TO test.{kafka_table}_renamed"
            )
            instance.query(
                f"RENAME TABLE test.{kafka_table}_renamed TO test.{kafka_table}"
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
        k.kafka_produce(kafka_cluster, topic_name, messages)

        instance.query(
            f"INSERT INTO test.{kafka_table} FORMAT JSONEachRow"
            ' {"key": 999, "value": 999}'
        )

        time.sleep(10)
        assert 0 == int(
            instance.query(f"SELECT count() FROM test.{kafka_table}_dst")
        )
        for pattern, count in error_counts.items():
            assert count == int(instance.count_in_log(pattern))
        assert 0 == int(
            instance.query(
                f"SELECT coalesce(sum(length(exceptions.text)), 0) "
                f"FROM system.kafka_consumers WHERE database = 'test' AND table = '{kafka_table}'"
            )
        )
        assert 0 == int(
            instance.query(
                f"SELECT coalesce(sum(num_rebalance_assignments), 0) "
                f"FROM system.kafka_consumers WHERE database = 'test' AND table = '{kafka_table}'"
            )
        )

        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<disable_insertion_and_mutation>1</disable_insertion_and_mutation>",
            "<disable_insertion_and_mutation>0</disable_insertion_and_mutation>",
        )
        instance.restart_clickhouse()
        config_changed = False

        assert 11 == int(
            instance.query_with_retry(
                f"SELECT count() FROM test.{kafka_table}_dst",
                check_callback=lambda result: int(result) == 11,
                retry_count=100,
            )
        )
    finally:
        if config_changed:
            instance.replace_in_config(
                "/etc/clickhouse-server/config.d/disable_insertion.xml",
                "<disable_insertion_and_mutation>1</disable_insertion_and_mutation>",
                "<disable_insertion_and_mutation>0</disable_insertion_and_mutation>",
            )
            instance.restart_clickhouse()
        instance.query(
            f"""
            DROP TABLE IF EXISTS test.{kafka_table}_mv;
            DROP TABLE IF EXISTS test.{kafka_table}_dst;
            DROP TABLE IF EXISTS test.{kafka_table};
            """
        )


def test_kafka2_commit_on_select_semantics(kafka_cluster):
    """Test that kafka_commit_on_select controls whether offsets are committed after direct SELECT."""

    suffix = k.random_string(6)

    # --- Test 1: kafka_commit_on_select = 1 (offsets committed, no re-read) ---
    topic_commit = f"test_commit_on_select_{suffix}"
    kafka_table_commit = f"kafka_commit_{suffix}"

    messages = [json.dumps({"key": i, "value": i}) for i in range(5)]
    k.kafka_produce(kafka_cluster, topic_commit, messages)

    instance.query(
        k.generate_new_create_table_query(
            kafka_table_commit,
            "key UInt64, value UInt64",
            topic_list=topic_commit,
            consumer_group=f"cg_commit_{suffix}",
            settings={"kafka_commit_on_select": 1},
        )
    )

    # First SELECT should consume all 5 messages
    result = ""
    retries = 50
    while retries > 0:
        result += instance.query(
            f"SELECT key, value FROM test.{kafka_table_commit}"
        )
        if len(TSV(result).lines) >= 5:
            break
        retries -= 1
        time.sleep(0.5)
    assert len(TSV(result).lines) == 5

    # Second SELECT should return nothing (offsets were committed)
    time.sleep(1)
    result2 = instance.query(
        f"SELECT count() FROM test.{kafka_table_commit}"
    )
    assert int(result2.strip()) == 0

    instance.query(f"DROP TABLE test.{kafka_table_commit} SYNC")

    # --- Test 2: kafka_commit_on_select = 0 (offsets rolled back, re-read) ---
    topic_rollback = f"test_rollback_on_select_{suffix}"
    kafka_table_rollback = f"kafka_rollback_{suffix}"

    messages = [json.dumps({"key": i, "value": i}) for i in range(5)]
    k.kafka_produce(kafka_cluster, topic_rollback, messages)

    instance.query(
        k.generate_new_create_table_query(
            kafka_table_rollback,
            "key UInt64, value UInt64",
            topic_list=topic_rollback,
            consumer_group=f"cg_rollback_{suffix}",
            settings={"kafka_commit_on_select": 0},
        )
    )

    # First SELECT should consume messages
    result = ""
    retries = 50
    while retries > 0:
        result += instance.query(
            f"SELECT key, value FROM test.{kafka_table_rollback}"
        )
        if len(TSV(result).lines) >= 5:
            break
        retries -= 1
        time.sleep(0.5)
    assert len(TSV(result).lines) == 5

    # Second SELECT should re-read the same messages (offsets were rolled back)
    result2 = ""
    retries = 50
    while retries > 0:
        result2 += instance.query(
            f"SELECT key, value FROM test.{kafka_table_rollback}"
        )
        if len(TSV(result2).lines) >= 5:
            break
        retries -= 1
        time.sleep(0.5)
    assert len(TSV(result2).lines) == 5

    instance.query(f"DROP TABLE test.{kafka_table_rollback} SYNC")


def test_kafka2_dead_letter_queue_commit_on_select(kafka_cluster):
    """Test that with kafka_handle_error_mode='dead_letter_queue' and kafka_commit_on_select=1,
    a malformed message is committed (advances the offset) on direct SELECT and is not re-read
    by subsequent direct SELECT queries. Without the zero-row commit fix, the bad message would
    be re-consumed forever and re-inserted into system.dead_letter_queue on every SELECT."""

    suffix = k.random_string(6)
    topic = f"test_dlq_commit_{suffix}"
    kafka_table = f"kafka_dlq_{suffix}"

    # Produce a single bad message first so the next SELECT sees only an unparseable
    # message (zero-row path that exercises the offset commit fix in pollConsumer).
    k.kafka_produce(kafka_cluster, topic, ["this is not valid json"])

    instance.query(
        k.generate_new_create_table_query(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic,
            consumer_group=f"cg_dlq_commit_{suffix}",
            settings={
                "kafka_commit_on_select": 1,
                "kafka_handle_error_mode": "dead_letter_queue",
            },
        )
    )

    # Drain the bad message via direct SELECT until it lands in the dead-letter queue.
    retries = 50
    dlq_count = 0
    while retries > 0:
        zero_rows = instance.query(f"SELECT key, value FROM test.{kafka_table}")
        assert zero_rows == "", f"Bad message produced rows: {zero_rows!r}"
        instance.query("SYSTEM FLUSH LOGS dead_letter_queue")
        dlq_count = int(
            instance.query(
                f"SELECT count() FROM system.dead_letter_queue WHERE kafka_topic_name = '{topic}'"
            ).strip()
        )
        if dlq_count >= 1:
            break
        retries -= 1
        time.sleep(0.5)
    assert dlq_count == 1

    # Now produce good messages and ensure the bad-message offset has actually been
    # committed: only the new good messages should be read, not the bad one again.
    good_messages = [json.dumps({"key": i, "value": i}) for i in range(4)]
    k.kafka_produce(kafka_cluster, topic, good_messages)

    rows = ""
    retries = 50
    while retries > 0:
        rows += instance.query(f"SELECT key, value FROM test.{kafka_table}")
        if len(TSV(rows).lines) >= 4:
            break
        retries -= 1
        time.sleep(0.5)
    assert len(TSV(rows).lines) == 4

    # Without the fix, every SELECT would re-process the bad message and add another
    # row to the dead-letter queue. Verify that did not happen.
    instance.query("SYSTEM FLUSH LOGS dead_letter_queue")
    dlq_count_after = int(
        instance.query(
            f"SELECT count() FROM system.dead_letter_queue WHERE kafka_topic_name = '{topic}'"
        ).strip()
    )
    assert dlq_count_after == 1

    instance.query(f"DROP TABLE test.{kafka_table} SYNC")


def server_memory_limit():
    return int(
        instance.query(
            "SELECT value FROM system.server_settings WHERE name = 'max_server_memory_usage'"
        ).strip()
    )


def profile_event(name):
    return int(
        instance.query(
            f"SELECT sum(value) FROM system.events WHERE event = '{name}'"
        ).strip()
    )


def error_count(name):
    return int(
        instance.query(
            f"SELECT sum(value) FROM system.errors WHERE name = '{name}' AND NOT remote"
        ).strip()
    )


@pytest.mark.parametrize("mode", ["stream", "dead_letter_queue"])
def test_kafka2_memory_limit_error_is_not_a_bad_message(kafka_cluster, mode):
    """A memory limit while parsing is a state of the server, not a property of the message: the
    query fails instead of turning well-formed messages into errors, and the next batch of the
    topic-partition is a retry that reads one message, which fits."""
    suffix = k.random_string(6)
    topic = f"test_kafka2_memory_{suffix}"
    kafka_table = f"kafka_memory_{suffix}"
    messages = 64

    k.kafka_produce(
        kafka_cluster,
        topic,
        [json.dumps({"key": i, "value": "x" * 512 * 1024}) for i in range(messages)],
    )
    instance.query(
        k.generate_new_create_table_query(
            kafka_table,
            "key UInt64, value String",
            topic_list=topic,
            consumer_group=topic,
            format="JSONEachRow",
            settings={
                "kafka_commit_on_select": 1,
                "kafka_handle_error_mode": mode,
                "kafka_max_block_size": messages,
                "kafka_poll_max_batch_size": messages,
            },
        )
    )

    columns = "key, length(_error)" if mode == "stream" else "key, 0"
    select = f"SELECT {columns} FROM test.{kafka_table}"
    limited = f"{select} SETTINGS max_memory_usage = {16 * 1024 * 1024}"

    error = instance.query_and_get_error(limited)
    assert "MEMORY_LIMIT_EXCEEDED" in error, error
    assert "while parsing Kafka message" in error, error

    rows = TSV(instance.query(limited)).lines
    assert len(rows) == 1, rows

    retries = 50
    while len(rows) < messages and retries > 0:
        rows += TSV(instance.query(select)).lines
        retries -= 1
        time.sleep(0.5)

    keys = sorted(int(row.split("\t")[0]) for row in rows)
    assert keys == list(range(messages)), keys
    assert all(row.split("\t")[1] == "0" for row in rows), rows
    if mode == "dead_letter_queue":
        instance.query("SYSTEM FLUSH LOGS dead_letter_queue")
        assert (
            instance.query(
                f"SELECT count() FROM system.dead_letter_queue WHERE kafka_topic_name = '{topic}'"
            ).strip()
            == "0"
        )

    instance.query(f"DROP TABLE test.{kafka_table} SYNC")


@pytest.mark.parametrize("mode", ["stream", "dead_letter_queue"])
def test_kafka2_message_unreadable_alone_is_a_bad_message(kafka_cluster, mode):
    """A message that cannot be read even alone does not stop the table: the error mode takes it in
    the retry that reads it alone. It declares a 15 GiB string, under the hard limit of 16 GiB once
    `format_binary_max_string_size` is disabled, and over the server memory limit."""
    if server_memory_limit() >= 15 * 1024**3:
        pytest.skip("the server memory limit fits the unreadable message")

    suffix = k.random_string(6)
    topic = f"test_kafka2_unreadable_{suffix}"
    kafka_table = f"kafka_unreadable_{suffix}"
    stream = mode == "stream"
    good = 8

    messages = [k.row_binary_message(i, b"v") for i in range(1, good + 1)]
    messages.append(k.row_binary_message(0, b"", declared_size=15 * 1024**3))
    messages += [k.row_binary_message(i, b"v") for i in range(good + 1, 2 * good + 1)]
    k.kafka_produce(kafka_cluster, topic, messages)

    create_kafka_table = k.generate_new_create_table_query(
        kafka_table,
        "key UInt64, value String",
        topic_list=topic,
        consumer_group=topic,
        format="RowBinary",
        settings={
            "kafka_handle_error_mode": mode,
            "kafka_max_block_size": 4,
            "kafka_poll_max_batch_size": 2,
            "format_binary_max_string_size": 0,
        },
    )
    error_column = ", error String" if stream else ""
    error_select = ", _error AS error" if stream else ""

    failed_before = profile_event("KafkaMessagesFailed")
    memory_errors_before = error_count("MEMORY_LIMIT_EXCEEDED")
    instance.query(
        f"""
        CREATE TABLE test.dst (key UInt64, value String{error_column}) ENGINE = MergeTree ORDER BY key;

        {create_kafka_table};

        CREATE MATERIALIZED VIEW test.mv TO test.dst AS
            SELECT key, value{error_select} FROM test.{kafka_table};
        """
    )

    delivered = instance.query_with_retry(
        "SELECT count() FROM test.dst WHERE value = 'v'",
        retry_count=120,
        sleep_time=1,
        check_callback=lambda res: int(res.strip()) == 2 * good,
    )
    assert int(delivered.strip()) == 2 * good

    if stream:
        errors = instance.query("SELECT error FROM test.dst WHERE error != ''")
    else:
        instance.query("SYSTEM FLUSH LOGS dead_letter_queue")
        errors = instance.query(
            f"SELECT error FROM system.dead_letter_queue WHERE kafka_topic_name = '{topic}'"
        )
    errors = errors.strip().splitlines()
    assert len(errors) == 1 and "memory limit exceeded" in errors[0], errors
    assert profile_event("KafkaMessagesFailed") - failed_before == 1
    # Once for the batch that is retried, once more when the message is read alone.
    assert error_count("MEMORY_LIMIT_EXCEEDED") - memory_errors_before >= 2

    instance.query(f"DROP TABLE test.mv SYNC; DROP TABLE test.{kafka_table} SYNC")
