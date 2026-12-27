"""Quick tests, faster than 30 seconds"""

import json
import threading
import time

from kafka.admin import NewPartitions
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
def test_kafka_no_kerberos_kinit_warning(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.rotate_logs()
    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64)
            ENGINE = Kafka()
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'no_kerberos_kinit_warning_{suffix}',
                     kafka_group_name = 'no_kerberos_kinit_warning_{suffix}',
                     kafka_format = 'JSONEachRow';
    """)

    instance.query(f"""
        CREATE MATERIALIZED VIEW test.{kafka_table}_view
        ENGINE = MergeTree
        ORDER BY tuple()
        AS SELECT * FROM test.{kafka_table}
    """)
    instance.wait_for_log_line(f"{kafka_table}.*Created #0 consumer")

    instance.query(f"DROP TABLE test.{kafka_table}_view")
    instance.query(f"INSERT INTO test.{kafka_table} VALUES (1)")

    assert instance.contains_in_log(f"{kafka_table}.*Kafka producer created")
    assert not instance.contains_in_log(
        f"{kafka_table}.*sasl.kerberos.kinit.cmd configuration parameter is ignored."
    )


@pytest.mark.parametrize(
    "create_query_generator",
    [
        k.generate_old_create_table_query,
        k.generate_new_create_table_query,
    ],
)
def test_kafka_column_types(kafka_cluster, create_query_generator):
    def assert_returned_exception(e):
        assert e.value.returncode == 36
        assert (
            "KafkaEngine doesn't support DEFAULT/MATERIALIZED/EPHEMERAL expressions for columns."
            in str(e.value)
        )

    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    # check column with DEFAULT expression
    with pytest.raises(QueryRuntimeException) as exception:
        instance.query(create_query_generator(kafka_table, "a Int, b Int DEFAULT 0"))
    assert_returned_exception(exception)

    # check EPHEMERAL
    with pytest.raises(QueryRuntimeException) as exception:
        instance.query(create_query_generator(kafka_table, "a Int, b Int EPHEMERAL"))
    assert_returned_exception(exception)

    # check MATERIALIZED
    with pytest.raises(QueryRuntimeException) as exception:
        instance.query(f"""
            CREATE TABLE test.{kafka_table} (a Int, b String MATERIALIZED toString(a))
            ENGINE = Kafka('{{kafka_broker}}:19092', '{{kafka_topic_new}}', '{{kafka_group_name_new}}', '{{kafka_format_json_each_row}}', '\\n')
        """)
    assert_returned_exception(exception)

    # check ALIAS
    instance.query(
        create_query_generator(
            kafka_table,
            "a Int, b String Alias toString(a)",
            settings={"kafka_commit_on_select": True},
        )
    )
    messages = []
    for i in range(5):
        messages.append(json.dumps({"a": i}))
    k.kafka_produce(kafka_cluster, k.KAFKA_TOPIC_NEW, messages)
    result = ""
    expected = TSV(
        """
0\t0
1\t1
2\t2
3\t3
4\t4
                            """
    )
    retries = 50
    while retries > 0:
        result += instance.query(f"SELECT a, b FROM test.{kafka_table}", ignore_error=True)
        if TSV(result) == expected:
            break
        retries -= 1
        time.sleep(0.5)

    assert TSV(result) == expected

    instance.query(f"DROP TABLE test.{kafka_table} SYNC")


def test_kafka_settings_old_syntax(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    assert TSV(
        instance.query(
            "SELECT * FROM system.macros WHERE macro like 'kafka%' ORDER BY macro",
            ignore_error=True,
        )
    ) == TSV(
        f"""kafka_broker	kafka1
kafka_client_id	instance
kafka_format_json_each_row	JSONEachRow
kafka_group_name_new	{k.KAFKA_CONSUMER_GROUP_NEW}
kafka_group_name_old	{k.KAFKA_CONSUMER_GROUP_OLD}
kafka_topic_new	new_t
kafka_topic_old	old_t
"""
    )

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka('{{kafka_broker}}:19092', '{{kafka_topic_old}}', '{{kafka_group_name_old}}', '{{kafka_format_json_each_row}}', '\\n')
            SETTINGS kafka_commit_on_select = 1;
    """)

    # Don't insert malformed messages since old settings syntax
    # doesn't support skipping of broken messages.
    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, k.KAFKA_TOPIC_OLD, messages)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)

    members = k.describe_consumer_group(kafka_cluster, k.KAFKA_CONSUMER_GROUP_OLD)
    assert members[0]["client_id"] == f"ClickHouse-instance-test-{kafka_table}"
    # text_desc = kafka_cluster.exec_in_container(kafka_cluster.get_container_id('kafka1'),"kafka-consumer-groups --bootstrap-server localhost:9092 --describe --members --group old --verbose"))


def test_kafka_settings_new_syntax(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = '{{kafka_broker}}:19092',
                     kafka_topic_list = '{{kafka_topic_new}}',
                     kafka_group_name = '{{kafka_group_name_new}}',
                     kafka_format = '{{kafka_format_json_each_row}}',
                     kafka_row_delimiter = '\\n',
                     kafka_commit_on_select = 1,
                     kafka_client_id = '{{kafka_client_id}} test 1234',
                     kafka_skip_broken_messages = 1;
    """)

    messages = []
    for i in range(25):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, k.KAFKA_TOPIC_NEW, messages)

    # Insert couple of malformed messages.
    k.kafka_produce(kafka_cluster, k.KAFKA_TOPIC_NEW, ["}{very_broken_message,"])
    k.kafka_produce(kafka_cluster, k.KAFKA_TOPIC_NEW, ["}another{very_broken_message,"])

    messages = []
    for i in range(25, 50):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, k.KAFKA_TOPIC_NEW, messages)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)

    members = k.describe_consumer_group(kafka_cluster, k.KAFKA_CONSUMER_GROUP_NEW)
    assert members[0]["client_id"] == "instance test 1234"


def test_kafka_settings_predefined_macros(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = '{{kafka_broker}}:19092',
                     kafka_topic_list = '{{database}}_{{table}}_topic',
                     kafka_group_name = '{{database}}_{{table}}_group',
                     kafka_format = '{{kafka_format_json_each_row}}',
                     kafka_row_delimiter = '\\n',
                     kafka_commit_on_select = 1,
                     kafka_client_id = '{{database}}_{{table}} test 1234',
                     kafka_skip_broken_messages = 1;
    """)

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, f"test_{kafka_table}_topic", messages)

    result = instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
    k.kafka_check_result(result, True)

    members = k.describe_consumer_group(kafka_cluster, f"test_{kafka_table}_group")
    assert members[0]["client_id"] == f"test_{kafka_table} test 1234"


def test_kafka_json_as_string(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    k.kafka_produce(
        kafka_cluster,
        "kafka_json_as_string",
        [
            '{"t": 123, "e": {"x": "woof"} }',
            "",
            '{"t": 124, "e": {"x": "test"} }',
            '{"F1":"V1","F2":{"F21":"V21","F22":{},"F23":"V23","F24":"2019-12-24T16:28:04"},"F3":"V3"}',
        ],
    )

    # 'tombstone' record (null value) = marker of deleted record
    producer = k.get_kafka_producer(
        cluster.kafka_port,
        k.producer_serializer,
        key_serializer=k.producer_serializer,
    )
    producer.send(topic="kafka_json_as_string", key="xxx")
    producer.flush()

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (field String)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'kafka_json_as_string',
                     kafka_group_name = 'kafka_json_as_string',
                     kafka_commit_on_select = 1,
                     kafka_format = 'JSONAsString',
                     kafka_flush_interval_ms=1000;
    """)

    result = instance.query(f"SELECT * FROM test.{kafka_table}")
    expected = """\
{"t": 123, "e": {"x": "woof"} }
{"t": 124, "e": {"x": "test"} }
{"F1":"V1","F2":{"F21":"V21","F22":{},"F23":"V23","F24":"2019-12-24T16:28:04"},"F3":"V3"}
"""
    assert TSV(result) == TSV(expected)
    assert instance.contains_in_log(
        "Parsing of message (topic: kafka_json_as_string, partition: 0, offset: [0-9]*) return no rows"
    )


def test_kafka_issue11308(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    # Check that matview does respect Kafka SETTINGS
    k.kafka_produce(
        kafka_cluster,
        "issue11308",
        [
            '{"t": 123, "e": {"x": "woof"} }',
            '{"t": 123, "e": {"x": "woof"} }',
            '{"t": 124, "e": {"x": "test"} }',
        ],
    )

    instance.query(f"""
        CREATE TABLE test.persistent_{kafka_table} (
            time UInt64,
            some_string String
        )
        ENGINE = MergeTree()
        ORDER BY time;

        CREATE TABLE test.{kafka_table} (t UInt64, `e.x` String)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'issue11308',
                     kafka_group_name = 'issue11308',
                     kafka_format = 'JSONEachRow',
                     kafka_row_delimiter = '\\n',
                     kafka_flush_interval_ms=1000,
                     input_format_import_nested_json = 1;

        CREATE MATERIALIZED VIEW test.persistent_{kafka_table}_mv TO test.persistent_{kafka_table} AS
        SELECT
            `t` AS `time`,
            `e.x` AS `some_string`
        FROM test.{kafka_table};
    """)

    while int(instance.query(f"SELECT count() FROM test.persistent_{kafka_table}")) < 3:
        time.sleep(1)

    result = instance.query(f"SELECT * FROM test.persistent_{kafka_table} ORDER BY time")

    instance.query(f"""
        DROP TABLE test.persistent_{kafka_table};
        DROP TABLE test.persistent_{kafka_table}_mv;
    """)

    expected = """\
123	woof
123	woof
124	test
"""
    assert TSV(result) == TSV(expected)


def test_kafka_issue4116(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    # Check that format_csv_delimiter parameter works now - as part of all available format settings.
    k.kafka_produce(
        kafka_cluster,
        "issue4116",
        ["1|foo", "2|bar", "42|answer", "100|multi\n101|row\n103|message"],
    )

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (a UInt64, b String)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'issue4116',
                     kafka_group_name = 'issue4116',
                     kafka_commit_on_select = 1,
                     kafka_format = 'CSV',
                     kafka_row_delimiter = '\\n',
                     format_csv_delimiter = '|';
    """)

    result = instance.query(f"SELECT * FROM test.{kafka_table} ORDER BY a")

    expected = """\
1	foo
2	bar
42	answer
100	multi
101	row
103	message
"""
    assert TSV(result) == TSV(expected)


def test_kafka_consumer_hang(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)

    topic_name = "consumer_hang"
    k.kafka_create_topic(admin_client, topic_name, num_partitions=8)

    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}_view;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer;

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

    instance.wait_for_log_line(f"{kafka_table}.*Stalled", repetitions=20)

    # This should trigger heartbeat fail,
    # which will trigger REBALANCE_IN_PROGRESS,
    # and which can lead to consumer hang.
    with kafka_cluster.pause_container("kafka1"):
        instance.wait_for_log_line(f"{kafka_table}.*The heartbeat failed")

    # logging.debug("Attempt to drop")
    instance.query(f"DROP TABLE test.{kafka_table}")

    instance.query(f"""
        DROP TABLE test.{kafka_table}_consumer;
        DROP TABLE test.{kafka_table}_view;
    """)

    # The original problem (with the librdkafka library, which is not used anymore) was a sequence of
    # BROKERFAIL -> |ASSIGN| -> REBALANCE_IN_PROGRESS -> "waiting for rebalance_cb" (repeated forever),
    # so it was waiting forever for the application to execute the queued rebalance callback.

    # from a user perspective: we expect no hanging 'drop' queries
    assert int(instance.query("select count() from system.processes where query_kind = 'Drop'")) == 0

    k.kafka_delete_topic(admin_client, topic_name)


def test_kafka_consumer_hang2(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)

    topic_name = "consumer_hang2"
    k.kafka_create_topic(admin_client, topic_name)

    instance.query(f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}_2;

        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'consumer_hang2',
                     kafka_group_name = 'consumer_hang2',
                     kafka_commit_on_select = 1,
                     kafka_format = 'JSONEachRow';

        CREATE TABLE test.{kafka_table}_2 (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'consumer_hang2',
                     kafka_commit_on_select = 1,
                     kafka_group_name = 'consumer_hang2',
                     kafka_format = 'JSONEachRow';
        """
    )

    # first consumer subscribe the topic, try to poll some data, and go to rest
    instance.query(f"SELECT * FROM test.{kafka_table}")

    # second consumer do the same leading to rebalance in the first
    # consumer, try to poll some data
    instance.query(f"SELECT * FROM test.{kafka_table}_2")

    # first consumer has pending rebalance callback unprocessed (no poll after select)
    # one of those queries was failing with librdkafka (which is not used anymore) because of
    # https://github.com/edenhill/librdkafka/issues/2077
    # https://github.com/edenhill/librdkafka/issues/2898
    instance.query(f"DROP TABLE test.{kafka_table}")
    instance.query(f"DROP TABLE test.{kafka_table}_2")

    # from a user perspective: we expect no hanging 'drop' queries
    # 'dr'||'op' to avoid self matching
    assert int(instance.query("select count() from system.processes where position(lower(query),'dr'||'op')>0")) == 0
    k.kafka_delete_topic(admin_client, topic_name)


# sequential read from different consumers leads to breaking lot of kafka invariants
# (first consumer will get all partitions initially, and may have problems in doing polls every 60 sec)
def test_kafka_read_consumers_in_parallel(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)

    topic_name = "read_consumers_in_parallel"
    k.kafka_create_topic(admin_client, topic_name, num_partitions=8)

    cancel = threading.Event()

    def produce():
        while not cancel.is_set():
            messages = []
            for _ in range(100):
                messages.append(json.dumps({"key": 0, "value": 0}))
            k.kafka_produce(kafka_cluster, "read_consumers_in_parallel", messages)
            time.sleep(1)

    kafka_thread = threading.Thread(target=produce)
    kafka_thread.start()

    # when we have more than 1 consumer in a single table,
    # and kafka_thread_per_consumer=0
    # all the consumers should be read in parallel, not in sequence.
    # then reading in parallel 8 consumers with 1 seconds kafka_poll_timeout_ms and less than 1 sec limit
    # we should have exactly 1 poll per consumer (i.e. 8 polls) every 1 seconds (from different threads)
    # in case parallel consuming is not working we will have only 1 poll every 1 seconds (from the same thread).
    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}_view;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer;

        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = '{topic_name}',
                     kafka_group_name = '{topic_name}',
                     kafka_format = 'JSONEachRow',
                     kafka_num_consumers = 8,
                     kafka_thread_per_consumer = 0,
                     kafka_poll_timeout_ms = 1000,
                     kafka_flush_interval_ms = 999;
        CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64) ENGINE = Memory();
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS SELECT * FROM test.{kafka_table};
        """
    )

    # Parallel reading of 8 consumers reaches 64 polls in ~8s; sequential reading
    # is gated by kafka_poll_timeout_ms=1000 to ~1 poll/sec, so it cannot reach 64
    # polls in under ~64s on any build. Slow builds (sanitizer/coverage/debug)
    # inflate the parallel path's wall-clock well past 30s under CI batch load, so
    # use a larger timeout there while staying below the ~64s sequential floor that
    # would catch a regression to sequential reads.
    poll_timeout = (
        60
        if instance.is_built_with_sanitizer()
        or instance.is_built_with_llvm_coverage()
        or instance.is_debug_build()
        else 30
    )
    instance.wait_for_log_line(
        f"{kafka_table}.*Polled batch of [0-9]+.*read_consumers_in_parallel",
        repetitions=64,
        timeout=poll_timeout,
    )

    cancel.set()
    kafka_thread.join()

    instance.query(f"""
        DROP TABLE test.{kafka_table}_consumer;
        DROP TABLE test.{kafka_table}_view;
        DROP TABLE test.{kafka_table};
    """)
    k.kafka_delete_topic(admin_client, topic_name)


def test_kafka_csv_with_delimiter(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    messages = []
    for i in range(50):
        messages.append("{i}, {i}".format(i=i))
    k.kafka_produce(kafka_cluster, "csv", messages)

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'csv',
                     kafka_commit_on_select = 1,
                     kafka_group_name = 'csv',
                     kafka_format = 'CSV';
    """)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)


def test_kafka_tsv_with_delimiter(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    messages = []
    for i in range(50):
        messages.append("{i}\t{i}".format(i=i))
    k.kafka_produce(kafka_cluster, "tsv", messages)

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'tsv',
                     kafka_commit_on_select = 1,
                     kafka_group_name = 'tsv',
                     kafka_format = 'TSV';
    """)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)


def test_kafka_select_empty(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)
    topic_name = "empty"
    k.kafka_create_topic(admin_client, topic_name)

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = '{topic_name}',
                     kafka_commit_on_select = 1,
                     kafka_group_name = '{topic_name}',
                     kafka_format = 'TSV',
                     kafka_row_delimiter = '\\n';
    """)

    assert int(instance.query(f"SELECT count() FROM test.{kafka_table}")) == 0
    k.kafka_delete_topic(admin_client, topic_name)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_insert(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "insert1" + k.get_topic_postfix(create_query_generator)

    instance.query(
        create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group=topic_name,
            format="TSV",
        )
    )

    message_count = 50
    values = []
    for i in range(message_count):
        values.append("({i}, {i})".format(i=i))
    values = ",".join(values)

    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        k.insert_with_retry(instance, values, table_name=kafka_table)

        messages = k.kafka_consume_with_retry(kafka_cluster, topic_name, message_count)
        result = "\n".join(messages)
        k.kafka_check_result(result, True)


def test_kafka_buffer_flush_on_shutdown(kafka_cluster):
    suffix = k.random_string(6)
    topic_name = f"buffer_shutdown_{suffix}"
    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        instance.query(
            f"""
            CREATE TABLE test.kafka_{suffix} (key UInt64, value UInt64)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                         kafka_topic_list = '{topic_name}',
                         kafka_group_name = '{topic_name}',
                         kafka_format = 'JSONEachRow';
            CREATE TABLE test.buffer_{suffix} (key UInt64, value UInt64)
                ENGINE = Buffer(test, kafka_{suffix}, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
            """
        )
        instance.query(f"INSERT INTO test.buffer_{suffix} VALUES (1, 1), (2, 2), (3, 3)")
        # No threshold is reached, so the rows wait in the buffer until the shutdown flushes them.
        assert instance.query(f"SELECT total_rows FROM system.tables WHERE database = 'test' AND name = 'buffer_{suffix}'") == "3\n"
        instance.restart_clickhouse()
        messages = k.kafka_consume_with_retry(kafka_cluster, topic_name, 3)
        assert sorted(json.loads(message)["key"] for message in messages) == [1, 2, 3]


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_engine_put_errors_to_stream_enum_type_default(
    kafka_cluster, create_query_generator
):
    # The row of a message that fails to parse gets the type default: the smallest element of an Enum without 0.
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "kafka_engine_put_errors_to_stream_enum" + k.get_topic_postfix(
        create_query_generator
    )
    create_query = create_query_generator(
        kafka_table,
        "i Int64, e Enum8('a' = 1, 'b' = 2)",
        topic_list=topic_name,
        consumer_group=topic_name,
        settings={"kafka_handle_error_mode": "stream"},
    )
    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}_data;
        {create_query};
        CREATE MATERIALIZED VIEW test.{kafka_table}_data (i Int64, e Enum8('a' = 1, 'b' = 2), failed UInt8)
            ENGINE = MergeTree
            ORDER BY i
            AS SELECT i, e, length(_error) > 0 AS failed FROM test.{kafka_table};

        DETACH TABLE test.{kafka_table} SYNC;
        ATTACH TABLE test.{kafka_table};
        """
    )

    k.kafka_produce(kafka_cluster, topic_name, [json.dumps({"i": 1, "e": "b"}), "not json"])
    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        instance.query_with_retry(
            f"SELECT count() FROM test.{kafka_table}_data",
            retry_count=120,
            sleep_time=1,
            check_callback=lambda x: int(x) == 2,
        )
        assert (
            instance.query(f"SELECT i, e, failed FROM test.{kafka_table}_data ORDER BY i")
            == "0\ta\t1\n1\tb\t0\n"
        )
        # The same through `STREAM`, which reads the messages with its own consumer.
        assert (
            instance.query(
                f"SELECT i, e, length(_error) > 0 FROM test.{kafka_table} STREAM BOUNDED ORDER BY i",
                settings={"enable_streaming_queries": 1},
            )
            == "0\ta\t1\n1\tb\t0\n"
        )

        instance.query(f"""
            DROP TABLE test.{kafka_table};
            DROP TABLE test.{kafka_table}_data;
        """)

@pytest.mark.parametrize(
    "create_query_generator, consumer_id_length, num_rebalance_assignments",
    [(k.generate_old_create_table_query, 74, 1), (k.generate_new_create_table_query, 0, 0)],
)
def test_system_kafka_consumers(kafka_cluster, create_query_generator, consumer_id_length, num_rebalance_assignments):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)

    topic_name = "system_kafka_cons" + k.get_topic_postfix(create_query_generator)

    with k.kafka_topic(admin_client, topic_name):

        # Check that format_csv_delimiter parameter works now - as part of all available format settings.
        k.kafka_produce(
            kafka_cluster,
            topic_name,
            ["1|foo", "2|bar", "42|answer", "100|multi\n101|row\n103|message"],
        )

        instance.query(
            f"""
            DROP TABLE IF EXISTS test.{kafka_table} SYNC;
            DROP TABLE IF EXISTS test.{kafka_table}_view SYNC;
            DROP TABLE IF EXISTS test.{kafka_table}_target SYNC;

            {create_query_generator(
                kafka_table,
                "a UInt64, b String",
                topic_list=topic_name,
                consumer_group=topic_name,
                format="CSV",
                settings={
                    "format_csv_delimiter":"|",
                    "kafka_commit_on_select": 1
                }
            )};

            CREATE TABLE test.{kafka_table}_target (a UInt64, b String) ENGINE=MergeTree ORDER BY tuple();
            CREATE MATERIALIZED VIEW test.{kafka_table}_view TO test.{kafka_table}_target AS SELECT * FROM test.{kafka_table};
            """
        )
        count = instance.query_with_retry(
            f"SELECT count() FROM test.{kafka_table}_target",
            check_callback=lambda res: int(res) == 6,
        )
        assert int(count) == 6

        # Drop only the materialized view (the explicit target table survives) so the
        # background Kafka streamer can never observe a missing inner table mid-push.
        instance.query_with_retry(f"DROP TABLE test.{kafka_table}_view SYNC")

        check_query = f"""
            create or replace function stable_timestamp as
            (d)->multiIf(d==toDateTime('1970-01-01 00:00:00'), 'never', abs(dateDiff('second', d, now())) < 120, 'now', toString(d));

            -- check last_used stores microseconds correctly
            create or replace function check_last_used as
            (v) -> if(abs(toStartOfSecond(last_used) - last_used) * 1e6 > 0, 'microseconds', toString(v));

            SELECT database, table, length(consumer_id), assignments.topic, assignments.partition_id,
            assignments.current_offset, assignments.intent_size,
            if(length(exceptions.time)>0, exceptions.time[1]::String, 'never') as last_exception_time_,
            if(length(exceptions.text)>0, exceptions.text[1], 'no exception') as last_exception_,
            stable_timestamp(last_poll_time) as last_poll_time_, num_messages_read, stable_timestamp(last_commit_time) as last_commit_time_,
            num_commits, stable_timestamp(last_rebalance_time) as last_rebalance_time_,
            num_rebalance_revocations, num_rebalance_assignments, is_currently_used,
            check_last_used(last_used) as last_used_,
            if(toStartOfDay(last_used) == toStartOfDay(last_poll_time), 'equal', toString(last_used)) as last_used_and_last_poll_time
            FROM system.kafka_consumers WHERE database='test' and table='{kafka_table}' format Vertical;
            """
        assert_eq_with_retry(
            instance,
            check_query,
            f"""Row 1:
──────
database:                     test
table:                        {kafka_table}
length(consumer_id):          {consumer_id_length}
assignments.topic:            ['{topic_name}']
assignments.partition_id:     [0]
assignments.current_offset:   [4]
assignments.intent_size:      [NULL]
last_exception_time_:         never
last_exception_:              no exception
last_poll_time_:              now
num_messages_read:            4
last_commit_time_:            now
num_commits:                  1
last_rebalance_time_:         never
num_rebalance_revocations:    0
num_rebalance_assignments:    {num_rebalance_assignments}
is_currently_used:            0
last_used_:                   microseconds
last_used_and_last_poll_time: equal
""",
        )

        instance.query(f"DROP TABLE test.{kafka_table}")
        instance.query(f"DROP TABLE IF EXISTS test.{kafka_table}_target SYNC")


def test_kafka_consumers_with_assignment_after_rebalance(kafka_cluster):
    suffix = k.random_string(6)
    topic_name = f"consumers_with_assignment_{suffix}"
    k.kafka_create_topic(k.get_admin_client(kafka_cluster), topic_name, num_partitions=2)

    metric_query = (
        "SELECT value FROM system.metrics WHERE metric = 'KafkaConsumersWithAssignment'"
    )
    before = int(instance.query(metric_query))

    def create(table):
        instance.query(
            f"""
            CREATE TABLE test.{table} (key UInt64, value UInt64)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                         kafka_topic_list = '{topic_name}',
                         kafka_group_name = '{topic_name}',
                         kafka_format = 'JSONEachRow';
            CREATE MATERIALIZED VIEW test.{table}_mv ENGINE = Memory AS SELECT * FROM test.{table};
            """
        )

    # The first consumer takes both partitions.
    create(f"kafka_a_{suffix}")
    assert_eq_with_retry(instance, metric_query, str(before + 1))

    # The second member joining the group revokes and reassigns the live assignment.
    create(f"kafka_b_{suffix}")
    assert_eq_with_retry(
        instance,
        f"""
        SELECT num_rebalance_assignments
        FROM system.kafka_consumers
        WHERE database = 'test' AND table = 'kafka_b_{suffix}'
        """,
        "1",
    )

    for table in (f"kafka_a_{suffix}", f"kafka_b_{suffix}"):
        instance.query(f"DROP TABLE test.{table}_mv SYNC")
        instance.query(f"DROP TABLE test.{table} SYNC")

    # Without the fix the revocation is counted twice, so the gauge ends one below where it started.
    assert_eq_with_retry(instance, metric_query, str(before))


@pytest.mark.parametrize(
    "create_query_generator",
    [
        k.generate_old_create_table_query,
        k.generate_new_create_table_query,
    ],
)
def test_kafka_stream_cursor(kafka_cluster, create_query_generator):
    """`STREAM` reads the partitions with its own consumer, starting after the offsets of the cursor
    {topic: {partition: offset}}, without consuming the messages for the consumer group."""
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    # A dot in the topic name is written as %2E in the cursor.
    topic = f"stream.cursor_{suffix}"
    cursor_topic = topic.replace(".", "%2E")

    admin_client = k.get_admin_client(kafka_cluster)
    with k.kafka_topic(admin_client, topic, num_partitions=2):
        producer = k.get_kafka_producer(kafka_cluster.kafka_port, k.producer_serializer, 15)

        def produce(partition, keys):
            for key in keys:
                producer.send(topic=topic, value=json.dumps({"key": key, "payload": {"a": key + 100}}), partition=partition)
            producer.flush()

        produce(0, [0, 1, 2])
        produce(1, [10, 11])

        instance.query(
            create_query_generator(
                kafka_table,
                "key UInt64, payload Tuple(a UInt64)",
                topic_list=topic,
                consumer_group=topic,
            )
        )

        def query(q):
            return instance.query(q, settings={"enable_streaming_queries": 1})

        everything = "0\t0\t0\n0\t1\t1\n0\t2\t2\n1\t0\t10\n1\t1\t11\n"
        select_everything = f"SELECT _partition, _offset, key FROM test.{kafka_table} STREAM BOUNDED ORDER BY ALL"
        assert query(select_everything) == everything
        # Nothing was consumed for the consumer group, so the same messages are read again.
        assert query(select_everything) == everything

        assert (
            query(f"SELECT key FROM test.{kafka_table} STREAM BOUNDED CURSOR {{'{cursor_topic}': {{'0': 0, '1': 1}}}} ORDER BY ALL")
            == "1\n2\n"
        )

        # A subcolumn is extracted from the parsed column.
        assert (
            query(f"SELECT payload.a, _offset FROM test.{kafka_table} STREAM BOUNDED CURSOR {{'{cursor_topic}': {{'0': 0, '1': 1}}}} ORDER BY ALL")
            == "101\t1\n102\t2\n"
        )
        assert query(f"SELECT sum(payload.a) FROM test.{kafka_table} STREAM BOUNDED") == "524\n"

        # A cursor outside of a partition is an error, instead of reading the partition from the beginning.
        bounded_beyond_end = f"SELECT key FROM test.{kafka_table} STREAM BOUNDED CURSOR {{'{cursor_topic}': {{'0': 10}}}}"
        assert "BAD_ARGUMENTS" in instance.query_and_get_error(bounded_beyond_end, settings={"enable_streaming_queries": 1})
        unbounded_beyond_end = f"SELECT key FROM test.{kafka_table} STREAM CURSOR {{'{cursor_topic}': {{'0': 10}}}} LIMIT 1"
        instance.query_and_get_error(unbounded_beyond_end, settings={"enable_streaming_queries": 1})
        max_offset = f"SELECT key FROM test.{kafka_table} STREAM BOUNDED CURSOR {{'{cursor_topic}': {{'0': 9223372036854775807}}}}"
        assert "BAD_ARGUMENTS" in instance.query_and_get_error(max_offset, settings={"enable_streaming_queries": 1})
        # The dot in the topic name is not escaped.
        unescaped = f"SELECT key FROM test.{kafka_table} STREAM BOUNDED CURSOR {{'{topic}': {{'0': 0}}}}"
        assert "INVALID_CURSOR_LOOKUP" in instance.query_and_get_error(unescaped, settings={"enable_streaming_queries": 1})
        # A topic or a partition of the cursor that the table does not read is an error, instead of reading the rest from the beginning.
        other_topic = f"SELECT key FROM test.{kafka_table} STREAM BOUNDED CURSOR {{'{cursor_topic}': {{'0': 0}}, 'other_{suffix}': {{'0': 0}}}}"
        assert "INVALID_CURSOR_LOOKUP" in instance.query_and_get_error(other_topic, settings={"enable_streaming_queries": 1})
        missing_partition = f"SELECT key FROM test.{kafka_table} STREAM BOUNDED CURSOR {{'{cursor_topic}': {{'0': 0, '5': 0}}}}"
        assert "INVALID_CURSOR_LOOKUP" in instance.query_and_get_error(missing_partition, settings={"enable_streaming_queries": 1})

        # An unbounded stream waits for new messages.
        produce(0, [3])
        produce(1, [12])
        unbounded = f"SELECT key FROM test.{kafka_table} STREAM CURSOR {{'{cursor_topic}': {{'0': 2, '1': 1}}}}"
        assert sorted(query(f"{unbounded} LIMIT 2").split()) == ["12", "3"]

        # An unbounded stream is planned as a stream: `DISTINCT` does not spill to wait for the end of the
        # input, which never comes, and a construct that needs the whole input is rejected.
        assert (
            instance.query(
                f"SELECT DISTINCT key FROM test.{kafka_table} STREAM CURSOR {{'{cursor_topic}': {{'0': 2, '1': 2}}}} LIMIT 1",
                settings={
                    "enable_streaming_queries": 1,
                    "max_bytes_before_external_distinct": 1,
                    "max_bytes_ratio_before_external_distinct": 0,
                    "max_execution_time": 60,
                },
            )
            == "3\n"
        )
        for rejected in [f"{unbounded} ORDER BY key LIMIT 2", f"SELECT count() FROM ({unbounded} LIMIT 2)"]:
            assert "ILLEGAL_STREAM" in instance.query_and_get_error(rejected, settings={"enable_streaming_queries": 1})

        # An unbounded stream finds the partitions added while it runs.
        query_id = f"stream_new_partition_{suffix}"
        request = instance.get_query_request(
            f"SELECT key FROM test.{kafka_table} STREAM CURSOR {{'{cursor_topic}': {{'0': 3, '1': 2}}}} LIMIT 1",
            settings={"enable_streaming_queries": 1},
            query_id=query_id,
        )
        assert_eq_with_retry(instance, f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'", "1")
        admin_client.create_partitions({topic: NewPartitions(total_count=3)})
        # The metadata of the producer does not have the new partition yet.
        for _ in range(60):
            producer = k.get_kafka_producer(kafka_cluster.kafka_port, k.producer_serializer, 15)
            if 2 in producer.partitions_for(topic):
                break
            producer.close()
            time.sleep(0.5)
        produce(2, [20])
        assert request.get_answer() == "20\n"

        # An incremental refresh appends only the messages that arrived after the previous refresh.
        instance.query(f"CREATE TABLE test.{kafka_table}_target (key UInt64) ENGINE = MergeTree ORDER BY key")
        instance.query(
            f"""CREATE MATERIALIZED VIEW test.{kafka_table}_mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL
                TO test.{kafka_table}_target EMPTY AS SELECT key FROM test.{kafka_table}"""
        )

        def refresh():
            instance.query(f"SYSTEM REFRESH VIEW test.{kafka_table}_mv")
            instance.query(f"SYSTEM WAIT VIEW test.{kafka_table}_mv")
            return instance.query(f"SELECT count(), sum(key) FROM test.{kafka_table}_target")

        assert refresh() == "8\t59\n"
        produce(1, [13])
        assert refresh() == "9\t72\n"
        assert refresh() == "9\t72\n"

        # `TAIL` skips the messages that exist at the start of the stream.
        assert query(f"SELECT count() FROM test.{kafka_table} STREAM BOUNDED TAIL") == "0\n"
        query_id = f"stream_tail_{suffix}"
        request = instance.get_query_request(
            f"SELECT key FROM test.{kafka_table} STREAM TAIL LIMIT 1",
            settings={"enable_streaming_queries": 1, "max_execution_time": 120},
            query_id=query_id,
        )
        assert_eq_with_retry(instance, f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'", "1")
        # The stream finds the end of the partitions when it starts, which can be later than the query appears in
        # `system.processes`: produce new messages until it returns one of them.
        new_key = 100
        while new_key < 400 and instance.query(f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'") == "1\n":
            produce(1, [new_key])
            new_key += 1
            time.sleep(0.5)
        assert int(request.get_answer()) >= 100

        instance.query(f"DROP TABLE test.{kafka_table}_mv")
        instance.query(f"DROP TABLE test.{kafka_table}_target")
        instance.query(f"DROP TABLE test.{kafka_table}")


if __name__ == "__main__":
    cluster.start()
    input("Cluster created, press any key to destroy...")
    cluster.shutdown()
