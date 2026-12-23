"""Quick tests, faster than 30 seconds"""

import json
import logging
import math
import random
import threading
import time

import confluent_kafka
import kafka.errors
from kafka.admin import NewPartitions
import pytest

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV, assert_eq_with_retry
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

    # cleanup unread messages so kafka will not wait reading consumers to delete topic
    instance.query(f"""
            CREATE TABLE test.{kafka_table} (key UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = '{topic_name}',
                     kafka_commit_on_select = 1,
                     kafka_group_name = '{topic_name}',
                     kafka_format = 'JSONEachRow',
                     kafka_num_consumers = 8;
    """)

    num_read = int(instance.query(f"SELECT count() FROM test.{kafka_table}"))
    logging.debug(f"read {num_read} from {topic_name} before delete")
    instance.query(f"DROP TABLE test.{kafka_table}")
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


def test_kafka_json_without_delimiter(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    messages = ""
    for i in range(25):
        messages += json.dumps({"key": i, "value": i}) + "\n"
    k.kafka_produce(kafka_cluster, "json", [messages])

    messages = ""
    for i in range(25, 50):
        messages += json.dumps({"key": i, "value": i}) + "\n"
    k.kafka_produce(kafka_cluster, "json", [messages])

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'json',
                     kafka_group_name = 'json',
                     kafka_commit_on_select = 1,
                     kafka_format = 'JSONEachRow';
    """)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)


def test_kafka_protobuf(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    k.kafka_produce_protobuf_messages(kafka_cluster, "pb", 0, 20)
    k.kafka_produce_protobuf_messages(kafka_cluster, "pb", 20, 1)
    k.kafka_produce_protobuf_messages(kafka_cluster, "pb", 21, 29)

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value String)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'pb',
                     kafka_group_name = 'pb',
                     kafka_format = 'Protobuf',
                     kafka_commit_on_select = 1,
                     kafka_schema = 'kafka.proto:KeyValuePair';
    """)

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)


def test_kafka_string_field_on_first_position_in_protobuf(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    # https://github.com/ClickHouse/ClickHouse/issues/12615
    k.kafka_produce_protobuf_social(
        kafka_cluster, "string_field_on_first_position_in_protobuf", 0, 20
    )
    k.kafka_produce_protobuf_social(
        kafka_cluster, "string_field_on_first_position_in_protobuf", 20, 1
    )
    k.kafka_produce_protobuf_social(
        kafka_cluster, "string_field_on_first_position_in_protobuf", 21, 29
    )

    instance.query(f"""
CREATE TABLE test.{kafka_table} (
    username String,
    timestamp Int32
  ) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'kafka1:19092',
    kafka_topic_list = 'string_field_on_first_position_in_protobuf',
    kafka_group_name = 'string_field_on_first_position_in_protobuf',
    kafka_format = 'Protobuf',
    kafka_commit_on_select = 1,
    kafka_schema = 'social:User';
    """)

    result = instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
    expected = """\
John Doe 0	1000000
John Doe 1	1000001
John Doe 2	1000002
John Doe 3	1000003
John Doe 4	1000004
John Doe 5	1000005
John Doe 6	1000006
John Doe 7	1000007
John Doe 8	1000008
John Doe 9	1000009
John Doe 10	1000010
John Doe 11	1000011
John Doe 12	1000012
John Doe 13	1000013
John Doe 14	1000014
John Doe 15	1000015
John Doe 16	1000016
John Doe 17	1000017
John Doe 18	1000018
John Doe 19	1000019
John Doe 20	1000020
John Doe 21	1000021
John Doe 22	1000022
John Doe 23	1000023
John Doe 24	1000024
John Doe 25	1000025
John Doe 26	1000026
John Doe 27	1000027
John Doe 28	1000028
John Doe 29	1000029
John Doe 30	1000030
John Doe 31	1000031
John Doe 32	1000032
John Doe 33	1000033
John Doe 34	1000034
John Doe 35	1000035
John Doe 36	1000036
John Doe 37	1000037
John Doe 38	1000038
John Doe 39	1000039
John Doe 40	1000040
John Doe 41	1000041
John Doe 42	1000042
John Doe 43	1000043
John Doe 44	1000044
John Doe 45	1000045
John Doe 46	1000046
John Doe 47	1000047
John Doe 48	1000048
John Doe 49	1000049
"""
    assert TSV(result) == TSV(expected)


def test_kafka_protobuf_no_delimiter(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (key UInt64, value String)
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'pb_no_delimiter',
                     kafka_group_name = 'pb_no_delimiter',
                     kafka_format = 'ProtobufSingle',
                     kafka_commit_on_select = 1,
                     kafka_schema = 'kafka.proto:KeyValuePair';
    """)

    k.kafka_produce_protobuf_messages_no_delimiters(
        kafka_cluster, "pb_no_delimiter", 0, 20
    )
    k.kafka_produce_protobuf_messages_no_delimiters(
        kafka_cluster, "pb_no_delimiter", 20, 1
    )
    k.kafka_produce_protobuf_messages_no_delimiters(
        kafka_cluster, "pb_no_delimiter", 21, 29
    )

    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result):
            break

    k.kafka_check_result(result, True)


def test_kafka_protobuflist(kafka_cluster):
    """Test ProtobufList format with Kafka engine.
    https://github.com/ClickHouse/ClickHouse/issues/78746
    """
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    topic = f"pb_list_{suffix}"

    admin_client = k.get_admin_client(kafka_cluster)
    with k.kafka_topic(admin_client, topic):
        # Produce 3 separate Kafka messages, each a ProtobufList envelope
        k.kafka_produce_protobuf_messages_protobuflist(kafka_cluster, topic, 0, 20)
        k.kafka_produce_protobuf_messages_protobuflist(kafka_cluster, topic, 20, 1)
        k.kafka_produce_protobuf_messages_protobuflist(kafka_cluster, topic, 21, 29)

        instance.query(f"""
            CREATE TABLE test.{kafka_table} (key UInt64, value String)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                         kafka_topic_list = '{topic}',
                         kafka_group_name = '{topic}',
                         kafka_format = 'ProtobufList',
                         kafka_commit_on_select = 1,
                         kafka_schema = 'kafka_protobuflist.proto:KeyValuePair';
        """)

        result = ""
        while True:
            result += instance.query(
                f"SELECT * FROM test.{kafka_table}", ignore_error=True
            )
            if k.kafka_check_result(result):
                break

        k.kafka_check_result(result, True)


def test_kafka_protobuf_transaction_oneof(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    instance.query(f"""
        CREATE TABLE test.{kafka_table} (
                date String,
                buy_payment_cash_value Float64,
                buy_payment_card_value Float64,
                buy_vendor_name String,
                buy_items_bought Int32,
                sell_payment_cash_value Float64,
                sell_payment_card_value Float64,
                sell_customer_name String,
                sell_items_sold Int32,
                payment_details Enum8('omitted' = 0, 'buy' = 2, 'sell' = 3),
                buy_payment_value Enum8('omitted' = 0, 'cash_value' = 1, 'card_value' = 2),
                sell_payment_value Enum8('omitted' = 0, 'cash_value' = 1, 'card_value' = 2),
            )
            ENGINE = Kafka
            SETTINGS kafka_broker_list = 'kafka1:19092',
                     kafka_topic_list = 'pb_transaction_oneof',
                     kafka_group_name = 'pb_transaction_oneof',
                     kafka_format = 'Protobuf',
                     kafka_commit_on_select = 1,
                     kafka_schema = 'oneof_transaction.proto:Transaction';
    """)

    k.kafka_produce_protobuf_transaction_oneof(
        kafka_cluster, "pb_transaction_oneof", 0, 1
    )

    expected="1000000	10	0	dell	1	0	0		0	buy	cash_value	omitted\n"
    result = ""
    while True:
        result += instance.query(f"SELECT * FROM test.{kafka_table}", ignore_error=True)
        if k.kafka_check_result(result,  ref_string=expected):
            break

    k.kafka_check_result(result, True,  ref_string=expected)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_materialized_view(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "mv"

    instance.query(
        f"""
        DROP TABLE IF EXISTS test.{kafka_table}_view;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer;
        DROP TABLE IF EXISTS test.{kafka_table};

        {create_query_generator(kafka_table, "key UInt64, value UInt64", topic_list=topic_name, consumer_group="mv")};
        CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
            SELECT * FROM test.{kafka_table};
    """
    )

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, topic_name, messages)

    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        result = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_view", check_callback=k.kafka_check_result
        )

        k.kafka_check_result(result, True)

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
            DROP TABLE test.{kafka_table};
        """)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_transactional_producer(kafka_cluster, create_query_generator):
    """
    A producer writes to the topic in transactions and aborts some of them. The consumer reads
    only what is committed (`isolation.level` is `read_committed` by default): it skips the
    records of the aborted transactions and the transaction markers, keeps the records written
    without a transaction, and continues after an aborted transaction at the end of the partition.
    """
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    topic_name = f"transactional_producer_{suffix}"
    timeout = 60

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value String",
            topic_list=topic_name,
            consumer_group=topic_name,
            settings={"kafka_flush_interval_ms": 1000},
        )
        instance.query(f"""
            {create_query};
            CREATE TABLE test.{kafka_table}_view (key UInt64, value String)
                ENGINE = MergeTree()
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                SELECT * FROM test.{kafka_table};
        """)

        producer = confluent_kafka.Producer(
            {
                "bootstrap.servers": f"localhost:{kafka_cluster.kafka_port}",
                "transactional.id": topic_name,
            }
        )
        producer.init_transactions(timeout)

        def messages(keys, value):
            return [json.dumps({"key": key, "value": value}) for key in keys]

        def on_delivery(error, _message):
            assert error is None, f"Failed to deliver a message: {error}"

        def begin_transaction(keys, value):
            producer.begin_transaction()
            for message in messages(keys, value):
                producer.produce(topic_name, message, on_delivery=on_delivery)
            # `abort_transaction` drops the records that are not sent yet, and the test needs
            # the aborted records in the log: otherwise there is nothing to skip.
            assert producer.flush(timeout) == 0

        def check(expected):
            assert_eq_with_retry(
                instance,
                f"SELECT key, value FROM test.{kafka_table}_view ORDER BY key",
                "".join(f"{key}\t{value}\n" for key, value in expected),
                retry_count=120,
            )

        # An aborted transaction at the beginning of the partition.
        begin_transaction(range(0, 10), "aborted")
        producer.abort_transaction(timeout)

        begin_transaction(range(10, 20), "committed")
        producer.commit_transaction(timeout)

        expected = [(key, "committed") for key in range(10, 20)]
        check(expected)

        # From here on the consumer follows the end of the partition, so it can meet a transaction
        # that is still open. Records written without a transaction while a transaction is open
        # come after its records: they are not returned until it ends, and stay when it is aborted.
        begin_transaction(range(20, 30), "aborted")
        k.kafka_produce(kafka_cluster, topic_name, messages(range(30, 40), "no transaction"))
        producer.abort_transaction(timeout)

        begin_transaction(range(40, 50), "committed")
        producer.commit_transaction(timeout)

        # An aborted transaction at the end of the partition.
        begin_transaction(range(50, 60), "aborted")
        producer.abort_transaction(timeout)

        expected += [(key, "no transaction") for key in range(30, 40)]
        expected += [(key, "committed") for key in range(40, 50)]
        check(expected)

        # The consumer is at the end of the partition, after the records and the marker of the
        # aborted transaction, and it has to continue from there.
        begin_transaction(range(60, 70), "committed")
        producer.commit_transaction(timeout)

        expected += [(key, "committed") for key in range(60, 70)]
        check(expected)

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
            DROP TABLE test.{kafka_table};
        """)


@pytest.mark.parametrize(
    "create_query_generator, log_line",
    [
        (
            k.generate_new_create_table_query,
            r"Saved offset [0-9]+ for topic-partition \[recreate_kafka_table:[0-9]+",
        ),
        (
            k.generate_old_create_table_query,
            "Committed offset [0-9]+.*recreate_kafka_table",
        ),
    ],
)
def test_kafka_recreate_kafka_table(kafka_cluster, create_query_generator, log_line):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"
    log_line = f"{kafka_table}.*{log_line}"

    """
    Checks that materialized view work properly after dropping and recreating the Kafka table.
    """
    topic_name = "recreate_kafka_table"
    thread_per_consumer = k.must_use_thread_per_consumer(create_query_generator)

    with k.kafka_topic(k.get_admin_client(kafka_cluster), topic_name, num_partitions=6):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value UInt64",
            topic_list=topic_name,
            consumer_group="recreate_kafka_table_group",
            settings={
                "kafka_num_consumers": 4,
                "kafka_flush_interval_ms": 1000,
                "kafka_skip_broken_messages": 1048577,
                "kafka_thread_per_consumer": thread_per_consumer,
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
        for i in range(120):
            messages.append(json.dumps({"key": i, "value": i}))
        k.kafka_produce(kafka_cluster, "recreate_kafka_table", messages)

        instance.wait_for_log_line(log_line, repetitions=6)

        instance.query(f"DROP TABLE test.{kafka_table}")

        instance.rotate_logs()

        k.kafka_produce(kafka_cluster, "recreate_kafka_table", messages)

        instance.query(create_query)

        instance.wait_for_log_line(log_line, repetitions=6)

        # data was not flushed yet (it will be flushed 7.5 sec after creating MV)
        assert int(instance.query_with_retry(sql=f"SELECT count() FROM test.{kafka_table}_view", check_callback=lambda x: x == 240)) == 240

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table};
            DROP TABLE test.{kafka_table}_view;
        """)


@pytest.mark.parametrize(
    "create_query_generator, log_line",
    [
        (k.generate_old_create_table_query, "Committed offset {offset}"),
        (
            k.generate_new_create_table_query,
            r"Saved offset [0-9]+ for topic-partition \[{topic}:[0-9]+\]",
        ),
    ],
)
def test_librdkafka_compression(kafka_cluster, create_query_generator, log_line):
    """
    Regression for UB in snappy-c (that was used in librdkafka, which is not used anymore),
    backport pr is [1].

      [1]: https://github.com/ClickHouse-Extras/librdkafka/pull/3

    Example of corruption:

        2020.12.10 09:59:56.831507 [ 20 ] {} <Error> void DB::StorageKafka::threadFunc(size_t): Code: 27. DB::Exception: Cannot parse input: expected '"' before: 'foo"}': (while reading the value of key value): (at row 1)

    To trigger this regression there should be duplicated messages

    Original reproducer is:
    $ gcc --version |& fgrep gcc
    gcc (GCC) 10.2.0
    $ yes foobarbaz | fold -w 80 | head -n10 >| in-…
    $ make clean && make CFLAGS='-Wall -g -O2 -ftree-loop-vectorize -DNDEBUG=1 -DSG=1 -fPIC'
    $ ./verify in
    final comparision of in failed at 20 of 100

    """

    supported_compression_types = ["gzip", "snappy", "lz4", "zstd", "uncompressed"]

    messages = []
    expected = []

    value = "foobarbaz" * 10
    number_of_messages = 50
    for i in range(number_of_messages):
        messages.append(json.dumps({"key": i, "value": value}))
        expected.append(f"{i}\t{value}")

    expected = "\n".join(expected)

    admin_client = k.get_admin_client(kafka_cluster)

    for compression_type in supported_compression_types:
        suffix = k.random_string(6)
        kafka_table = f"kafka_{suffix}"
        current_log_line = f"{kafka_table}.*{log_line}"

        logging.debug(("Check compression {}".format(compression_type)))

        # Use suffix in topic name to avoid stale messages from previous failed runs
        topic_name = "test_librdkafka_compression_{}_{}".format(compression_type, suffix)
        topic_config = {"compression.type": compression_type}
        with k.kafka_topic(admin_client, topic_name, config=topic_config):
            instance.query(f"""{{create_query}};

                CREATE TABLE test.{kafka_table}_view (key UInt64, value String)
                    ENGINE = MergeTree()
                    ORDER BY key;

                CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                    SELECT * FROM test.{kafka_table};
            """.format(
                    create_query=create_query_generator(
                        kafka_table,
                        "key UInt64, value String",
                        topic_list=topic_name,
                        format="JSONEachRow",
                        settings={"kafka_flush_interval_ms": 1000},
                    ),
                )
            )

            k.kafka_produce(kafka_cluster, topic_name, messages)

            instance.wait_for_log_line(current_log_line.format(offset=number_of_messages, topic=topic_name))
            result = instance.query(
                f"SELECT * FROM test.{kafka_table}_view ORDER BY key"
            )
            assert TSV(result) == TSV(expected)

            instance.query(f"DROP TABLE test.{kafka_table} SYNC")
            instance.query(f"DROP TABLE test.{kafka_table}_consumer SYNC")
            instance.query(f"DROP TABLE test.{kafka_table}_view SYNC")


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_new_create_table_query, k.generate_old_create_table_query],
)
def test_kafka_materialized_view_with_subquery(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = "mysq"
    logging.debug(f"Using topic {topic_name}")

    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=topic_name,
    )
    instance.query(f"""
        DROP TABLE IF EXISTS test.{kafka_table};
        DROP TABLE IF EXISTS test.{kafka_table}_view;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer;

        {create_query};
        CREATE TABLE test.{kafka_table}_view (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
            SELECT * FROM (SELECT * FROM test.{kafka_table});
    """)

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, topic_name, messages)

    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        result = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_view",
            check_callback=k.kafka_check_result,
            retry_count=40,
            sleep_time=0.75,
        )

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
        """)

        k.kafka_check_result(result, True)


@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_many_materialized_views(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_name = f"mmv-{k.get_topic_postfix(create_query_generator)}"
    create_query = create_query_generator(
        kafka_table,
        "key UInt64, value UInt64",
        topic_list=topic_name,
        consumer_group=f"{topic_name}-group",
    )

    # A streaming loop keeps the materialized views it started with, so one that began before the
    # second view existed commits without it; detaching and re-attaching joins it before producing.
    instance.query(f"""
        DROP TABLE IF EXISTS test.{kafka_table}_view1;
        DROP TABLE IF EXISTS test.{kafka_table}_view2;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer1;
        DROP TABLE IF EXISTS test.{kafka_table}_consumer2;
        {create_query};
        CREATE TABLE test.{kafka_table}_view1 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE TABLE test.{kafka_table}_view2 (key UInt64, value UInt64)
            ENGINE = MergeTree()
            ORDER BY key;
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer1 TO test.{kafka_table}_view1 AS
            SELECT * FROM test.{kafka_table};
        CREATE MATERIALIZED VIEW test.{kafka_table}_consumer2 TO test.{kafka_table}_view2 AS
            SELECT * FROM test.{kafka_table};

        DETACH TABLE test.{kafka_table} SYNC;
        ATTACH TABLE test.{kafka_table};
    """)

    messages = []
    for i in range(50):
        messages.append(json.dumps({"key": i, "value": i}))
    k.kafka_produce(kafka_cluster, topic_name, messages)

    with k.existing_kafka_topic(k.get_admin_client(kafka_cluster), topic_name):
        # query_with_retry returns the last (possibly short) snapshot once its retry
        # budget is spent, so use a larger budget like the single-view test above to
        # let each view receive all rows before the assertion below.
        result1 = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_view1",
            check_callback=k.kafka_check_result,
            retry_count=40,
            sleep_time=0.75,
        )
        result2 = instance.query_with_retry(
            f"SELECT * FROM test.{kafka_table}_view2",
            check_callback=k.kafka_check_result,
            retry_count=40,
            sleep_time=0.75,
        )

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer1;
            DROP TABLE test.{kafka_table}_consumer2;
            DROP TABLE test.{kafka_table}_view1;
            DROP TABLE test.{kafka_table}_view2;
        """)

        assert k.kafka_check_result(result1), f"view1 got: {result1!r}"
        assert k.kafka_check_result(result2), f"view2 got: {result2!r}"

@pytest.mark.parametrize(
    "create_query_generator",
    [k.generate_old_create_table_query, k.generate_new_create_table_query],
)
def test_kafka_flush_on_big_message(kafka_cluster, create_query_generator):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    # Create batches of messages of size ~100Kb
    kafka_messages = 1000
    batch_messages = 1000
    topic_name = "flush" + k.get_topic_postfix(create_query_generator)
    messages = [
        json.dumps({"key": i, "value": "x" * 100}) * batch_messages
        for i in range(kafka_messages)
    ]
    k.kafka_produce(kafka_cluster, topic_name, messages)

    admin_client = k.get_admin_client(kafka_cluster)

    with k.existing_kafka_topic(admin_client, topic_name):
        create_query = create_query_generator(
            kafka_table,
            "key UInt64, value String",
            topic_list=topic_name,
            consumer_group=topic_name,
            settings={"kafka_max_block_size": 10},
        )

        instance.query(f"""
            DROP TABLE IF EXISTS test.{kafka_table}_view;
            DROP TABLE IF EXISTS test.{kafka_table}_consumer;
            {create_query};
            CREATE TABLE test.{kafka_table}_view (key UInt64, value String)
                ENGINE = MergeTree
                ORDER BY key;
            CREATE MATERIALIZED VIEW test.{kafka_table}_consumer TO test.{kafka_table}_view AS
                SELECT * FROM test.{kafka_table};
        """)

        received = False
        while not received:
            try:
                offsets = admin_client.list_consumer_group_offsets(topic_name)
                for topic, offset in list(offsets.items()):
                    if topic.topic == topic_name and offset.offset == kafka_messages:
                        received = True
                        break
            except kafka.errors.GroupCoordinatorNotAvailableError:
                continue

        while True:
            result = instance.query(f"SELECT count() FROM test.{kafka_table}_view")
            if int(result) == kafka_messages * batch_messages:
                break

        instance.query(f"""
            DROP TABLE test.{kafka_table}_consumer;
            DROP TABLE test.{kafka_table}_view;
        """)

        assert (
            int(result) == kafka_messages * batch_messages
        ), "ClickHouse lost some messages: {}".format(result)


def test_kafka_virtual_columns(kafka_cluster):
    suffix = k.random_string(6)
    kafka_table = f"kafka_{suffix}"

    topic_config = {
        # default retention, since predefined timestamp_ms is used.
        "retention.ms": "-1",
    }
    with k.kafka_topic(k.get_admin_client(kafka_cluster), "virt1", config=topic_config):
        instance.query(f"""
            CREATE TABLE test.{kafka_table} (key UInt64, value UInt64)
                ENGINE = Kafka
                SETTINGS kafka_broker_list = 'kafka1:19092',
                        kafka_topic_list = 'virt1',
                        kafka_group_name = 'virt1',
                        kafka_commit_on_select = 1,
                        kafka_format = 'JSONEachRow';
        """)

        messages = ""
        for i in range(25):
            messages += json.dumps({"key": i, "value": i}) + "\n"
        k.kafka_produce(kafka_cluster, "virt1", [messages], 0)

        messages = ""
        for i in range(25, 50):
            messages += json.dumps({"key": i, "value": i}) + "\n"
        k.kafka_produce(kafka_cluster, "virt1", [messages], 0)

        result = ""
        while True:
            result += instance.query(
                f"""SELECT _key, key, _topic, value, _offset, _partition, _timestamp = 0 ? '0000-00-00 00:00:00' : toString(_timestamp) AS _timestamp FROM test.{kafka_table}""",
                ignore_error=True,
            )
            if k.kafka_check_result(result, False, "test_kafka_virtual1.reference"):
                break

        k.kafka_check_result(result, True, "test_kafka_virtual1.reference")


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
            ENGINE = Kafka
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
            ENGINE = Kafka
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
            ENGINE = Kafka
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
    time.sleep(3)

    # first consumer subscribe the topic, try to poll some data, and go to rest
    instance.query(f"SELECT * FROM test.{kafka_table}")

    # second consumer do the same leading to rebalance in the first
    # consumer, try to poll some data
    instance.query(f"SELECT * FROM test.{kafka_table}2")

    producer.send(topic=topic, value=json.dumps({"key": 1, "value": 1}), partition=0)
    producer.send(topic=topic, value=json.dumps({"key": 10, "value": 10}), partition=1)
    time.sleep(3)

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
    time.sleep(3)

    retries = 0
    result_rdkafka_stat = ""
    while True:
        result_rdkafka_stat = instance.query(
            f"""
            SELECT table, JSONExtractString(rdkafka_stat, 'type') AS value
            FROM system.kafka_consumers WHERE database='test' and table = '{kafka_table}' format Vertical;
            """
        )
        if result_rdkafka_stat.find("consumer") or retries > max_retries:
            break
        retries += 1
        time.sleep(1)

    assert (
        result_rdkafka_stat
        == f"""Row 1:
──────
table: {kafka_table}
value: consumer
"""
    )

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

    try:
        # Enable message_queue_disable_insertion via config replacement + restart
        instance.replace_in_config(
            "/etc/clickhouse-server/config.d/disable_insertion.xml",
            "<message_queue_disable_insertion>0</message_queue_disable_insertion>",
            "<message_queue_disable_insertion>1</message_queue_disable_insertion>",
        )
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

        assert 11 == int(
            instance.query_with_retry(
                f"SELECT count() FROM test.{kafka_table}_dst",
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

        instance.query(f"DROP TABLE test.{kafka_table}_mv")
        instance.query(f"DROP TABLE test.{kafka_table}_target")
        instance.query(f"DROP TABLE test.{kafka_table}")


if __name__ == "__main__":
    cluster.start()
    input("Cluster created, press any key to destroy...")
    cluster.shutdown()
